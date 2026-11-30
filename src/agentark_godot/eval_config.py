"""Reproducible, explicit model-evaluation configuration; no secrets in configs."""
from __future__ import annotations

import asyncio
import hashlib
import json
import os
from pathlib import Path
import re
import stat

from .client import Arena, validate_runtime_options
from .evaluator import evaluate, validate_evaluation_limits
from .harness import SimpleHarness
from .providers import BudgetedChatModel, RequestBudget, _endpoint, _json
from .provider_adapters import validate_binding, make_model, make_agent, binding_is_external
from .records import seal, verify
from .roster import resolve_agents
from .numeric_json import measure


MAX_CONFIG_BYTES = 1024 * 1024


def _path_string(value):
    return isinstance(value, str) and 1 <= len(value) <= 4096 and all(ord(c) >= 32 for c in value)


def validate_config(data):
    from .config_layers import resolve_config
    data = resolve_config(data)
    # Copy/freeze a strict JSON-compatible value. Programmatic callers receive the
    # same finite/nesting/size validation as file-based configurations.
    try:
        measure(data)
        data = _json(json.dumps(data, allow_nan=False), max_bytes=MAX_CONFIG_BYTES)
    except (TypeError, ValueError, RecursionError):
        raise ValueError('Invalid evaluation config JSON') from None
    allowed = {'schema', 'runtime', 'task', 'seed', 'mode', 'task_config', 'images', 'agents', 'budget', 'limits', 'rollout', 'action_mode', 'harness', 'commentary'}
    if not isinstance(data, dict) or set(data) - allowed or data.get('schema') not in ('agentark.evaluation/0.1', 'agentark.evaluation/0.2'):
        raise ValueError('Invalid evaluation config schema/fields')
    if not {'runtime', 'task', 'agents', 'budget'} <= set(data):
        raise ValueError('Missing required evaluation config fields')
    from .commentary import VISIBILITIES
    if data.get('commentary', 'off') not in VISIBILITIES:
        raise ValueError('Invalid commentary visibility')
    if data['schema'] == 'agentark.evaluation/0.1' and ('rollout' in data or 'action_mode' in data):
        raise ValueError('Rollout/action mode requires evaluation schema 0.2')
    if data.get('action_mode', 'task_default') not in ('task_default', 'legacy', 'func', 'code'):
        raise ValueError('Invalid action_mode')
    if data['schema'] == 'agentark.evaluation/0.2':
        _workspace_limits(data)
        _rollout_config(data)  # Full policy validation before runtime/model admission.
    runtime = data['runtime']
    if not isinstance(runtime, dict) or set(runtime) - {'project', 'executable', 'packaged', 'graphics', 'record_limit_bytes', 'delivery_stall_timeout', 'rpc_timeout'}:
        raise ValueError('Invalid runtime config')
    if type(runtime.get('packaged', False)) is not bool or not _path_string(runtime.get('executable', 'godot')):
        raise ValueError('Invalid runtime executable/packaged')
    validate_runtime_options({k: runtime[k] for k in ('record_limit_bytes', 'delivery_stall_timeout') if k in runtime})
    if 'graphics' in runtime and type(runtime['graphics']) is not bool:
        raise ValueError('Invalid runtime graphics')
    if ('project' in runtime and not _path_string(runtime['project'])) or (not runtime.get('packaged', False) and 'project' not in runtime):
        raise ValueError('A project is required for an editor runtime')
    if not _path_string(data['task']) or not isinstance(data['agents'], dict) or not 1 <= len(data['agents']) <= 16:
        raise ValueError('Task and bounded agent bindings required')
    seed = data.get('seed', 0)
    if type(seed) is not int or not -(2**63) <= seed < 2**63 or data.get('mode', 'sync') not in ('sync', 'async') or type(data.get('images', False)) is not bool:
        raise ValueError('Invalid seed/mode/images')
    if not isinstance(data.get('task_config', {}), dict):
        raise ValueError('Invalid task config')
    if not isinstance(data['budget'], dict) or 'max_calls' not in data['budget'] or set(data['budget']) - {'max_calls', 'max_output_tokens_per_call', 'max_reported_total_tokens'}:
        raise ValueError('Invalid budget config')
    import math
    rpc = runtime.get('rpc_timeout', 15)
    if type(rpc) not in (int, float) or not math.isfinite(rpc) or not 0 < rpc <= 600:
        raise ValueError('Invalid runtime rpc_timeout')
    budget = RequestBudget(**data['budget'])
    limits = data.get('limits', {})
    if not isinstance(limits, dict) or set(limits) - {'wall_timeout', 'model_timeout', 'completion_timeout', 'temporal_drain_timeout', 'max_decisions_per_agent', 'max_history_chars', 'max_tool_rounds', 'peer_failure_policy', 'min_model_start_interval'}:
        raise ValueError('Invalid evaluator limits')
    validate_evaluation_limits(wall_timeout=limits.get('wall_timeout', 120), model_timeout=limits.get('model_timeout', 60),
                               max_decisions_per_agent=limits.get('max_decisions_per_agent', 1000),
                               peer_failure_policy=limits.get('peer_failure_policy', 'stop_all'),
                               min_model_start_interval=limits.get('min_model_start_interval', 0),
                               mode=data.get('mode', 'sync'))
    completion = limits.get('completion_timeout', limits.get('model_timeout', 60))
    if type(completion) not in (int, float) or not math.isfinite(completion) or not 0 < completion <= 600:
        raise ValueError('Invalid completion_timeout')
    for key, lower, upper in (('max_history_chars', 1, 1000000), ('max_tool_rounds', 0, 64)):
        if key in limits and (type(limits[key]) is not int or not lower <= limits[key] <= upper):
            raise ValueError('Invalid ' + key)
    if 'harness' in data and data['harness'] not in ('simple', 'simple_agent', 'codex_agent'):
        raise ValueError('Invalid global harness')
    for agent, binding in data['agents'].items():
        if not isinstance(agent, str) or not re.fullmatch(r'[a-z][a-z0-9_]{0,63}', agent):
            raise ValueError('Invalid agent binding')
        if isinstance(binding, dict) and 'harness' in data:
            binding.setdefault('harness', data['harness'])
        validate_binding(binding, budget=budget, agent=agent,
                         max_history_chars=limits.get('max_history_chars', 24000),
                         timeout=limits.get('completion_timeout', limits.get('model_timeout', 60)))
    return data


def _workspace_limits(data):
    from .workspace import WorkspaceLimits
    raw=data.get('rollout', {}).get('workspace_limits') if type(data.get('rollout', {})) is dict else None
    if raw is None: return None
    if type(raw) is not dict: raise ValueError('Invalid workspace_limits')
    try: return WorkspaceLimits(**raw)
    except TypeError: raise ValueError('Invalid workspace limit fields') from None


def _rollout_config(data):
    from .rollout import RolloutConfig, HistoryPolicy
    spec = data.get('rollout', {})
    allowed = {'max_attempts', 'games_per_attempt', 'attempt_score_aggregation', 'seed_mode', 'stop_on_success', 'stop_on_non_natural', 'sampling_seed', 'history', 'history_by_agent', 'history_media', 'workspace_limits'}
    if type(spec) is not dict or set(spec) - allowed or ('history' in spec and 'history_by_agent' in spec):
        raise ValueError('Invalid rollout config')
    try:
        if 'history_by_agent' in spec:
            raw = spec['history_by_agent']
            if type(raw) is not dict or set(raw) != set(data['agents']):
                raise ValueError('History policies must match agent roster')
            if any(type(v) is not dict for v in raw.values()):
                raise ValueError('Invalid history policy')
            history = {agent: HistoryPolicy(**policy) for agent, policy in raw.items()}
        else:
            raw = spec.get('history', {})
            if type(raw) is not dict: raise ValueError('Invalid history policy')
            history = HistoryPolicy(**raw)
        from .temporal_history import HistoryMediaPolicy
        raw_media = spec.get('history_media')
        if raw_media is not None and type(raw_media) is not dict:
            raise ValueError('Invalid history media policy')
        media = HistoryMediaPolicy(**raw_media) if raw_media is not None else None
        limits = data.get('limits', {})
        if type(limits) is not dict: raise ValueError('Invalid limits')
        attempts, size = spec.get('max_attempts', 1), spec.get('games_per_attempt', 1)
        aggregation = spec.get('attempt_score_aggregation', 'mean')
        if (type(attempts) is not int or not 1 <= attempts <= 1000 or
                type(size) is not int or not 1 <= size <= 1000 or attempts * size > 1000 or
                type(aggregation) is not str or aggregation not in ('mean', 'sum', 'min', 'max')):
            raise ValueError('Invalid grouped rollout schedule')
        from .seeds import resolve_rollout_seeds
        # Increment seeds advance once per physical game, not per strategy update.
        # Validate the entire schedule before runtime/model/workspace admission.
        resolve_rollout_seeds(data.get('seed', 0), seed_mode=spec.get('seed_mode', 'fixed'),
                              max_attempts=attempts * size)
        return RolloutConfig(max_attempts=attempts, seed_mode=spec.get('seed_mode', 'fixed'),
            games_per_attempt=size, attempt_score_aggregation=aggregation,
            stop_on_success=spec.get('stop_on_success', False),
            stop_on_non_natural=spec.get('stop_on_non_natural', False),
            sampling_seed=spec.get('sampling_seed', 0), history=history, history_media=media,
            temporal_drain_timeout=limits.get('temporal_drain_timeout', 120),
            wall_timeout=limits.get('wall_timeout', 120), model_timeout=limits.get('model_timeout', 60),
            max_decisions_per_agent=limits.get('max_decisions_per_agent', 1000), images=data.get('images', False),
            peer_failure_policy=limits.get('peer_failure_policy', 'stop_all'),
            min_model_start_interval=limits.get('min_model_start_interval', 0))
    except TypeError:
        raise ValueError('Invalid rollout/history fields') from None


def load_config_with_provenance(path):
    with Path(path).open('rb') as stream:
        content = stream.read(MAX_CONFIG_BYTES + 1)
    try:
        data = _json(content, max_bytes=MAX_CONFIG_BYTES)
    except ValueError:
        raise ValueError('Invalid evaluation config JSON') from None
    from .config_layers import resolve_config_with_provenance
    resolved, provenance = resolve_config_with_provenance(data)
    return validate_config(resolved), provenance


def load_config(path):
    return load_config_with_provenance(path)[0]


def _write_new_json(path, value):
    """Exclusive/private writes, including when another file appears mid-run."""
    content = json.dumps(value, indent=2, allow_nan=False).encode('utf-8')
    fd = os.open(path, os.O_WRONLY | os.O_CREAT | os.O_EXCL, 0o600)
    with os.fdopen(fd, 'wb') as stream:
        stream.write(content)


def _read_rollout_record(path):
    def unique(pairs):
        value = {}
        for key, item in pairs:
            if key in value:
                raise ValueError('Duplicate record key')
            value[key] = item
        return value

    if os.name == 'nt':
        from .workspace import _file, _fs, _is_private, _open_directory

        with _open_directory(path.parent) as directory:
            if not _is_private(_fs.fstat(directory)):
                raise ValueError('Rollout record directory must be private and owned by this user')
            with _file(directory, path.name, 2**63 - 1) as (descriptor, _):
                with os.fdopen(descriptor, 'r', encoding='utf-8', closefd=False) as stream:
                    return json.load(stream, object_pairs_hook=unique)

    for directory in (path.parent, *path.parent.parents):
        if not stat.S_ISDIR(directory.lstat().st_mode):
            raise ValueError('Rollout record path must not traverse links')
    descriptor = os.open(path, os.O_RDONLY | os.O_NOFOLLOW | os.O_NONBLOCK)
    with os.fdopen(descriptor, 'r', encoding='utf-8') as stream:
        before = os.fstat(stream.fileno())
        if (not stat.S_ISREG(before.st_mode) or before.st_uid != os.geteuid()
                or before.st_mode & 0o077 or before.st_nlink != 1):
            raise ValueError('Rollout record must be a private owned regular file')
        record = json.load(stream, object_pairs_hook=unique)
        after = os.fstat(stream.fileno())
        if (before.st_size, before.st_mtime_ns, before.st_ctime_ns) != (
                after.st_size, after.st_mtime_ns, after.st_ctime_ns):
            raise ValueError('Rollout record changed while reading')
    return record


def _completed_rollout_record(output, result, status, arena):
    """Reopen only a confirmed last attempt of this successfully returned run.

    The rollout already verified and durably saved this complete record. Re-read
    and verify it instead of minting another expensive runtime snapshot during
    bounded cleanup. An uncertain/changed world uses ordinary cleanup; missing
    or corrupt evidence for a confirmed attempt is an explicit audit failure.
    """
    if (not isinstance(result, dict) or result.get('schema') not in ('agentark.rollout/0.1', 'agentark.rollout/0.2')
            or not isinstance(result.get('attempts'), list) or not result['attempts']
            or not isinstance(status, dict) or status.get('running') is not False):
        return None
    last = result['attempts'][-1]
    if (not isinstance(last, dict) or any(last.get(key) is not True for key in
            ('reset_confirmed', 'record_saved', 'outcome_known'))
            or not isinstance(last.get('status'), dict)
            or not isinstance(status.get('episode'), str) or not status['episode']
            or last['status'].get('episode') != status['episode']
            or any(last['status'].get(key) != status.get(key) for key in
                   ('running', 'terminated', 'truncated', 'reason', 'tick'))):
        return None
    run_id, index = result.get('run_id'), last.get('attempt_index')
    if (not isinstance(run_id, str) or not re.fullmatch(r'[A-Za-z0-9][A-Za-z0-9_-]{0,95}', run_id)
            or type(index) is not int or not 1 <= index <= 1000):
        raise ValueError('Invalid completed rollout record identity')
    identity = f'attempt-{index:06d}'
    if result['schema'] == 'agentark.rollout/0.2':
        attempts, size, total = (result.get(key) for key in
                                 ('max_attempts', 'games_per_attempt', 'total_games'))
        if (type(attempts) is not int or not 1 <= attempts <= 1000 or
                type(size) is not int or not 2 <= size <= 1000 or
                type(total) is not int or total != attempts * size or not index <= total <= 1000):
            raise ValueError('Invalid completed grouped rollout schedule')
        logical, game = (index - 1) // size + 1, (index - 1) % size + 1
        if any(type(last.get(key)) is not int or last[key] != expected for key, expected in
               (('game_ordinal', index), ('logical_attempt_index', logical), ('game_index', game))):
            raise ValueError('Invalid completed grouped game identity')
        identity = f'attempt-{logical:06d}-game-{game:06d}'
    if last.get('attempt_id') != identity:
        raise ValueError('Invalid completed rollout record identity')
    path = output / 'workspace' / 'evaluator' / run_id / f'{identity}-record.json'
    record = _read_rollout_record(path)
    journal = verify(record)
    terminal = journal['events'][-1]
    if (journal.get('episode') != status['episode']
            or journal.get('task_hash') != arena.task_hash
            or journal.get('runtime_hash') != arena.hello.get('runtime_hash')
            or type(last.get('seed')) is not int or journal.get('seed') != last['seed']
            or terminal.get('tick') != status.get('tick')
            or any(terminal['data'].get(key) != status.get(key) for key in
                   ('terminated', 'truncated', 'reason'))):
        raise ValueError('Rollout record disagrees with the confirmed stopped attempt')
    return record


async def run_config(config_path, output_dir, *, allow_model_calls=False):
    if type(allow_model_calls) is not bool:
        raise ValueError('allow_model_calls must be boolean')
    path = Path(config_path).resolve()
    config, provenance = load_config_with_provenance(path)
    base = path.parent
    external = any(binding_is_external(b) for b in config['agents'].values())
    if external and not allow_model_calls:
        raise PermissionError('External inference requires explicit allow_model_calls and a budget')

    def resolve(value):
        p = Path(value)
        return p.resolve() if p.is_absolute() else (base / p).resolve()

    budget = RequestBudget(**config['budget'])
    limits = config.get('limits', {})
    runtime = config['runtime']
    models = {}
    # Validate credentials before creating output or starting a runtime. Values
    # only enter provider headers, never config copies, receipts or runtime env.
    for agent, binding in config['agents'].items():
        models[agent] = make_model(binding, budget=budget, agent=agent,
            timeout=limits.get('completion_timeout', limits.get('model_timeout', 60)))
    # Fail on missing optional dependencies/executable before creating output or worlds.
    for model in models.values():
        precheck = getattr(model, '_precheck', None)
        if callable(precheck):
            precheck()
    output = Path(output_dir).resolve()
    output.mkdir(parents=True, exist_ok=False, mode=0o700)
    result = None
    primary = None
    arena = None
    feed = None
    close_viewer = None
    cleanup_errors = []
    record_saved = False
    rollout_returned = False
    exe = runtime.get('executable', 'godot')
    if '/' in exe or '\\' in exe:
        exe = str(resolve(exe))
    try:
        _write_new_json(output / 'config.json', config)
        # Same-read trace: labels only, no environment values or credentials.
        _write_new_json(output / 'config-resolution.json', provenance)
        from .packages import inspect_pack, validate_manifest
        from .presentation import resolve_presentation
        task = resolve(config['task'])
        manifest = (inspect_pack(task) if task.suffix == '.zip' else
                    validate_manifest(_json(task.read_bytes(), max_bytes=MAX_CONFIG_BYTES)))
        if set(config['agents']) != set(resolve_agents(manifest, config.get('task_config'))):
            raise ValueError('Agent bindings do not match resolved episode roster')
        presentation = resolve_presentation(manifest, config.get('task_config'), images=config.get('images', False))
        graphics = runtime.get('graphics', presentation.graphics_required)
        if presentation.graphics_required and not graphics:
            raise ValueError('Configured presentation requires runtime graphics')
        if presentation.human and config['schema'] != 'agentark.evaluation/0.2':
            raise ValueError('Task human presentation requires evaluation schema 0.2 durable workspaces')
        if 'temporal_capture' in manifest and config['schema'] != 'agentark.evaluation/0.2':
            raise ValueError('Temporal capture requires evaluation schema 0.2 durable workspaces')
        if config['schema'] == 'agentark.evaluation/0.2':
            from .rollout import validate_rollout_media
            validate_rollout_media(manifest, config.get('task_config', {}), _rollout_config(config),
                                   workspace_limits=_workspace_limits(config))
        arena = await Arena.launch(project=resolve(runtime['project']) if runtime.get('project') else None,
                                   executable=exe, packaged=runtime.get('packaged', False), graphics=graphics, timeout=runtime.get('rpc_timeout', 15),
                                   runtime_options={k: runtime[k] for k in ('record_limit_bytes', 'delivery_stall_timeout') if k in runtime})
        if task.suffix == '.zip':
            await arena.load_pack(task)
        else:
            await arena.load(task)
        if config.get('commentary', 'off') != 'off' and len(config['agents']) > 1:
            import sys
            from .commentary import CommentaryFeed
            from .spectator import start_evaluation_viewer
            feed = CommentaryFeed(config['commentary'], {a: b['model'] for a, b in config['agents'].items()})
            url, close_viewer = await start_evaluation_viewer(feed)
            print('ArkArena live commentary ' + url, file=sys.stderr, flush=True)
        live = {'commentary': feed} if feed is not None else {}
        if config['schema'] == 'agentark.evaluation/0.2':
            from .rollout import run_rollout
            task_config = dict(config.get('task_config', {}))
            selected = config.get('action_mode', 'task_default')
            if selected != 'task_default':
                if 'allowed_action_modes' in task_config and task_config['allowed_action_modes'] != [selected]:
                    raise ValueError('Conflicting action mode configuration')
                task_config['allowed_action_modes'] = [selected]
            def factory(context):
                return make_agent(config['agents'][context.agent], models[context.agent], max_history_chars=limits.get('max_history_chars', 24000),
                                     max_tool_rounds=limits.get('max_tool_rounds', 4))
            result = await run_rollout(arena, factory, workspace_root=output / 'workspace',
                config=_rollout_config(config), seed=config.get('seed', 0), mode=config.get('mode', 'sync'),
                task_config=task_config, workspace_limits=_workspace_limits(config), **live)
            rollout_returned = True
        else:
            await arena.reset(seed=config.get('seed', 0), mode=config.get('mode', 'sync'), config=config.get('task_config', {}))
            harnesses = {a: make_agent(config['agents'][a], m, max_history_chars=limits.get('max_history_chars', 24000),
                                         max_tool_rounds=limits.get('max_tool_rounds', 4)) for a, m in models.items()}
            result = await evaluate(arena, harnesses, images=config.get('images', False), wall_timeout=limits.get('wall_timeout', 120),
                                    model_timeout=limits.get('model_timeout', 60), max_decisions_per_agent=limits.get('max_decisions_per_agent', 1000),
                                    peer_failure_policy=limits.get('peer_failure_policy', 'stop_all'),
                                    min_model_start_interval=limits.get('min_model_start_interval', 0), **live)
        result.update(task_id=arena.task_manifest['id'], task_hash=arena.task_hash, runtime=arena.hello,
                      models={a: {'provider': b['provider'], 'model': b['model'],
                          'harness': b.get('harness', 'codex_agent' if b['provider'] == 'codex_cli' else 'simple'),
                          'transport': getattr(models[a], 'transport_metadata', {})}
                          for a, b in config['agents'].items()},
                      observation_mode=presentation.model_mode or ('image_and_structured' if presentation.model_images else 'structured'),
                      human_display_mode=presentation.human_mode)
    except BaseException as exc:
        primary = exc
        result = getattr(exc, 'rollout_summary', getattr(exc, 'evaluation_summary', None))

    async def cleanup():
        nonlocal primary, record_saved

        async def attempt(stage, operation):
            nonlocal primary
            try:
                return await asyncio.wait_for(operation(), 5)
            except BaseException as exc:
                cleanup_errors.append({'stage': stage, 'type': type(exc).__name__})
                if primary is None:
                    primary = exc
                return None

        if arena is not None:
            status = await attempt('status', arena.status)
            if status is None or status.get('running', False):
                await attempt('abort', arena.abort)
            record = None
            reuse_failed = False
            if rollout_returned:
                try:
                    record = _completed_rollout_record(output, result, status, arena)
                except Exception as exc:
                    cleanup_errors.append({'stage': 'record_reuse', 'type': type(exc).__name__})
                    reuse_failed = True
                    if primary is None:
                        primary = exc
            if record is None and not reuse_failed:
                journal = await attempt('journal', arena.journal)
                if journal is not None:
                    try:
                        candidate = seal(journal)
                        verify(candidate)
                        record = candidate
                    except Exception as exc:
                        cleanup_errors.append({'stage': 'record_write', 'type': type(exc).__name__})
                        if primary is None:
                            primary = exc
            if record is not None:
                try:
                    _write_new_json(output / 'record.json', record)
                    record_saved = True
                except Exception as exc:
                    cleanup_errors.append({'stage': 'record_write', 'type': type(exc).__name__})
                    if primary is None:
                        primary = exc
            await attempt('runtime_close', arena.close)
        for model in models.values():
            await attempt('provider_close', model.close)
        if close_viewer is not None:
            async def save_commentary():
                _write_new_json(output / 'commentary-record.json', feed.snapshot())
            await attempt('commentary_record', save_commentary)
            await attempt('spectator_close', close_viewer)

    # A second cancellation must not abandon cleanup or skip the safe receipt.
    # Each I/O cleanup step is bounded and no model inference occurs here.
    closing = asyncio.create_task(cleanup())
    while not closing.done():
        try:
            await asyncio.shield(closing)
        except asyncio.CancelledError as exc:
            if primary is None:
                primary = exc
        except BaseException:
            break
    try:
        await closing
    except BaseException as exc:
        cleanup_errors.append({'stage': 'finalize', 'type': type(exc).__name__})
        if primary is None:
            primary = exc
    resolved_result = None
    if (config['schema'] == 'agentark.evaluation/0.2' and
            (result is None or isinstance(result, dict) and
             result.get('result_policy') == 'last_configured_attempt')):
        from .rollout import RESULT_POLICY, derive_final_result
        # The durable rollout receipt predates this entry point's provider and
        # runtime cleanup. Preserve known last-attempt outcomes, but include any
        # later failure in the enclosing evaluation's qualification status.
        # Unmarked legacy results retain their existing shape and semantics.
        final_source = {'max_attempts': config.get('rollout', {}).get('max_attempts', 1),
                        'games_per_attempt': config.get('rollout', {}).get('games_per_attempt', 1),
                        'attempt_score_aggregation': config.get('rollout', {}).get('attempt_score_aggregation', 'mean'),
                        'attempts': [], **(result if isinstance(result, dict) else {})}
        resolved_result = derive_final_result(final_source, tuple(config['agents']),
            failure_reason='evaluation_failed' if primary is not None else None)
        if isinstance(result, dict):
            result['result_policy'] = RESULT_POLICY
            result['final_result'] = resolved_result
    receipt = {'schema': 'agentark.evaluation_result/0.1', 'result': result,
               'error_type': type(primary).__name__ if primary is not None else None,
               'cleanup_errors': cleanup_errors, 'record_saved': record_saved, 'budget': budget.snapshot(),
               'config_sha256': hashlib.sha256(json.dumps(config, sort_keys=True, separators=(',', ':')).encode()).hexdigest(),
               'external_inference': external,
               'note': 'Reported token stop is not a guaranteed billing cap; no automatic provider retries.'}
    if resolved_result is not None:
        receipt.update(result_policy=RESULT_POLICY, final_result=resolved_result)
    try:
        _write_new_json(output / 'result.json', receipt)
    except Exception:
        if primary is None:
            raise
        # Preserve the original runtime/provider/cancellation exception. An audit
        # write failure remains explicitly visible without raw exception details.
        primary.add_note('Evaluation result could not be written; existing files were not overwritten.')
    if primary is not None:
        raise primary
    return receipt
