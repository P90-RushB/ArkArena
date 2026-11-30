"""Explicit, fail-closed restart of a closed logical attempt in a new branch.

Not a world snapshot, automatic retry, or authority replay. A trusted evaluator
pins a read-only source inventory, then consumes it once in a persistent registry.
The new branch retains logical workspace bindings and uses new physical attempt
IDs. Original run outcomes and files are never rewritten.
"""
from __future__ import annotations

import copy
from dataclasses import asdict, dataclass
import hashlib
import json
import os
from pathlib import Path
import re
import shutil
import stat
import uuid

from .records import canonical, verify, json_semantic_equal

SCHEMA = 'agentark.rollout_recovery/0.1'
INTERRUPTED_SCHEMA = 'agentark.interrupted_rollout_restart/0.1'
RESET_RETRY_SCHEMA = 'agentark.pre_action_reset_retry/0.1'
MAX_FILES = 200000
MAX_FILE_BYTES = 512 * 1024 * 1024
MAX_SOURCE_BYTES = 8 * 1024**3


def _digest(value):
    return hashlib.sha256(canonical(value)).hexdigest()


def _read(path):
    with open(path, 'rb') as stream:
        def unique(pairs):
            out = {}
            for key, value in pairs:
                if key in out:
                    raise ValueError('Duplicate recovery JSON key')
                out[key] = value
            return out
        return json.load(stream, object_pairs_hook=unique,
                         parse_constant=lambda _: (_ for _ in ()).throw(ValueError('Nonfinite recovery JSON')))


def _inventory(root):
    """Bounded regular-file tree; symlinks, hardlinks and pending writes refuse."""
    root = Path(root)
    if root.is_symlink() or not root.is_dir():
        raise ValueError('Recovery source must be a real directory')
    rows = {}; total = 0
    for base, dirs, files in os.walk(root, followlinks=False):
        for name in dirs:
            if (Path(base) / name).is_symlink() or name.startswith(('pending-', '.pending-')):
                raise ValueError('Unsettled recovery source directory')
        for name in files:
            path = Path(base) / name
            if name.endswith('.tmp') or name.startswith(('pending-', '.pending-')) or name == 'lease.json':
                raise ValueError('Unsettled recovery source file')
            info = path.lstat()
            if not stat.S_ISREG(info.st_mode) or info.st_nlink != 1 or info.st_size > MAX_FILE_BYTES:
                raise ValueError('Invalid recovery source file')
            total += info.st_size
            if total > MAX_SOURCE_BYTES or len(rows) >= MAX_FILES:
                raise ValueError('Recovery source inventory limit')
            digest = hashlib.sha256()
            with path.open('rb') as stream:
                for block in iter(lambda: stream.read(1024 * 1024), b''):
                    digest.update(block)
            after = path.stat()
            if (after.st_dev,after.st_ino,after.st_size,after.st_mtime_ns,after.st_ctime_ns) != (info.st_dev,info.st_ino,info.st_size,info.st_mtime_ns,info.st_ctime_ns):
                raise ValueError('Recovery source changed during inspection')
            rows[path.relative_to(root).as_posix()] = {'bytes': info.st_size, 'sha256': digest.hexdigest()}
    return rows


def _identity(journal):
    names = ('task_hash', 'runtime_hash', 'engine', 'fixed_dt', 'physics_settings',
             'runtime_options', 'native_replay_identity', 'protocol', 'task_sdk',
             'action_runtime', 'strategy_delivery', 'delivery_profile', 'own_event_transport')
    return {name: copy.deepcopy(journal.get(name)) for name in names}


def _closed_histories(workspaces, records):
    # The inspector deliberately exposes only existing read methods. Constructing
    # a normal OwnHistoryStore would demand writable archives and create locks.
    from .own_history import OwnHistoryStore, _canonical_fingerprint, _INVENTORY_DOMAIN
    from .strategy_delivery import iter_journal_entries
    from . import numeric_json as numeric
    inspector = object.__new__(OwnHistoryStore)
    inspector.workspaces = workspaces
    inspector.agents = tuple(workspaces)
    inspector._workspace = next(iter(workspaces.values()))
    inspector.verify_integrity()
    closures = {}
    for metadata, contents in inspector._committed():
        if metadata['kind'] == 'closure':
            closure = json.loads(contents['closure.json'])
            closures.setdefault(closure['episode'], []).append(closure)
    for record in records:
        journal = record['journal']
        matching = [c for c in closures.get(journal['episode'], [])
                    if c.get('source_sha256') == record['sha256'] and c.get('durable') is True
                    and c.get('core_journal_sha256') == _canonical_fingerprint(
                        {k: v for k, v in journal.items() if k != 'late_attempts'})]
        if len(matching) != 1:
            raise ValueError('Missing or ambiguous durable source closure')
        inventory = hashlib.sha256(_INVENTORY_DOMAIN)
        count = 0
        for entry in iter_journal_entries(journal, agents=tuple(workspaces)):
            raw = numeric.encode_fragment(entry, root_depth=2, max_bytes=16*1024*1024,
                                          max_nodes=numeric.MAX_SNAPSHOT_NODES)
            inventory.update(hashlib.sha256(raw).digest()); count += 1
        inventory.update(count.to_bytes(8, 'big'))
        if matching[0].get('own_inventory_sha256') != inventory.hexdigest():
            raise ValueError('Durable closure inventory differs from original journal')
        cursors, _ = inspector._known(journal['episode'])
        streams = matching[0].get('streams', [])
        if ({r.get('agent') for r in streams} != set(workspaces) or
                any(cursors[r['agent']] != r['produced'] for r in streams)):
            raise ValueError('Incomplete durable source history')
    return inspector


def inspect_rollout_recovery(source_root, run_id, *, workspace_limits=None):
    """Read-only plan. The caller pins its returned digest before starting.

    Initial scope: closed routed own-history, latest sampling, no temporal media,
    contiguous naturally completed prefix followed by one durable truncation.
    Even an empty prefix is allowed. Historical audit failures stay in provenance.
    """
    return _inspect_recovery(source_root, run_id, workspace_limits=workspace_limits)


def inspect_interrupted_rollout_restart(source_root, run_id, *, workspace_limits=None,
                                        artifact_prefix_witness=None, reset_retry=None):
    """Pin a recordless, unknown interrupted slot for explicit t0 reexecution.

    Requires a sealed/closed fixed-seed completed prefix as the reset reference.
    The interrupted slot is NOT closed, scored, or represented as a checkpoint.
    Optional opaque caller evidence is pinned but never interpreted as task data.
    """
    return _inspect_recovery(source_root, run_id, workspace_limits=workspace_limits,
        interrupted=True, artifact_prefix_witness=artifact_prefix_witness, reset_retry=reset_retry)


def _inspect_recovery(source_root, run_id, *, workspace_limits=None, interrupted=False,
                      artifact_prefix_witness=None, reset_retry=None):
    from .rollout import RESULT_POLICY
    from .workspace import FileWorkspace
    root = Path(source_root).resolve()
    if not re.fullmatch(r'[A-Za-z0-9][A-Za-z0-9_-]{0,95}', run_id):
        raise ValueError('Invalid recovery run ID')
    files = _inventory(root)
    audit = root / 'evaluator' / run_id
    config = _read(audit / 'run-config.json')
    result = _read(audit / 'rollout-result.json')
    if (config.get('run_id') != run_id or result.get('run_id') != run_id or
            result.get('result_policy') != RESULT_POLICY or config.get('result_policy') != RESULT_POLICY or
            result.get('recovery') is not None):
        raise ValueError('Unsupported recovery source contract')
    attempts = result.get('attempts', [])
    total = config['rollout']['max_attempts']
    if not attempts or not 1 <= len(attempts) <= total or result.get('max_attempts') != total:
        raise ValueError('Missing contiguous failed source attempt')
    if interrupted and (len(attempts) < 2 or config['rollout'].get('seed_mode') != 'fixed'):
        raise ValueError('Interrupted restart requires a completed fixed-seed reset reference')
    if artifact_prefix_witness is not None:
        from .numeric_json import measure
        if type(artifact_prefix_witness) is not dict:
            raise ValueError('Opaque artifact prefix witness must be a JSON object')
        measure(artifact_prefix_witness)
    if config.get('mode') != 'sync':
        raise ValueError('Recovery initial-state gate currently requires synchronous episodes')
    policies = config['rollout']['history']
    policies = [policies] if 'sample_mode' in policies else list(policies.values())
    if (config['rollout'].get('history_media') is not None or
            any(p.get('sample_mode') != 'latest' or p.get('notes_scope') != 'rollout' for p in policies)):
        raise ValueError('Recovery currently requires latest sampling, rollout notes and no temporal media')
    records = []; identity = None; agents = None
    for index, attempt in enumerate(attempts, 1):
        ident = f'attempt-{index:06d}'
        saved = _read(audit / (ident + '-result.json'))
        if interrupted and index == len(attempts):
            if (attempt != saved or attempt.get('attempt_id') != ident or
                    attempt.get('attempt_index') != index or attempt.get('reset_confirmed') is not True or
                    attempt.get('status') is not None or attempt.get('record_saved') is not False or
                    attempt.get('outcome_known') is not False or
                    attempt.get('seed') != config['seed'] or
                    attempt.get('record_association') != 'confirmed_attempt' or
                    attempt.get('own_event_archive', {}).get('closure') is not None or
                    (audit / (ident + '-record.json')).exists()):
                raise ValueError('Interrupted restart requires an unknown recordless confirmed source slot')
            continue
        record = _read(audit / (ident + '-record.json'))
        journal = verify(record)
        status = attempt.get('status', {})
        if (attempt != saved or attempt.get('attempt_id') != ident or attempt.get('attempt_index') != index or
                attempt.get('reset_confirmed') is not True or attempt.get('record_saved') is not True or
                attempt.get('status_belongs_to_attempt') is False or status.get('running') is not False or
                status.get('episode') != journal.get('episode') or
                status.get('tick') != journal['events'][-1]['tick'] or
                status.get('reason') != journal['events'][-1]['data'].get('reason') or
                status.get('terminated') is not journal['events'][-1]['data'].get('terminated') or
                status.get('truncated') is not journal['events'][-1]['data'].get('truncated') or
                journal.get('strategy_delivery') != 'agentark.strategy_delivery/0.1'):
            raise ValueError('Unconfirmed or unclosed source attempt')
        if index < len(attempts):
            if status.get('terminated') is not True or status.get('truncated') is not False:
                raise ValueError('Recovery prefix is not naturally completed')
            if (attempt.get('cleanup_errors') or attempt.get('error_type') or
                    any(e.get('code') in ('provider_failure','model_timeout') or
                        e.get('reason') == 'uncertain_prior_request' for e in attempt.get('errors', []))):
                raise ValueError('Recovery prefix has unresolved infrastructure failure')
        elif status.get('truncated') is not True or status.get('terminated') is not False:
            raise ValueError('Recovery requires a durably truncated failed slot')
        current_agents = journal.get('episode_agents')
        if identity is None:
            identity = _identity(journal); agents = current_agents
        if (_identity(journal) != identity or current_agents != agents or
                (records and journal.get('manifest') != records[0]['journal']['manifest'])):
            raise ValueError('Source task/runtime/roster changed')
        from .seeds import resolve_rollout_seeds
        expected_seed = resolve_rollout_seeds(config['seed'], seed_mode=config['rollout']['seed_mode'],
                                              max_attempts=total)[index - 1]
        if (journal.get('seed') != expected_seed or attempt.get('seed') != expected_seed or
                journal.get('mode') != config['mode'] or
                not json_semantic_equal(journal.get('config'), config['task_config']) or
                journal.get('task_hash') != config['task_hash']):
            raise ValueError('Source seed/config/task mismatch')
        records.append(record)
    if interrupted:
        if result.get('stop_reason') != 'error' or result.get('final_result', {}).get('outcome_known') is not False:
            raise ValueError('Interrupted source must retain an unavailable original final result')
        expected_attempt_files = {f'attempt-{i:06d}-{suffix}.json'
            for i in range(1, len(attempts) + 1) for suffix in
            (('record', 'result') if i < len(attempts) else ('result',))}
        actual_attempt_files = {p.name for p in audit.iterdir()
            if re.fullmatch(r'attempt-[0-9]{6}-(record|result)\.json', p.name)}
        if actual_attempt_files != expected_attempt_files:
            raise ValueError('Unexpected evaluator source attempt inventory')
    manifest = records[0]['journal']['manifest']
    if (manifest.get('simulation','explicit_state') != 'explicit_state' or
            manifest.get('lifecycle',{}).get('scheduler') in ('sync_autonomous_single','native_input_barrier_single')):
        raise ValueError('Recovery initial-state gate requires an explicit-state input-waiting task')
    workspaces = {a: FileWorkspace.open_existing(root / 'agents', run_id=run_id, agent_id=a,
                                                limits=workspace_limits) for a in agents}
    inspector = _closed_histories(workspaces, records)
    interrupted_history = (_interrupted_history(inspector, workspaces, run_id, len(attempts))
                           if interrupted else None)
    histories = {}
    for agent, workspace in workspaces.items():
        histories[agent] = []
        for index in range(1, len(attempts)):
            ident = f'attempt-{index:06d}'
            view = workspace.begin(allowed_attempt_ids=(ident,))
            try:
                paths = ['records/' + key + '/attempt-experience.json' for key, row in view._records.items()
                         if row['scope']['source'] == 'experience' and
                         any(f['path'] == 'attempt-experience.json' for f in row['files'])]
                if len(paths) != 1:
                    raise ValueError('Missing or ambiguous durable experience summary')
                summary = json.loads(view._data(paths[0])['data'])
                if (summary.get('attempt_index') != index or summary.get('attempt_id') != ident or
                        any(s.get('input', {}).get('agent') != agent for s in summary.get('steps', []))):
                    raise ValueError('Wrong history owner or ordinal')
                policy = config['rollout']['history']
                policy = policy if 'sample_mode' in policy else policy[agent]
                if len(summary['steps']) >= policy['max_history_steps_per_attempt']:
                    raise ValueError('Historical trimmed experience ordinals are unavailable')
                for step in summary['steps']:
                    archive = step.get('archive') or {}
                    row = view._records.get(archive.get('record_id'))
                    if row is None or row['digest'] != archive.get('digest') or row['scope'] != archive.get('scope'):
                        raise ValueError('Experience original archive identity mismatch')
                histories[agent].append(summary)
                # Validate every role record byte, not just admission metadata.
                for key, row in view._records.items():
                    for item in row['files']:
                        view._data('records/' + key + '/' + item['path'])
            finally:
                view.close()
    if _inventory(root) != files:
        raise ValueError('Recovery source changed during verification')
    body = {'schema': SCHEMA, 'source_run_id': run_id, 'restart_attempt': len(attempts),
            'config': config, 'identity': identity, 'manifest': records[0]['journal']['manifest'],
            'agents': agents, 'source_files': files, 'source_result': result,
            'history': histories, 'workspace_limits': asdict(next(iter(workspaces.values())).limits),
            'failed_record_sha256': records[-1]['sha256'],
            'failed_initial_state': records[-1]['journal']['events'][0]['data']['state'],
            'failed_initial_state_sha256': _digest(records[-1]['journal']['events'][0]['data']['state']),
            'failed_terminal_state_sha256': _digest(records[-1]['journal']['events'][-1]['data']['state']),
            'failed_initial_equals_terminal': canonical(records[-1]['journal']['events'][0]['data']['state']) ==
                canonical(records[-1]['journal']['events'][-1]['data']['state'])}
    if interrupted:
        # Do not alias a completed record as the nonexistent failed-slot journal.
        reference = records[-1]
        body = {k: v for k, v in body.items() if not k.startswith('failed_')}
        body.update(schema=INTERRUPTED_SCHEMA, restart_kind='interrupted_slot_t0_reexecution',
            source_slot_sha256=_digest({'schema': INTERRUPTED_SCHEMA, 'run_id': run_id,
                'attempt_id': attempts[-1]['attempt_id'],
                'completed_record_sha256': [r['sha256'] for r in records]}),
            interrupted_attempt=copy.deepcopy(attempts[-1]),
            interrupted_history=interrupted_history,
            retained_history_attempt_ids=[a['attempt_id'] for a in attempts],
            reset_reference={'attempt_id': attempts[-2]['attempt_id'],
                'attempt_index': len(attempts) - 1, 'record_sha256': reference['sha256'],
                'seed': reference['journal']['seed'], 'kind': 'completed_fixed_seed_prefix',
                'initial_state': reference['journal']['events'][0]['data']['state'],
                'initial_state_sha256': _digest(reference['journal']['events'][0]['data']['state']),
                'artifact_producer_boundary': 'unavailable_not_compared'},
            artifact_prefix_witness=copy.deepcopy(artifact_prefix_witness))
        if reset_retry is not None:
            body['reset_retry'] = _inspect_reset_retry(body, reset_retry, source_root=root)
    return {**body, 'sha256': _digest(body)}


_ZERO_EXECUTION_COUNTS = ('accepted_outer_actions', 'local_command_admissions',
                          'boundary_settlements', 'native_api_calls')
_ZERO_CALLBACK_COUNTS = ('execute', 'start', 'stop', 'tick')


def _zero_counters(values, names):
    return (type(values) is dict and all(type(values.get(k)) is int and values[k] == 0
                                       for k in names))


def _action_free_status(status):
    return (type(status) is dict and status.get('active_code_agents') == [] and
            status.get('reset_pending', False) is False and
            type(status.get('simulation_roots')) is int and status['simulation_roots'] == 0 and
            _zero_counters(status.get('execution_counts'), _ZERO_EXECUTION_COUNTS) and
            _zero_counters(status.get('native_callback_counts'), _ZERO_CALLBACK_COUNTS) and
            all(type(v) is int and v == 0 for v in status['native_callback_counts'].values()))


def _reset_only_events(events):
    return (type(events) is list and bool(events) and all(type(e) is dict for e in events) and
            events[0].get('kind') == 'reset' and
            type(events[0].get('tick')) is int and events[0]['tick'] == 0 and
            type(events[0].get('data')) is dict and 'state' in events[0]['data'] and
            all(e.get('kind') == 'artifact_published' and type(e.get('tick')) is int and
                e['tick'] == 0 for e in events[1:]))


async def _verify_fresh_reset(arena, journal, plan, *, episode, seed, initial_state):
    """Compare state, not the unknowable historical artifact producer boundary.

    A start callback can publish before its accepted event in old journals. The
    live action/callback counters, not that ordering, prove the fresh boundary.
    """
    from .errors import RuntimeFailure
    status = await arena.status()
    events = journal.get('events', [])
    state = events[0].get('data', {}).get('state') if events else None
    identity = _identity(journal)
    checks = {'identity.' + key: json_semantic_equal(identity[key], value)
              for key, value in plan['identity'].items()}
    checks.update(episode=journal.get('episode') == episode,
        seed=type(journal.get('seed')) is int and journal['seed'] == seed,
        agents=journal.get('episode_agents') == plan['agents'],
        mode=journal.get('mode') == plan['config']['mode'] == 'sync',
        manifest=journal.get('manifest') == plan['manifest'],
        config=json_semantic_equal(journal.get('config'), plan['config']['task_config']),
        complete_initial_state=canonical(state) == canonical(initial_state),
        reset_only_tick_zero_events=_reset_only_events(events),
        no_late_attempts=journal.get('late_attempts') == [],
        status_episode=status.get('episode') == episode,
        status_roster=status.get('agents') == plan['agents'],
        status_mode=status.get('mode') == 'sync',
        status_tick=type(status.get('tick')) is int and status['tick'] == 0,
        status_running=status.get('running') is True,
        status_nonterminal=status.get('terminated') is False and status.get('truncated') is False,
        status_explicit_state=status.get('simulation') == 'explicit_state',
        status_no_actions_or_callbacks=_action_free_status(status))
    sends = getattr(arena, 'action_submission_counts', None)
    checks['client_no_action_sends'] = (type(sends) is dict and sends.get('episode') == episode and
            _zero_counters(sends, ('unscoped_send_attempts', 'unscoped_send_completed')) and
            type(sends.get('by_agent')) is dict and set(sends['by_agent']) == set(plan['agents']) and
            all(_zero_counters(v, ('send_attempts', 'send_completed')) for v in sends['by_agent'].values()))
    if not all(checks.values()):
        kinds = {}
        for event in events:
            kind = str(event.get('kind'))[:80]
            kinds[kind] = kinds.get(kind, 0) + 1
        raise RuntimeFailure('New reset does not satisfy complete-state and pre-action equivalence',
            code='recovery_reset_mismatch', outcome_uncertain=False,
            diagnostic={'schema': 'agentark.recovery_reset_diagnostic/0.1',
                'matched': sorted(k for k, v in checks.items() if v),
                'mismatched': sorted(k for k, v in checks.items() if not v),
                'actual_initial_state_sha256': _digest(state),
                'reference_initial_state_sha256': _digest(initial_state),
                'actual_event_count': len(events), 'actual_event_kind_counts': dict(list(kinds.items())[:32]),
                'historical_artifact_producer_boundary': 'unavailable_not_compared'})
    return [{'kind': e['kind'], 'tick': e['tick']} for e in events]


@dataclass(frozen=True)
class PreActionResetRetry:
    """Explicit operator authorization for ONE child of the original root claim.

    The JSON authorization and every referenced evidence file are byte-pinned.
    This is a trusted evaluator attestation, not cryptographic operator identity
    or an automatic retry. Process exit is observed in its original namespace.
    """
    authorization_path: str | Path
    expected_authorization_sha256: str


def _pinned_json(path, expected_sha256):
    path = Path(path)
    info = path.lstat()
    if (not path.is_absolute() or path != path.resolve() or not stat.S_ISREG(info.st_mode) or info.st_nlink != 1 or
            info.st_size > MAX_FILE_BYTES or
            hashlib.sha256(path.read_bytes()).hexdigest() != expected_sha256):
        raise ValueError('Reset retry evidence identity mismatch')
    value = _read(path)
    if hashlib.sha256(path.read_bytes()).hexdigest() != expected_sha256:
        raise ValueError('Reset retry evidence changed while reading')
    return value


def _inspect_reset_retry(plan, retry, *, source_root):
    if type(retry) is not PreActionResetRetry:
        raise ValueError('Explicit PreActionResetRetry authorization required')
    auth = _pinned_json(retry.authorization_path, retry.expected_authorization_sha256)
    if (auth.get('schema') != 'agentark.pre_action_reset_retry_authorization/0.1' or
            auth.get('authorized') is not True or auth.get('reason') != 'reset_evidence_boundary_fix' or
            not isinstance(auth.get('authorization_id'), str) or not auth['authorization_id'].strip() or
            auth.get('source_run_id') != plan['source_run_id'] or
            auth.get('source_slot_sha256') != plan['source_slot_sha256']):
        raise ValueError('Wrong reset retry authorization or original source slot')
    registry = Path(auth['registry_root']).resolve()
    execution = Path(auth['failed_execution_root']).resolve()
    branch = Path(auth['failed_branch_root']).resolve()
    if (str(registry) != auth['registry_root'] or str(execution) != auth['failed_execution_root'] or
            str(branch) != auth['failed_branch_root'] or execution not in branch.parents or
            source_root == branch or source_root in branch.parents or branch in source_root.parents or
            registry == execution or execution in registry.parents or registry in execution.parents):
        raise ValueError('Invalid reset retry evidence roots')
    files = _inventory(execution)
    if files != auth['failed_execution_files']:
        raise ValueError('Failed reset execution inventory changed')
    evidence = auth['evidence']
    if set(evidence) != {'process', 'exit', 'process_exit_attestation', 'failure', 'original_spec', 'model_timeline', 'launch'}:
        raise ValueError('Missing reset retry evidence')
    documents = {}
    for name, descriptor in evidence.items():
        documents[name] = _pinned_json(descriptor['path'], descriptor['sha256'])
        if name in ('process', 'exit', 'failure', 'model_timeline', 'launch'):
            relative = Path(descriptor['path']).relative_to(execution).as_posix()
            if files.get(relative, {}).get('sha256') != descriptor['sha256']:
                raise ValueError('Execution evidence is outside pinned failed execution')
    claim_path = registry / (plan['source_slot_sha256'] + '.json')
    claim = _pinned_json(claim_path, auth['parent_claim_sha256'])
    expected_claim = {'schema': INTERRUPTED_SCHEMA, 'source_sha256': claim.get('source_sha256'),
        'source_slot_sha256': plan['source_slot_sha256'],
        'source_attempt_id': plan['interrupted_attempt']['attempt_id'],
        'execution_id': claim.get('execution_id'), 'branch': str(branch),
        'restart_kind': 'interrupted_slot_t0_reexecution', 'source_outcome_known': False,
        'state': 'consumed_before_copy_or_reset'}
    if claim != expected_claim or not re.fullmatch(r'[A-Za-z0-9][A-Za-z0-9_-]{0,47}', claim['execution_id']):
        raise ValueError('Retry parent must be the original consumed interrupted-slot claim')
    target = Path(auth['new_branch_root'])
    if (not target.is_absolute() or target != target.resolve() or
            target == execution or execution in target.parents or target in execution.parents or
            target == source_root or source_root in target.parents or target in source_root.parents or
            target == registry or registry in target.parents or target in registry.parents or
            not re.fullmatch(r'[A-Za-z0-9][A-Za-z0-9_-]{0,47}', auth['new_execution_id']) or
            auth['new_execution_id'] == claim['execution_id']):
        raise ValueError('Reset retry requires a separate target and new physical execution ID')
    audit = branch / 'evaluator' / plan['source_run_id']
    old_plan = _read(audit / 'recovery-source.json')
    old_body = {k: v for k, v in old_plan.items() if k != 'sha256'}
    if (_digest(old_body) != old_plan.get('sha256') or old_plan['sha256'] != claim['source_sha256'] or
            old_plan.get('schema') != INTERRUPTED_SCHEMA or old_plan.get('reset_retry') is not None or
            _read(audit / 'recovery-claim.json') != claim):
        raise ValueError('Invalid original reset-rejection plan or claim')
    # The boundary certificate changed, not the original source, task or history.
    for key in ('source_run_id', 'restart_attempt', 'config', 'identity', 'manifest', 'agents',
                'source_files', 'source_result', 'history', 'workspace_limits', 'source_slot_sha256',
                'interrupted_attempt', 'interrupted_history', 'retained_history_attempt_ids',
                'artifact_prefix_witness'):
        if old_plan.get(key) != plan.get(key):
            raise ValueError('Reset retry original source changed: ' + key)
    for key in ('attempt_id', 'attempt_index', 'record_sha256', 'seed', 'kind', 'initial_state', 'initial_state_sha256'):
        if old_plan['reset_reference'].get(key) != plan['reset_reference'].get(key):
            raise ValueError('Reset retry reference changed: ' + key)
    command = documents['launch'].get('command', [])
    launch_flags = ('--restart-spec', '--restart-spec-sha256', '--control', '--players', '--run-id')
    if type(command) is not list or any(command.count(flag) != 1 for flag in launch_flags):
        raise ValueError('Missing original pinned launch command')
    try:
        launched = {flag: command[command.index(flag) + 1] for flag in launch_flags}
    except IndexError as exc:
        raise ValueError('Incomplete original pinned launch command') from exc
    if (launched['--restart-spec'] != evidence['original_spec']['path'] or
            launched['--restart-spec-sha256'] != evidence['original_spec']['sha256'] or
            launched['--control'] != str(branch.parent) or launched['--run-id'] != plan['source_run_id']):
        raise ValueError('Original launch did not select this pinned restart spec or failed branch')
    spec = documents['original_spec']
    if (spec.get('registry_root') != str(registry) or spec.get('source_root') != str(source_root) or
            spec.get('source_run_id') != plan['source_run_id'] or spec.get('plan_sha256') != old_plan['sha256'] or
            spec.get('execution_id') != claim['execution_id']):
        raise ValueError('Reset retry must use the original shared registry and launch identity')
    process, exit_receipt, attestation = (documents[k] for k in ('process', 'exit', 'process_exit_attestation'))
    if (type(process.get('pid')) is not int or process['pid'] <= 0 or
            type(exit_receipt.get('returncode')) is not int or exit_receipt['returncode'] == 0 or
            exit_receipt.get('qualified') is not False or exit_receipt.get('automatic_retry') is not False or
            attestation.get('schema') != 'agentark.process_exit_attestation/0.1' or
            attestation.get('exited') is not True or
            attestation.get('observation_scope') != 'original_execution_namespace' or
            attestation.get('process_sha256') != evidence['process']['sha256'] or
            attestation.get('exit_sha256') != evidence['exit']['sha256'] or
            attestation.get('authorization_id') != auth['authorization_id'] or
            attestation.get('failed_execution_root') != str(execution) or
            attestation.get('pid') != process['pid'] or attestation.get('returncode') != exit_receipt['returncode']):
        raise ValueError('Original process exit is unknown or not bound to this authorization')
    failure = documents['failure']
    if (failure.get('type') != 'RuntimeFailure' or failure.get('code') != 'recovery_reset_mismatch' or
            failure.get('outcome_uncertain') is not False or failure.get('cleanup_errors') != [] or
            failure.get('model_audit_errors') != {'count': 0, 'samples': [], 'truncated': False}):
        raise ValueError('Retry is restricted to a certain immediate reset rejection')
    timeline = documents['model_timeline']
    if (timeline.get('schema') != 'agentark.model_timeline/0.1' or
            timeline.get('run_id') != plan['source_run_id'] or timeline.get('episode_agents') != plan['agents'] or
            timeline.get('events') != [] or
            timeline.get('lifecycle_events') != {a: [] for a in plan['agents']} or
            timeline.get('audit_errors') != {a: [] for a in plan['agents']}):
        raise ValueError('Failed execution has model activity or uncertain audit')
    models = auth['native_models']
    if set(models) != set(plan['agents']) or len({str(Path(v['root']).resolve()) for v in models.values()}) != len(models):
        raise ValueError('Missing or duplicate native model closure')
    for agent, model in models.items():
        root = Path(model['root']).resolve()
        if (str(root) != model['root'] or root != Path(launched['--players']) / agent):
            raise ValueError('Native provider root is not the role launched in the failed execution')
        relative = root.relative_to(execution).as_posix() + '/'
        model_files = {k[len(relative):]: v for k, v in files.items() if k.startswith(relative)}
        # Native adapter's zero-call lifecycle has no request directories at all.
        # Pin only its known pre-call files; saved-action consumption is separate.
        if not set(model_files) <= {'closed.json', 'briefing.json', 'mailbox.py', 'own-result.json'}:
            raise ValueError('Native model has request, claim, response or settlement files')
        closed = _read(root / 'closed.json')
        if closed.get('closed') is not True or type(closed.get('calls')) is not int or closed['calls'] != 0:
            raise ValueError('Native provider did not close with zero calls')
    if any(Path(name).name == 'consumed.json' for name in files):
        raise ValueError('Failed execution consumed a saved action')
    index = plan['restart_attempt']
    ident = f"restart-{index:06d}-{claim['execution_id']}"
    result = _read(audit / 'rollout-result.json')
    attempt = _read(audit / (ident + '-result.json'))
    record = _read(audit / (ident + '-record.json')); journal = verify(record)
    expected_attempt_files = {f'attempt-{i:06d}-{suffix}.json' for i in range(1, index)
                              for suffix in ('result', 'record')} | {ident + '-result.json', ident + '-record.json'}
    attempt_files = {p.name for p in audit.iterdir() if re.fullmatch(r'(attempt|restart)-[0-9]{6}.*-(record|result)\.json', p.name)}
    if (attempt_files != expected_attempt_files or (audit / 'recovery-reset-equivalence.json').exists() or
            result.get('run_id') != plan['source_run_id'] or result.get('result_policy') != plan['source_result']['result_policy'] or
            result.get('stop_reason') != 'error' or result.get('error_type') != 'RuntimeFailure' or
            result.get('attempts') != plan['source_result']['attempts'][:-1] + [attempt] or
            result.get('recovery', {}).get('reset_equivalence') is not None or
            any(result.get('recovery', {}).get(k) != v for k, v in claim.items()) or
            result.get('final_result', {}).get('outcome_known') is not False):
        raise ValueError('Failed branch is not the immediate first reset rejection')
    allowed_audit_errors = [[], [{'stage': 'own_event_closure', 'type': 'RuntimeFailure',
                                 'code': 'terminal_archive_incomplete'}]]
    if attempt.get('audit_errors', []) not in allowed_audit_errors:
        raise ValueError('Failed reset has unresolved audit uncertainty beyond terminal own-history delivery')
    status = attempt.get('status', {}); events = journal.get('events', [])
    end = events[-1].get('data', {}) if events else {}
    if (attempt.get('attempt_index') != index or attempt.get('attempt_id') != ident or
            attempt.get('reset_confirmed') is not True or attempt.get('record_saved') is not True or
            attempt.get('outcome_known') is not True or attempt.get('status_belongs_to_attempt') is not True or
            attempt.get('record_association') != 'confirmed_attempt' or attempt.get('error_type') != 'RuntimeFailure' or
            attempt.get('seed') != plan['reset_reference']['seed'] or attempt.get('cleanup_errors') != [] or
            not _reset_only_events(events[:-1]) or events[-1].get('kind') != 'terminal' or events[-1].get('tick') != 0 or
            end.get('reason') != 'aborted' or end.get('terminated') is not False or end.get('truncated') is not True or
            end.get('pending_commands') != {} or end.get('pending_unapplied') != {} or
            canonical(end.get('state')) != canonical(events[0]['data']['state']) or
            canonical(events[0]['data']['state']) != canonical(plan['reset_reference']['initial_state']) or
            journal.get('late_attempts') != [] or _identity(journal) != plan['identity'] or
            journal.get('manifest') != plan['manifest'] or journal.get('episode_agents') != plan['agents'] or
            journal.get('mode') != 'sync' or journal.get('seed') != plan['reset_reference']['seed'] or
            not json_semantic_equal(journal.get('config'), plan['config']['task_config']) or
            status.get('episode') != journal.get('episode') or status.get('agents') != plan['agents'] or
            status.get('mode') != 'sync' or status.get('simulation') != 'explicit_state' or
            type(status.get('tick')) is not int or status['tick'] != 0 or status.get('running') is not False or
            status.get('terminated') is not False or status.get('truncated') is not True or
            status.get('reason') != 'aborted' or not _action_free_status(status)):
        raise ValueError('Failed branch is not a sealed, unchanged, action-free tick-zero abort')
    for i in range(1, index):
        for suffix in ('record', 'result'):
            name = f'evaluator/{plan["source_run_id"]}/attempt-{i:06d}-{suffix}.json'
            if files[(branch / name).relative_to(execution).as_posix()] != plan['source_files'][name]:
                raise ValueError('Failed branch changed imported original prefix')
    # Deliberately do NOT require/adopt failed-branch own-history closure. Its
    # seal proves this narrow state/action boundary, not terminal history delivery.
    if _inventory(execution) != files:
        raise ValueError('Failed execution changed during reset retry verification')
    child_key = _digest({'schema': RESET_RETRY_SCHEMA, 'parent_claim_key': plan['source_slot_sha256']})
    return {'schema': RESET_RETRY_SCHEMA, 'authorization_id': auth['authorization_id'],
        'authorization_sha256': retry.expected_authorization_sha256,
        'parent_claim_key': plan['source_slot_sha256'], 'parent_claim_sha256': auth['parent_claim_sha256'],
        'parent_plan_sha256': old_plan['sha256'], 'parent_execution_id': claim['execution_id'],
        'child_claim_key': child_key, 'registry_root': str(registry),
        'new_execution_id': auth['new_execution_id'], 'new_branch_root': str(target),
        'failed_branch_root': str(branch), 'failed_execution_inventory_sha256': _digest(files),
        'failed_attempt_id': ident, 'failed_record_sha256': record['sha256'],
        'process_exit_confirmed': True, 'native_model_calls': 0, 'installed_strategies': 0,
        'evidence': copy.deepcopy(evidence), 'state_exclusions': [],
        'failed_branch_own_history_closure_claimed': False,
        'failed_branch_audit_errors': copy.deepcopy(attempt.get('audit_errors', [])),
        'history_import_source': 'original_source_only', 'automatic_retry': False}


@dataclass(frozen=True)
class RolloutRecovery:
    source_root: str | Path
    source_run_id: str
    expected_sha256: str
    registry_root: str | Path
    execution_id: str

    def _inspect(self, workspace_limits):
        return inspect_rollout_recovery(self.source_root, self.source_run_id,
                                        workspace_limits=workspace_limits)

    def _claim(self, plan, root):
        return plan['failed_record_sha256'], {
            'schema': SCHEMA, 'source_sha256': plan['sha256'],
            'failed_record_sha256': plan['failed_record_sha256'],
            'execution_id': self.execution_id, 'branch': str(Path(root).resolve()),
            'state': 'consumed_before_copy_or_reset'}

    def validate(self, arena, *, root, run_id, config, seed, mode, task_config, agents, workspace_limits):
        from .workspace import WorkspaceLimits
        if not re.fullmatch(r'[A-Za-z0-9][A-Za-z0-9_-]{0,47}', self.execution_id):
            raise ValueError('Invalid recovery execution ID')
        root = Path(root).resolve(); source = Path(self.source_root).resolve()
        registry = Path(self.registry_root).resolve()
        if (root.exists() or root == source or source in root.parents or root in source.parents or
                registry == source or source in registry.parents or registry == root or root in registry.parents):
            raise ValueError('Recovery needs a separate absent branch and external registry')
        plan = self._inspect(workspace_limits)
        if plan['sha256'] != self.expected_sha256:
            raise ValueError('Recovery source fingerprint changed')
        expected = plan['config']
        expected_rollout = copy.deepcopy(expected['rollout'])
        expected_rollout.setdefault('stop_on_non_natural', False)
        expected_rollout.setdefault('games_per_attempt', 1)
        expected_rollout.setdefault('attempt_score_aggregation', 'mean')
        expected_rollout.setdefault('poll_interval', None)
        if (run_id != self.source_run_id or expected['seed'] != seed or expected['mode'] != mode or
                not json_semantic_equal(expected['task_config'], task_config) or
                not json_semantic_equal(expected_rollout, asdict(config)) or
                plan['workspace_limits'] != asdict(workspace_limits or WorkspaceLimits()) or
                tuple(plan['agents']) != tuple(agents) or plan['manifest'] != arena.task_manifest or
                expected['task_hash'] != getattr(arena, 'task_hash', None)):
            raise ValueError('Recovery task/roster/config/history identity mismatch')
        hello = getattr(arena, 'hello', {})
        for key, value in plan['identity'].items():
            if key == 'task_hash':
                continue
            actual = hello.get(key)
            if key == 'runtime_options':
                from .client import validate_runtime_options
                # Runtime journals include the resolved default, while Arena's
                # launch configuration may omit it. It is not a hello field.
                actual = {'record_limit_bytes': 64*1024*1024,
                          **validate_runtime_options(getattr(arena,'runtime_options',None))}
                if 'delivery_stall_timeout' in value:
                    actual.setdefault('delivery_stall_timeout', 120.0)
            if not json_semantic_equal(actual, value):
                raise ValueError('Recovery runtime identity mismatch: ' + key)
        if getattr(arena, '_delivery_coordinator', None) is not None:
            raise ValueError('Recovery requires a fresh Arena')
        return plan

    def import_prefix_records(self, plan, audit_dir):
        """Exact immutable evaluator copies, never model-visible publications."""
        for index in range(1,plan['restart_attempt']):
            for suffix in ('record','result'):
                name=f'attempt-{index:06d}-{suffix}.json'
                relative=f'evaluator/{self.source_run_id}/{name}'
                expected=plan['source_files'][relative]
                digest=hashlib.sha256();count=0
                with open(Path(self.source_root)/relative,'rb') as source, open(Path(audit_dir)/name,'xb') as target:
                    for block in iter(lambda:source.read(1024*1024),b''):
                        target.write(block);digest.update(block);count+=len(block)
                    target.flush();os.fsync(target.fileno())
                if count!=expected['bytes'] or digest.hexdigest()!=expected['sha256']:
                    raise ValueError('Original prefix record changed during import')
        fd=os.open(audit_dir,os.O_RDONLY|os.O_DIRECTORY)
        try:os.fsync(fd)
        finally:os.close(fd)

    async def verify_reset(self, arena, plan, *, episode):
        """Private exact reset witness before any model/completion/action call.

        The initial supported sync explicit-state window permits the existing
        small inline journal RPC while no programs/actions are installed. Paged
        live journals and autonomous/native worlds remain deliberately rejected.
        """
        from .errors import RuntimeFailure
        journal = await arena.request('journal')
        arena._attach_task_hash(journal)
        shape = await _verify_fresh_reset(arena, journal, plan, episode=episode,
            seed=plan['source_result']['attempts'][-1]['seed'],
            initial_state=plan['failed_initial_state'])
        return {'schema':'agentark.recovery_reset_equivalence/0.2','episode':episode,
                'source_failed_record_sha256':plan['failed_record_sha256'],
                'initial_state_sha256':plan['failed_initial_state_sha256'],
                'source_initial_equals_terminal':plan['failed_initial_equals_terminal'],
                'state_exclusions':[], 'fresh_reset_event_prefix':shape,
                'historical_artifact_producer_boundary':'unavailable_not_compared',
                'historical_artifact_prefix_compared':False, 'equal':True}

    def consume(self, plan, root):
        """Claim precedes any branch write or reset; crashes never auto-retry."""
        from .rollout import _write_new_json
        registry = Path(self.registry_root); registry.mkdir(parents=True, exist_ok=True, mode=0o700)
        # A durable claim also requires the newly created registry directory's
        # link in every parent to survive a crash, not only the claim file.
        for directory in (registry, *registry.parents):
            fd = os.open(directory, os.O_RDONLY | os.O_DIRECTORY)
            try: os.fsync(fd)
            finally: os.close(fd)
        claim_key, claim = self._claim(plan, root)
        # A partial claim also refuses. Its key does not depend on optional
        # caller guard evidence or execution/branch names.
        _write_new_json(registry / (claim_key + '.json'), claim)
        Path(root).mkdir(mode=0o700, parents=True, exist_ok=False)
        for name in ('agents', 'human'):
            source = Path(self.source_root) / name
            if source.exists():
                shutil.copytree(source, Path(root) / name)
        if _inventory(Path(self.source_root)) != plan['source_files']:
            raise ValueError('Source changed after recovery claim; claim remains consumed')
        for name in ('agents', 'human'):
            target = Path(root) / name
            if target.exists():
                expected = {k[len(name)+1:]: v for k, v in plan['source_files'].items() if k.startswith(name + '/')}
                if _inventory(target) != expected:
                    raise ValueError('Recovery branch copy mismatch; claim remains consumed')
        # Durable copied bytes must precede world creation. A failed fsync leaves
        # the claim consumed; a later invocation cannot infer reset was unsent.
        for base, dirs, files in os.walk(root, topdown=False):
            for name in files:
                with open(Path(base) / name, 'rb') as stream: os.fsync(stream.fileno())
            fd = os.open(base, os.O_RDONLY | os.O_DIRECTORY)
            try: os.fsync(fd)
            finally: os.close(fd)
        return claim


def _interrupted_history(inspector, workspaces, run_id, restart_attempt):
    """Verify retained committed prefixes, without inventing a terminal closure."""
    from .own_history import iter_committed_own_events
    attempt_id = f'attempt-{restart_attempt:06d}'
    allowed = {f'attempt-{i:06d}' for i in range(1, restart_attempt + 1)}
    episodes = set()
    for metadata, contents in inspector._committed():
        scopes = metadata['scopes']
        if (any(s['run_id'] != run_id or s['agent_id'] not in workspaces or
                s['attempt_id'] not in allowed for s in scopes) or
                len({s['attempt_id'] for s in scopes}) != 1):
            raise ValueError('Unknown or mixed source history scope')
        if scopes[0]['attempt_id'] != attempt_id:
            continue
        if metadata['kind'] == 'closure':
            raise ValueError('Interrupted source slot unexpectedly has a closure')
        for name, raw in contents.items():
            if name.startswith('provenance/'):
                episodes.add(json.loads(raw)['episode'])
    if len(episodes) > 1:
        raise ValueError('Interrupted source history has ambiguous episode identity')
    cursors = {a: 0 for a in workspaces}
    if episodes:
        # This verifies a contiguous retained prefix, NOT that no unseen facts
        # existed after its end. No producer cursor/terminal is guessed.
        cursors, _ = inspector._known(next(iter(episodes)))
    rows = {}
    for agent, workspace in workspaces.items():
        if set(workspace.describe()['attempt_ids']) - allowed:
            raise ValueError('Unexpected source workspace attempt')
        view = workspace.begin(allowed_attempt_ids=(attempt_id,))
        try:
            records = []
            for key, row in view._records.items():
                if row['scope']['source'] == 'experience':
                    raise ValueError('Interrupted source slot has a completed experience summary')
                for item in row['files']:
                    view._data('records/' + key + '/' + item['path'])
                records.append({'record_id': key, 'digest': row['digest'],
                                'scope': copy.deepcopy(row['scope'])})
        finally:
            view.close()
        sequences = {entry['own_event_seq'] for entry in iter_committed_own_events(workspace, attempt_id)}
        if (len(sequences) != cursors[agent] or
                any(seq < 1 or seq > cursors[agent] for seq in sequences)):
            raise ValueError('Interrupted source role prefix has a gap')
        rows[agent] = {'retained_own_event_count': cursors[agent],
                       'records': sorted(records, key=lambda r: r['record_id'])}
    return {'attempt_id': attempt_id, 'episode': next(iter(episodes), None),
            'scope': 'retained_committed_prefix_only', 'terminal_known': False,
            'closure_available': False, 'roles': rows}


@dataclass(frozen=True)
class InterruptedRolloutRestart(RolloutRecovery):
    """Explicit unknown-slot restart, not recovery of its unavailable world.

    The optional trusted evaluator hook receives the sealed restarted record,
    the source plan and attempt result. It must return a JSON witness with
    ``verified is True`` before another factory may run. The SDK treats task
    evidence as opaque and never calls a model or replays source gameplay.
    """
    artifact_prefix_witness: dict | None = None
    artifact_prefix_guard: object = None
    reset_retry: PreActionResetRetry | None = None

    def _inspect(self, workspace_limits):
        if ((self.artifact_prefix_witness is None) != (self.artifact_prefix_guard is None) or
                (self.artifact_prefix_guard is not None and not callable(self.artifact_prefix_guard))):
            raise ValueError('Opaque prefix witness and callable guard must be supplied together')
        plan = inspect_interrupted_rollout_restart(self.source_root, self.source_run_id,
            workspace_limits=workspace_limits, artifact_prefix_witness=self.artifact_prefix_witness,
            reset_retry=self.reset_retry)
        if self.reset_retry is not None and Path(self.registry_root).resolve() != Path(plan['reset_retry']['registry_root']):
            raise ValueError('Reset retry must retain the original shared registry')
        return plan

    def _claim(self, plan, root):
        if self.reset_retry is not None:
            certificate = _inspect_reset_retry(plan, self.reset_retry, source_root=Path(self.source_root).resolve())
            if (certificate != plan.get('reset_retry') or
                    Path(self.registry_root).resolve() != Path(certificate['registry_root']) or
                    self.execution_id != certificate['new_execution_id'] or
                    str(Path(root).resolve()) != certificate['new_branch_root']):
                raise ValueError('Reset retry proof or shared registry changed')
            return certificate['child_claim_key'], {
                'schema': RESET_RETRY_SCHEMA, 'source_sha256': plan['sha256'],
                'source_slot_sha256': plan['source_slot_sha256'],
                'execution_id': self.execution_id, 'branch': str(Path(root).resolve()),
                'restart_kind': 'explicit_pre_action_reset_retry',
                'source_outcome_known': False, 'state': 'consumed_before_copy_or_reset',
                'reset_retry': certificate}
        if plan.get('reset_retry') is not None:
            raise ValueError('Explicit reset retry authorization is required')
        return plan['source_slot_sha256'], {
            'schema': INTERRUPTED_SCHEMA, 'source_sha256': plan['sha256'],
            'source_slot_sha256': plan['source_slot_sha256'],
            'source_attempt_id': plan['interrupted_attempt']['attempt_id'],
            'execution_id': self.execution_id, 'branch': str(Path(root).resolve()),
            'restart_kind': 'interrupted_slot_t0_reexecution',
            'source_outcome_known': False, 'state': 'consumed_before_copy_or_reset'}

    async def verify_reset(self, arena, plan, *, episode):
        from .errors import RuntimeFailure
        reference = plan['reset_reference']
        journal = await arena.request('journal')
        arena._attach_task_hash(journal)
        shape = await _verify_fresh_reset(arena, journal, plan, episode=episode,
            seed=reference['seed'], initial_state=reference['initial_state'])
        return {'schema': 'agentark.interrupted_restart_reset_equivalence/0.2',
                'episode': episode, 'reference_kind': reference['kind'],
                'reference_attempt_id': reference['attempt_id'],
                'reference_record_sha256': reference['record_sha256'],
                'initial_state_sha256': reference['initial_state_sha256'],
                'original_interrupted_reset_available': False,
                'original_interrupted_outcome_known': False,
                'state_exclusions': [], 'fresh_reset_event_prefix': shape,
                'historical_artifact_producer_boundary': 'unavailable_not_compared',
                'historical_artifact_prefix_compared': False, 'equal': True}

    async def verify_artifact_prefix(self, plan, *, record_path, attempt):
        import inspect
        from .errors import RuntimeFailure
        from .numeric_json import measure
        if self.artifact_prefix_guard is None:
            return None
        import asyncio
        if asyncio.current_task().cancelling():
            raise asyncio.CancelledError
        receipt = self.artifact_prefix_guard(source_plan=copy.deepcopy(plan),
            record_path=Path(record_path), attempt=copy.deepcopy(attempt))
        if inspect.isawaitable(receipt):
            receipt = await receipt
        # A trusted hook can still accidentally swallow cancellation. Never
        # admit a new suffix factory on a retired caller's pending cancellation.
        if asyncio.current_task().cancelling():
            raise asyncio.CancelledError
        if type(receipt) is not dict or receipt.get('verified') is not True:
            raise RuntimeFailure('Caller artifact prefix verification did not pass',
                                 code='recovery_artifact_prefix_mismatch', outcome_uncertain=False)
        measure(receipt)
        return {'schema': 'agentark.interrupted_restart_artifact_prefix/0.1',
                'source_sha256': plan['sha256'], 'source_slot_sha256': plan['source_slot_sha256'],
                'attempt_id': attempt['attempt_id'],
                'witness_sha256': _digest(plan['artifact_prefix_witness']),
                'verification': copy.deepcopy(receipt)}
