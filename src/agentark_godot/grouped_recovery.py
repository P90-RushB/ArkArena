"""Explicit continuation after a durably closed grouped-game boundary.

No live world, action authority, or unfinished model request is restored.  A
private boundary witness is required; absence of an incomplete record is not
evidence that no game started.  Every imported byte remains immutable in a new
branch, and a durable external claim prevents automatic duplicate continuation.
"""
from __future__ import annotations

import copy
from dataclasses import asdict, dataclass, replace
import hashlib
import json
import os
from pathlib import Path
import re

from .records import json_semantic_equal, verify
from .recovery import RolloutRecovery, _closed_histories, _digest, _identity, _inventory, _read

SCHEMA = 'agentark.grouped_rollout_recovery/0.1'


def _private_game_directory(audit, logical, game):
    return Path(audit) / f'attempt-{logical:06d}' / f'game-{game:06d}'


def _cache(value, *, ordinal, logical, agents, journal):
    from .grouped_attempts import StrategyCache
    if (type(value) is not dict or value.get('schema') != 'agentark.strategy_cache/0.1' or
            value.get('attempt_index') != logical or value.get('game_ordinal') != ordinal or
            type(value.get('actions')) is not dict or set(value['actions']) != set(agents) or
            type(value.get('source_sha256')) is not dict or set(value['source_sha256']) != set(agents)):
        raise ValueError('Missing or mismatched grouped strategy cache')
    cache = StrategyCache(); cache.begin(logical)
    for agent in agents:
        cache.capture(agent, logical, value['actions'][agent], None, first=True)
        if cache.digest(agent) != value['source_sha256'][agent]:
            raise ValueError('Grouped strategy source hash mismatch')
        # Bind private cache bytes to the latest own native generation in the
        # sealed journal, including an explicitly rejected/repairable source.
        owners = [event.get('data', {}).get('owner', {}) for event in journal['events']]
        owners = [owner for owner in owners if type(owner) is dict and
                  owner.get('agent') == agent and type(owner.get('generation')) is int and
                  type(owner.get('source_hash')) is str]
        if not owners:
            raise ValueError('Grouped cache has no original own-generation witness')
        latest = max(owner['generation'] for owner in owners)
        if {owner['source_hash'] for owner in owners if owner['generation'] == latest} != {cache.digest(agent)}:
            raise ValueError('Grouped cache differs from latest original own strategy')
    return cache


def inspect_grouped_recovery(source_root, run_id, *, workspace_limits=None):
    """Read-only full-inventory plan for the next never-started physical game."""
    from .rollout import ExperienceStore, HistoryPolicy, RESULT_POLICY, derive_final_result
    from .workspace import FileWorkspace
    from .grouped_attempts import game_identity
    from .seeds import resolve_rollout_seeds

    if (type(run_id) is not str or not re.fullmatch(r'[A-Za-z0-9][A-Za-z0-9_-]{0,95}', run_id) or
            Path(source_root).is_symlink()):
        raise ValueError('Invalid grouped recovery source identity')
    root = Path(source_root).resolve()
    if root.is_dir() and {entry.name for entry in root.iterdir()} - {'agents', 'human', 'evaluator'}:
        raise ValueError('Grouped recovery source must be only the runtime workspace; exclude video derivatives')
    files = _inventory(root)
    audit = root / 'evaluator' / run_id
    config = _read(audit / 'run-config.json')
    state = _read(audit / 'grouped-state.json')
    if (config.get('run_id') != run_id or config.get('result_policy') != RESULT_POLICY or
            type(state) is not dict or state.get('schema') != 'agentark.grouped_boundary/0.1' or
            state.get('state') != 'closed_boundary'):
        raise ValueError('Grouped recovery requires an explicit closed boundary; in-progress games cannot continue')
    rollout = config.get('rollout', {})
    total, size = rollout.get('max_attempts'), rollout.get('games_per_attempt')
    completed = state.get('completed_games')
    if (type(total) is not int or type(size) is not int or not 1 <= total <= 1000 or
            not 2 <= size <= 1000 or total * size > 1000 or type(completed) is not int or
            not 1 <= completed < total * size or type(state.get('next_game')) is not int or
            state['next_game'] != completed + 1 or config.get('mode') not in ('sync', 'async')):
        raise ValueError('Invalid or already-complete grouped boundary')
    physical = state.get('physical_attempt_ids')
    if (type(physical) is not dict or set(physical) != {str(i) for i in range(1, completed + 1)} or
            any(type(ident) is not str or not re.fullmatch(r'[A-Za-z0-9][A-Za-z0-9_-]{0,95}', ident)
                for ident in physical.values()) or len(set(physical.values())) != completed):
        raise ValueError('Ambiguous grouped physical prefix identity')
    seeds = resolve_rollout_seeds(config['seed'], seed_mode=rollout['seed_mode'], max_attempts=total * size)
    record_names = []; record_hashes = []; results = []; cached = None
    identity = agents = manifest = None
    expected_evaluator_files = set()
    for ordinal in range(1, completed + 1):
        ident = physical[str(ordinal)]
        logical, game, _ = game_identity(ordinal, size)
        saved = _read(audit / (ident + '-result.json'))
        record = _read(audit / (ident + '-record.json'))
        journal = verify(record)
        status = saved.get('status', {}); final = journal['events'][-1]
        if (saved.get('attempt_id') != ident or saved.get('attempt_index') != ordinal or
                saved.get('game_ordinal') != ordinal or saved.get('logical_attempt_index') != logical or
                saved.get('game_index') != game or saved.get('reset_confirmed') is not True or
                saved.get('record_saved') is not True or saved.get('outcome_known') is not True or
                saved.get('status_belongs_to_attempt') is False or saved.get('cleanup_errors') or
                saved.get('audit_errors') or saved.get('error_type') or
                status.get('running') is not False or status.get('terminated') is not True or
                status.get('truncated') is not False or status.get('reason') != 'task_terminal' or
                status.get('episode') != journal.get('episode') or status.get('tick') != final['tick'] or
                final['kind'] != 'terminal' or final['data'].get('terminated') is not True or
                final['data'].get('truncated') is not False or final['data'].get('reason') != 'task_terminal' or
                journal.get('strategy_delivery') != 'agentark.strategy_delivery/0.1' or
                any(error.get('code') in ('provider_failure', 'model_timeout') or
                    error.get('reason') == 'uncertain_prior_request' for error in saved.get('errors', []))):
            raise ValueError('Grouped prefix contains an incomplete or unqualified game')
        current = _identity(journal)
        if identity is None:
            identity = current; agents = journal.get('episode_agents'); manifest = journal.get('manifest')
            if (type(agents) is not list or not agents or len(set(agents)) != len(agents) or
                    manifest.get('code_profile') != 'native_gdscript_trusted'):
                raise ValueError('Grouped source lacks a native persistent roster')
        if (current != identity or journal.get('episode_agents') != agents or journal.get('manifest') != manifest or
                journal.get('seed') != seeds[ordinal - 1] or saved.get('seed') != seeds[ordinal - 1] or
                journal.get('mode') != config['mode'] or not json_semantic_equal(journal.get('config'), config['task_config']) or
                journal.get('task_hash') != config.get('task_hash')):
            raise ValueError('Grouped source runtime/task/seed/config identity changed')
        qualified = derive_final_result({'max_attempts': ordinal, 'attempts': [saved],
            'recovery': {'attempt_ids': {str(ordinal): ident}}}, agents)
        if qualified['availability'] != 'available' or qualified['qualified'] is not True:
            raise ValueError('Grouped prefix lacks a conclusive qualified categorical outcome')
        directory = _private_game_directory(audit, logical, game)
        cached = _read(directory / 'strategy-cache.json')
        _cache(cached, ordinal=ordinal, logical=logical, agents=agents, journal=journal)
        index = _read(directory / 'index.json')
        if (index.get('schema') != 'agentark.attempt_game/0.1' or index.get('attempt_index') != logical or
                index.get('game_index') != game or index.get('game_ordinal') != ordinal or
                index.get('physical_attempt_id') != ident or index.get('record') != f'../../{ident}-record.json' or
                index.get('result') != f'../../{ident}-result.json' or
                index.get('strategy_source_sha256') != cached['source_sha256']):
            raise ValueError('Grouped archive index binding mismatch')
        expected_evaluator_files.update({ident + '-record.json', ident + '-result.json'})
        record_names.append(ident + '-record.json'); record_hashes.append(record['sha256']); results.append(saved)
    actual_evaluator_files = {p.name for p in audit.iterdir() if p.name.endswith(('-record.json', '-result.json'))
                              and p.name != 'rollout-result.json'}
    if actual_evaluator_files != expected_evaluator_files:
        raise ValueError('Unattributed or interrupted evaluator game files')
    expected_games = {str(_private_game_directory(audit, *game_identity(i, size)[:2]).relative_to(audit))
                      for i in range(1, completed + 1)}
    if {str(path.parent.relative_to(audit)) for path in audit.glob('attempt-*/game-*/*')
            if path.name in ('index.json', 'strategy-cache.json', 'experience-checkpoint.json')} != expected_games:
        raise ValueError('Unattributed grouped checkpoint files')

    workspaces = {agent: FileWorkspace.open_existing(root / 'agents', run_id=run_id,
                    agent_id=agent, limits=workspace_limits) for agent in agents}
    # Keep only one complete journal in memory at a time. A thirty-game source
    # may be large even though every individual game stays within its bound.
    del record, journal
    inspector = _closed_histories(workspaces, (_read(audit / name) for name in record_names))
    # No extra raw own-history episode/scope may hide a game whose ordinary
    # model workspace happens to be empty.
    for metadata, _ in inspector._committed():
        if any(scope['run_id'] != run_id or scope['agent_id'] not in agents or
               scope['attempt_id'] not in physical.values() for scope in metadata['scopes']):
            raise ValueError('Unattributed source own-history scope')
    raw_policies = rollout['history']
    raw_policies = ({agent: raw_policies for agent in agents} if 'sample_mode' in raw_policies else raw_policies)
    if set(raw_policies) != set(agents):
        raise ValueError('Grouped source history roster mismatch')
    policies = {agent: replace(HistoryPolicy(**raw),
                    max_history_attempts=min(1000, raw['max_history_attempts'] * size),
                    sample_size=min(1000, raw['sample_size'] * size)) for agent, raw in raw_policies.items()}
    logical, game, _ = game_identity(completed, size)
    checkpoint = _read(_private_game_directory(audit, logical, game) / 'experience-checkpoint.json')
    experience = ExperienceStore(agents, policies, sampling_seed=rollout['sampling_seed'])
    experience.restore_checkpoint(checkpoint)
    histories = {}
    for agent, workspace in workspaces.items():
        if set(workspace.describe()['attempt_ids']) - set(physical.values()):
            raise ValueError('Unattributed role workspace game')
        view = workspace.begin(allowed_attempt_ids=tuple(physical.values()))
        try:
            summaries = {}
            for key, row in view._records.items():
                for item in row['files']:
                    if row['scope']['source'] == 'experience' and item['path'] == 'attempt-experience.json':
                        data = view._data('records/' + key + '/' + item['path'])['data']
                        ident = row['scope']['attempt_id']
                        if ident in summaries: raise ValueError('Ambiguous role game experience')
                        summaries[ident] = json.loads(data)
            for ordinal, ident in physical.items():
                summary = summaries.get(ident)
                if (type(summary) is not dict or summary.get('attempt_id') != ident or
                        summary.get('attempt_index') != int(ordinal)):
                    raise ValueError('Missing or mismatched role game experience')
                for step in summary.get('steps', []):
                    archive = step.get('archive') or {}; row = view._records.get(archive.get('record_id'))
                    if (step.get('input', {}).get('agent') != agent or row is None or
                            row['scope']['attempt_id'] != ident or row['scope']['agent_id'] != agent or
                            row['digest'] != archive.get('digest') or row['scope'] != archive.get('scope')):
                        raise ValueError('Grouped history source/role archive binding mismatch')
            for episode in experience._completed[agent]:
                if episode != summaries.get(episode['attempt_id']):
                    raise ValueError('Experience checkpoint differs from archived original')
            histories[agent] = [summaries[physical[str(i)]] for i in range(1, completed + 1)]
        finally:
            view.close()
    if (audit / 'rollout-result.json').exists():
        source_result = _read(audit / 'rollout-result.json')
        if (source_result.get('run_id') != run_id or source_result.get('result_policy') != RESULT_POLICY or
                source_result.get('max_attempts') != total or source_result.get('games_per_attempt') != size or
                source_result.get('attempts') != results):
            raise ValueError('Grouped final receipt differs from closed prefix')
    else:
        # A crash after the closed witness but before final receipt publication
        # is safe; reconstruct only from exact completed originals.
        source_result = {'schema': 'agentark.rollout/0.2', 'run_id': run_id, 'result_policy': RESULT_POLICY,
            'max_attempts': total, 'games_per_attempt': size, 'total_games': total * size,
            'attempt_score_aggregation': rollout['attempt_score_aggregation'], 'attempts': results,
            'stop_reason': 'closed_boundary_without_final_receipt'}
        source_result['final_result'] = derive_final_result(source_result, agents)
    if _inventory(root) != files:
        raise ValueError('Grouped recovery source changed during verification')
    body = {'schema': SCHEMA, 'source_run_id': run_id, 'restart_game': completed + 1,
        'completed_results': results, 'config': config, 'source_result': source_result,
        'identity': identity, 'manifest': manifest, 'agents': agents, 'source_files': files,
        'workspace_limits': asdict(next(iter(workspaces.values())).limits), 'boundary': state,
        'history': histories, 'experience_checkpoint': checkpoint,
        'strategy_actions': cached['actions'], 'strategy_attempt': logical,
        'source_slot_sha256': _digest({'schema': SCHEMA, 'run_id': run_id,
            'record_sha256': record_hashes, 'boundary': state})}
    return {**body, 'sha256': _digest(body)}


@dataclass(frozen=True)
class GroupedRolloutRecovery(RolloutRecovery):
    def _inspect(self, workspace_limits):
        return inspect_grouped_recovery(self.source_root, self.source_run_id, workspace_limits=workspace_limits)

    def _claim(self, plan, root):
        return plan['source_slot_sha256'], {'schema': SCHEMA, 'source_sha256': plan['sha256'],
            'source_slot_sha256': plan['source_slot_sha256'], 'execution_id': self.execution_id,
            'branch': str(Path(root).resolve()), 'restart_game': plan['restart_game'],
            'restart_kind': 'next_never_started_game', 'state': 'consumed_before_copy_or_reset'}

    def import_prefix_records(self, plan, audit_dir):
        """Copy exact sealed originals and private checkpoints, not new results."""
        source_audit = f'evaluator/{self.source_run_id}/'
        names = set()
        for row in plan['completed_results']:
            names.update({row['attempt_id'] + '-record.json', row['attempt_id'] + '-result.json'})
            prefix = f"attempt-{row['logical_attempt_index']:06d}/game-{row['game_index']:06d}/"
            names.update(key[len(source_audit):] for key in plan['source_files']
                         if key.startswith(source_audit + prefix))
        for name in sorted(names):
            relative = source_audit + name; expected = plan['source_files'][relative]
            target = Path(audit_dir) / name; target.parent.mkdir(parents=True, exist_ok=True, mode=0o700)
            digest = hashlib.sha256(); count = 0
            with open(Path(self.source_root) / relative, 'rb') as source, target.open('xb') as destination:
                for block in iter(lambda: source.read(1024 * 1024), b''):
                    destination.write(block); digest.update(block); count += len(block)
                destination.flush(); os.fsync(destination.fileno())
            if count != expected['bytes'] or digest.hexdigest() != expected['sha256']:
                raise ValueError('Grouped original changed during import; claim stays consumed')
        for directory, _, _ in os.walk(audit_dir, topdown=False):
            fd = os.open(directory, os.O_RDONLY | os.O_DIRECTORY)
            try: os.fsync(fd)
            finally: os.close(fd)
