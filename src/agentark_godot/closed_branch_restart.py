"""Explicit t0 restart of a sealed truncation in an already branched rollout.

This is not a process checkpoint. It preserves original physical IDs and seals,
and requires a caller's canonical-prefix check before the next model factory.
Only a naturally completed prefix and optional action-free aborted tail qualify.
"""
from __future__ import annotations

import copy
from dataclasses import dataclass
from pathlib import Path
import re

from .records import canonical, verify, json_semantic_equal
from .recovery import (RolloutRecovery, InterruptedRolloutRestart, _inventory,
    _read, _identity, _closed_histories, _digest, _ZERO_EXECUTION_COUNTS,
    _ZERO_CALLBACK_COUNTS, _zero_counters)

SCHEMA = 'agentark.closed_branch_restart/0.1'


def inspect_closed_branch_restart(source_root, run_id, *, restart_attempt,
        target_runtime_hash, workspace_limits=None, artifact_prefix_witness=None):
    """Read-only, fully pinned source plan. No claim, model, or world is created.

    The hash and finite stall-option transition are explicit; every other
    runtime/task identity is unchanged. They are operator assertions, not a
    declaration of compatibility. Fresh reset equality and the required prefix
    guard establish the measured equivalence scope. A late aborted tail remains
    audit and own history, never a completed logical outcome.
    """
    from .rollout import RESULT_POLICY
    from .workspace import FileWorkspace
    from .seeds import resolve_rollout_seeds
    from .numeric_json import measure
    root = Path(source_root).resolve()
    if (not isinstance(run_id, str) or
            not re.fullmatch(r'[A-Za-z0-9][A-Za-z0-9_-]{0,95}', run_id) or
            type(restart_attempt) is not int or not 1 <= restart_attempt <= 1000 or
            not isinstance(target_runtime_hash, str) or
            not re.fullmatch('[0-9a-f]{64}', target_runtime_hash) or
            type(artifact_prefix_witness) is not dict):
        raise ValueError('Explicit closed-branch identity and prefix witness required')
    measure(artifact_prefix_witness)
    files = _inventory(root)
    audit = root / 'evaluator' / run_id
    config = _read(audit / 'run-config.json')
    result = _read(audit / 'rollout-result.json')
    if (config.get('run_id') != run_id or result.get('run_id') != run_id or
            config.get('result_policy') != RESULT_POLICY or
            result.get('result_policy') != RESULT_POLICY or config.get('mode') != 'sync'):
        raise ValueError('Unsupported closed-branch source contract')
    rollout = config.get('rollout', {})
    total = rollout.get('max_attempts')
    attempts = result.get('attempts')
    if (type(total) is not int or not restart_attempt <= total <= 1000 or
            result.get('max_attempts') != total or type(attempts) is not list or
            not restart_attempt <= len(attempts) <= total or
            rollout.get('seed_mode') != 'fixed' or rollout.get('history_media') is not None):
        raise ValueError('Contiguous fixed-seed sealed source attempts required')
    policies = rollout.get('history', {})
    policies = [policies] if 'sample_mode' in policies else list(policies.values())
    if not policies or any(p.get('sample_mode') != 'latest' or
            p.get('notes_scope') != 'rollout' for p in policies):
        raise ValueError('Latest sampling and rollout notes are required')
    seeds = resolve_rollout_seeds(config['seed'], seed_mode='fixed', max_attempts=total)
    records = []; physical = []; identity = None; manifest = None; agents = None
    for index, attempt in enumerate(attempts, 1):
        ident = attempt.get('attempt_id')
        if (not isinstance(ident, str) or not re.fullmatch(r'[A-Za-z0-9][A-Za-z0-9_-]{0,95}', ident) or
                ident in physical or type(attempt.get('attempt_index')) is not int or attempt.get('attempt_index') != index):
            raise ValueError('Ambiguous physical attempt identity')
        physical.append(ident)
        saved = _read(audit / (ident + '-result.json'))
        record = _read(audit / (ident + '-record.json'))
        journal = verify(record)
        status = attempt.get('status', {})
        final = journal['events'][-1]
        if (saved != attempt or attempt.get('reset_confirmed') is not True or
                attempt.get('record_saved') is not True or attempt.get('outcome_known') is not True or
                attempt.get('status_belongs_to_attempt') is False or
                status.get('running') is not False or status.get('episode') != journal.get('episode') or
                type(status.get('tick')) is not int or status.get('tick') != final['tick'] or final['kind'] != 'terminal' or
                status.get('reason') != final['data'].get('reason') or
                any(status.get(k) is not final['data'].get(k) for k in ('terminated', 'truncated')) or
                journal.get('strategy_delivery') != 'agentark.strategy_delivery/0.1' or
                attempt.get('cleanup_errors') or attempt.get('audit_errors')):
            raise ValueError('Unconfirmed or unclosed physical attempt')
        if index < restart_attempt:
            if (status.get('terminated') is not True or status.get('truncated') is not False or
                    status.get('reason') != 'task_terminal' or attempt.get('error_type') or
                    any(e.get('code') in ('provider_failure', 'model_timeout') or
                        e.get('reason') == 'uncertain_prior_request' for e in attempt.get('errors', []))):
                raise ValueError('Selected prefix must contain only natural completed outcomes')
        elif index == restart_attempt:
            if status.get('terminated') is not False or status.get('truncated') is not True:
                raise ValueError('Selected restart must be a sealed truncated attempt')
        else:
            # This proves no gameplay action in the superseded tail. Native
            # provider invocation/claim evidence is separately pinned by operator.
            if (status.get('tick') != 0 or status.get('reason') != 'aborted' or
                    status.get('terminated') is not False or status.get('truncated') is not True or
                    status.get('active_code_agents') != [] or
                    not _zero_counters(status.get('execution_counts'), _ZERO_EXECUTION_COUNTS) or
                    not _zero_counters(status.get('native_callback_counts'), _ZERO_CALLBACK_COUNTS) or
                    any(e['kind'] not in ('reset', 'artifact_published', 'terminal') or e['tick'] != 0
                        for e in journal['events']) or journal.get('late_attempts') != [] or
                    canonical(journal['events'][0]['data']['state']) != canonical(final['data']['state'])):
                raise ValueError('Superseded tail is not a sealed action-free tick-zero abort')
        current = _identity(journal)
        if identity is None:
            identity = current; agents = journal.get('episode_agents'); manifest = journal.get('manifest')
        if (current != identity or journal.get('episode_agents') != agents or journal.get('manifest') != manifest or
                journal.get('seed') != seeds[index - 1] or attempt.get('seed') != seeds[index - 1] or
                journal.get('mode') != 'sync' or not json_semantic_equal(journal.get('config'), config['task_config']) or
                journal.get('task_hash') != config.get('task_hash')):
            raise ValueError('Source task/runtime/seed/config identity changed')
        records.append(record)
    expected = {ident + '-' + suffix + '.json' for ident in physical for suffix in ('record', 'result')}
    actual = {p.name for p in audit.iterdir() if re.fullmatch(
        r'(?:attempt-[0-9]{6}|restart-[0-9]{6}-[A-Za-z0-9_-]+)-(?:record|result)\.json', p.name)}
    if expected != actual:
        raise ValueError('Unexpected source attempt files')
    previous = result.get('recovery')
    if previous is not None:
        if (type(previous) is not dict or type(previous.get('attempt_ids')) is not dict or
                type(previous.get('restart_attempt')) is not int or
                not 1 <= previous['restart_attempt'] <= total or
                set(previous['attempt_ids']) != {str(i) for i in range(previous['restart_attempt'], total + 1)}):
            raise ValueError('Missing source recovery lineage')
        for ordinal, ident in previous['attempt_ids'].items():
            if (not isinstance(ordinal, str) or not ordinal.isdecimal() or
                    not 1 <= int(ordinal) <= total or
                    (int(ordinal) <= len(physical) and physical[int(ordinal) - 1] != ident)):
                raise ValueError('Source recovery lineage differs from physical attempts')
        if _read(audit / 'recovery-claim.json') != {k: v for k, v in previous.items() if k not in (
                'restart_attempt', 'attempt_ids', 'new_world', 'source_final_result', 'source_stop_reason',
                'qualification_scope', 'reset_equivalence', 'artifact_prefix_verification')}:
            raise ValueError('Source consumed claim differs from rollout lineage')
    if (manifest.get('simulation', 'explicit_state') != 'explicit_state' or
            manifest.get('lifecycle', {}).get('scheduler') in ('sync_autonomous_single', 'native_input_barrier_single')):
        raise ValueError('Only synchronous explicit-state input-waiting tasks qualify')
    workspaces = {a: FileWorkspace.open_existing(root / 'agents', run_id=run_id, agent_id=a,
                    limits=workspace_limits) for a in agents}
    _closed_histories(workspaces, records)
    histories = {}
    for agent, workspace in workspaces.items():
        if set(workspace.describe()['attempt_ids']) - set(physical) - set(
                (previous or {}).get('retained_history_attempt_ids', ())):
            # An older interrupted source may be preserved by the parent's
            # pinned recovery-source rather than repeated in its claim.
            source_plan = _read(audit / 'recovery-source.json') if previous else {}
            allowed = set(physical) | set(source_plan.get('retained_history_attempt_ids', ()))
            if set(workspace.describe()['attempt_ids']) - allowed:
                raise ValueError('Unattributed historical workspace attempts')
        histories[agent] = []
        for index, ident in enumerate(physical[:restart_attempt - 1], 1):
            view = workspace.begin(allowed_attempt_ids=(ident,))
            try:
                paths = ['records/' + key + '/attempt-experience.json' for key, row in view._records.items()
                    if row['scope']['source'] == 'experience' and any(
                        f['path'] == 'attempt-experience.json' for f in row['files'])]
                if len(paths) != 1:
                    raise ValueError('Missing or ambiguous natural experience summary')
                import json
                summary = json.loads(view._data(paths[0])['data'])
                if (summary.get('attempt_index') != index or summary.get('attempt_id') != ident or
                        any(s.get('input', {}).get('agent') != agent for s in summary.get('steps', []))):
                    raise ValueError('Experience physical identity/owner mismatch')
                policy = rollout['history']; policy = policy if 'sample_mode' in policy else policy[agent]
                if len(summary['steps']) >= policy['max_history_steps_per_attempt']:
                    raise ValueError('Trimmed historical ordinals cannot be reconstructed')
                for step in summary['steps']:
                    archive = step.get('archive') or {}; row = view._records.get(archive.get('record_id'))
                    if row is None or row['digest'] != archive.get('digest') or row['scope'] != archive.get('scope'):
                        raise ValueError('Original experience archive identity mismatch')
                for key, row in view._records.items():
                    for item in row['files']: view._data('records/' + key + '/' + item['path'])
                histories[agent].append(summary)
            finally:
                view.close()
    if _inventory(root) != files:
        raise ValueError('Source changed during closed-branch inspection')
    target_config = copy.deepcopy(config)
    target_config['rollout']['stop_on_non_natural'] = True
    target_identity = copy.deepcopy(identity); target_identity['runtime_hash'] = target_runtime_hash
    target_identity['runtime_options']['delivery_stall_timeout'] = 120.0
    failed = records[restart_attempt - 1]
    from dataclasses import asdict
    body = {'schema': SCHEMA, 'source_run_id': run_id, 'restart_attempt': restart_attempt,
        'config': target_config, 'source_config': config, 'identity': target_identity, 'source_identity': identity,
        'runtime_transition': {'source_runtime_hash': identity['runtime_hash'], 'target_runtime_hash': target_runtime_hash,
            'source_runtime_options': identity['runtime_options'], 'target_runtime_options': target_identity['runtime_options'],
            'scope': 'explicit identity transition; reset and canonical prefix require independent verification'},
        'config_transition': {'stop_on_non_natural': {'source': rollout.get('stop_on_non_natural', False), 'target': True}},
        'manifest': manifest, 'agents': agents, 'source_files': files, 'source_result': result, 'history': histories,
        'workspace_limits': asdict(next(iter(workspaces.values())).limits),
        'physical_attempt_ids': {str(i): ident for i, ident in enumerate(physical, 1)},
        'superseded_tail': copy.deepcopy(attempts[restart_attempt:]),
        'retained_history_attempt_ids': sorted({ident for ws in workspaces.values() for ident in ws.describe()['attempt_ids']}),
        'failed_record_sha256': failed['sha256'], 'source_slot_sha256': failed['sha256'],
        'failed_initial_state': failed['journal']['events'][0]['data']['state'],
        'failed_initial_state_sha256': _digest(failed['journal']['events'][0]['data']['state']),
        'failed_terminal_state_sha256': _digest(failed['journal']['events'][-1]['data']['state']),
        'failed_initial_equals_terminal': canonical(failed['journal']['events'][0]['data']['state']) ==
            canonical(failed['journal']['events'][-1]['data']['state']),
        'artifact_prefix_witness': copy.deepcopy(artifact_prefix_witness)}
    return {**body, 'sha256': _digest(body)}


@dataclass(frozen=True)
class ClosedBranchRestart(RolloutRecovery):
    restart_attempt: int = 1
    target_runtime_hash: str = ''
    artifact_prefix_witness: dict | None = None
    artifact_prefix_guard: object = None

    def _inspect(self, workspace_limits):
        if not callable(self.artifact_prefix_guard):
            raise ValueError('A canonical-prefix guard is required before the next factory')
        return inspect_closed_branch_restart(self.source_root, self.source_run_id,
            restart_attempt=self.restart_attempt, target_runtime_hash=self.target_runtime_hash,
            workspace_limits=workspace_limits, artifact_prefix_witness=self.artifact_prefix_witness)

    def _claim(self, plan, root):
        return plan['failed_record_sha256'], {'schema': SCHEMA, 'source_sha256': plan['sha256'],
            'source_slot_sha256': plan['failed_record_sha256'], 'execution_id': self.execution_id,
            'registry_root': str(Path(self.registry_root).resolve()),
            'branch': str(Path(root).resolve()), 'restart_kind': 'sealed_truncation_t0_reexecution',
            'runtime_transition': plan['runtime_transition'], 'source_outcome_known': True,
            'state': 'consumed_before_copy_or_reset'}

    def import_prefix_records(self, plan, audit_dir):
        import hashlib
        import os
        for index in range(1, plan['restart_attempt']):
            ident = plan['physical_attempt_ids'][str(index)]
            for suffix in ('record', 'result'):
                name = ident + '-' + suffix + '.json'; relative = f'evaluator/{self.source_run_id}/{name}'
                expected = plan['source_files'][relative]; digest = hashlib.sha256(); count = 0
                with open(Path(self.source_root) / relative, 'rb') as src, open(Path(audit_dir) / name, 'xb') as dst:
                    for block in iter(lambda: src.read(1024 * 1024), b''):
                        dst.write(block); digest.update(block); count += len(block)
                    dst.flush(); os.fsync(dst.fileno())
                if count != expected['bytes'] or digest.hexdigest() != expected['sha256']:
                    raise ValueError('Original physical prefix changed during copy')
        fd = os.open(audit_dir, os.O_RDONLY | os.O_DIRECTORY)
        try: os.fsync(fd)
        finally: os.close(fd)

    verify_artifact_prefix = InterruptedRolloutRestart.verify_artifact_prefix
