"""Windows standalone evaluation claims and read-only process-crash recovery."""
from contextlib import ExitStack, contextmanager
import hashlib
import os
from pathlib import Path
import re

from .own_history import OwnHistoryStore, iter_committed_own_events
from .strategy_delivery import event_id, stream_id, validate_episode, validate_roster
from .workspace import (FileWorkspace, WorkspaceError, WorkspaceScope, _atomic,
    _entries, _exists, _fs, _is_private, _json, _lock_file, _open_directory,
    _parse, _read)


_CLAIM_SCHEMA = 'agentark.windows_evaluation_attempt/0.1'
_MAX_MARKER = 8192
_RECORD = re.compile(r'episode-([0-9a-f]{64})-[0-9a-f]{64}-(?:incomplete-)?record\.json')
_HASH = re.compile(r'[0-9a-f]{64}')


def _digest(value):
    return hashlib.sha256(_json(value)).hexdigest()


def _base(scopes):
    roster = validate_roster(tuple(scopes))
    if not all(isinstance(scopes[agent], WorkspaceScope) and scopes[agent].agent_id == agent
               for agent in roster):
        raise ValueError('Explicit matching evaluation scopes are required')
    return {'schema': _CLAIM_SCHEMA, 'scopes': [
        {'run_id': scopes[agent].run_id, 'attempt_id': scopes[agent].attempt_id,
         'agent_id': agent} for agent in roster]}


def _role_claims(base):
    return ['.evaluation-role-' + _digest(scope) + '.claim' for scope in base['scopes']]


@contextmanager
def _session(root, *, active):
    with _open_directory(root) as directory:
        if not _is_private(_fs.fstat(directory)):
            raise WorkspaceError('workspace_root_not_private')
        try:
            with _lock_file(directory, '.evaluation-session.lock', create=active,
                            blocking=False):
                yield directory
        except BlockingIOError:
            raise WorkspaceError('evaluation_workspace_live') from None


class _WindowsEvaluationLease:
    def __init__(self, workspaces):
        self.workspaces = workspaces
        self.root = next(iter(workspaces.values())).root
        self.roster = tuple(workspaces)
        self._stack = ExitStack()
        self._directory = self._stack.enter_context(_session(self.root, active=True))

    def __enter__(self):
        return self

    def __exit__(self, *exc):
        self.close()

    def close(self):
        self._stack.close()

    def _key(self, scopes):
        base = _base(scopes)
        if tuple(scopes) != self.roster:
            raise ValueError('Evaluation roster differs from the active workspace lease')
        return base, '.evaluation-' + _digest(base)

    def claim(self, scopes, arena, audit_path, *, workspaces=None):
        base, name = self._key(scopes)
        if _exists(self._directory, name + '.claim'):
            raise WorkspaceError('evaluation_attempt_already_claimed')
        for filename in _role_claims(base):
            if _exists(self._directory, filename):
                raise WorkspaceError('evaluation_attempt_already_claimed')
        for agent, workspace in (self.workspaces if workspaces is None else workspaces).items():
            if scopes[agent].attempt_id in workspace.describe()['attempt_ids']:
                raise WorkspaceError('evaluation_attempt_history_exists')
        binding = {**base, 'task_hash': arena.task_hash,
                   'runtime_hash': arena.hello['runtime_hash'],
                   'audit_path_sha256': _digest(os.path.normcase(os.path.abspath(audit_path)))}
        encoded = _json(binding)
        if len(encoded) > _MAX_MARKER:
            raise WorkspaceError('evaluation_claim_exceeds_bound')
        for filename in _role_claims(base):
            _atomic(self._directory, filename, _json({'claim': name}))
        _atomic(self._directory, name + '.claim', encoded)

    def confirm(self, scopes, episode):
        _, name = self._key(scopes)
        validate_episode(episode)
        _atomic(self._directory, name + '.episode', _json({'episode': episode}))


def inspect_interrupted_evaluation(workspace_root, *, run_id, attempt_id, agents,
                                   evaluator_record_directory, limits=None):
    """Reopen a Windows attempt's committed prefix; never reconnect, reset or submit.

    Call only after the old evaluator and its engine have stopped. No terminal
    outcome or unacknowledged suffix can be inferred from the retained prefix.
    """
    if os.name != 'nt':
        raise ValueError('Standalone interrupted evaluation inspection requires Windows')
    roster = validate_roster(agents)
    scopes = {agent: WorkspaceScope(run_id, attempt_id, agent) for agent in roster}
    base = _base(scopes)
    name = '.evaluation-' + _digest(base)
    with _session(Path(workspace_root), active=False) as directory:
        if not _exists(directory, name + '.claim'):
            raise WorkspaceError('evaluation_attempt_not_claimed')
        claim = _parse(_read(directory, name + '.claim', _MAX_MARKER))
        if (type(claim) is not dict or set(claim) != {
                *base, 'task_hash', 'runtime_hash', 'audit_path_sha256'}
                or any(claim[key] != value for key, value in base.items())
                or any(type(claim[key]) is not str or not _HASH.fullmatch(claim[key])
                       for key in ('task_hash', 'runtime_hash'))
                or claim['audit_path_sha256'] != _digest(os.path.normcase(
                    os.path.abspath(evaluator_record_directory)))):
            raise WorkspaceError('evaluation_claim_mismatch')
        for filename in _role_claims(base):
            if _parse(_read(directory, filename, _MAX_MARKER)) != {'claim': name}:
                raise WorkspaceError('evaluation_claim_mismatch')
        if not _exists(directory, name + '.episode'):
            raise WorkspaceError('evaluation_reset_outcome_unknown')
        binding = _parse(_read(directory, name + '.episode', _MAX_MARKER))
        if type(binding) is not dict or set(binding) != {'episode'}:
            raise WorkspaceError('evaluation_claim_mismatch')
        episode = validate_episode(binding['episode'])
        prefix = hashlib.sha256(episode.encode()).hexdigest()
        with _open_directory(evaluator_record_directory) as audit:
            if not _is_private(_fs.fstat(audit)):
                raise WorkspaceError('workspace_root_not_private')
            for filename in _entries(audit, 8192):
                match = _RECORD.fullmatch(filename)
                if match and match[1] == prefix:
                    raise WorkspaceError('evaluation_terminal_record_present')
        workspaces = {agent: FileWorkspace.open_existing(
            workspace_root, run_id=run_id, agent_id=agent, limits=limits) for agent in roster}
        store = OwnHistoryStore.open_read_only(workspaces=workspaces, scopes=scopes)
        cursors = store.cursors(episode)
        for metadata, _ in store._committed():
            if metadata['kind'] == 'closure' and any(
                    scope['attempt_id'] == attempt_id for scope in metadata['scopes']):
                raise WorkspaceError('evaluation_terminal_closure_present')
        roles = {}
        for agent, workspace in workspaces.items():
            actions = []
            sequences = set()
            stream = stream_id(episode, agent)
            for event in iter_committed_own_events(workspace, attempt_id):
                seq = event['own_event_seq']
                if not 1 <= seq <= cursors[agent] or event['event_id'] != event_id(stream, seq):
                    raise WorkspaceError('evaluation_history_prefix_mismatch')
                sequences.add(seq)
                if event['fact_kind'] == 'terminal':
                    raise WorkspaceError('evaluation_terminal_history_present')
                if event['fact_kind'] == 'command_result':
                    actions.append((seq, {'action_id': event['fact']['action_id'],
                                         'event_id': event['event_id'], 'body_sha256': event['sha256']}))
            if len(sequences) != cursors[agent]:
                raise WorkspaceError('evaluation_history_prefix_mismatch')
            roles[agent] = {'committed_events': len(sequences),
                            'committed_command_results': [row for _, row in sorted(actions)]}
        return {
            'schema': 'agentark.interrupted_evaluation_prefix/0.1',
            'run_id': run_id, 'attempt_id': attempt_id, 'episode': episode,
            'task_hash': claim['task_hash'], 'runtime_hash': claim['runtime_hash'],
            'scope': 'retained_committed_prefix_only', 'outcome_known': False,
            'roles': roles, 'resumed': False,
        }
