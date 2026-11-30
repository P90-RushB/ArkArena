"""First-class attempts, isolated strategies, and same-role durable experience.

Only the evaluator owns worlds and action authority. A history sample is evidence,
never an observation token that can be submitted again. Runtime faults propagate;
there is no automatic replay, uncertain-action retry, or crash-resume claim.
"""
from __future__ import annotations

import copy
import asyncio
from dataclasses import asdict, dataclass, field, replace
import inspect
import json
import hashlib
import os
from pathlib import Path
import random
import re
import stat
import uuid
from contextlib import nullcontext

from .evaluator import evaluate, validate_evaluation_limits, validate_poll_interval
from .finalization import _Finalization, _DeliveryCoordinator, _durable_record
from .harness import SimpleHarness, archive_value, project_input
from .records import seal, verify
from .numeric_json import measure
from .errors import ActionRejected
from .temporal_history import HistoryMediaPolicy
from .seeds import resolve_rollout_seeds


RESULT_POLICY = 'last_configured_attempt'


async def _settled_record_transaction(function, *args):
    """Settle a started disk transaction without losing an earlier cancellation."""
    job = asyncio.create_task(asyncio.to_thread(function, *args))
    interrupted = None
    while not job.done():
        try:
            await asyncio.shield(job)
        except asyncio.CancelledError as exc:
            if interrupted is None:
                interrupted = exc
        except BaseException:
            break
    try:
        result = job.result()
    except BaseException as problem:
        if interrupted is not None:
            interrupted.add_note('Record transaction failed during cancellation: ' + type(problem).__name__)
            raise interrupted from problem
        raise
    if interrupted is not None:
        raise interrupted
    return result


class _RolloutRecordCapture:
    """One attempt's verified durable record, independent of lease cleanup.

    Keep the shared journal reference only until this attempt's closure/recovery
    settles. The disk transaction assigns it before cancellation is re-raised.
    No unrelated existing path is ever adopted as evidence.
    """
    def __init__(self, path, *, episode, task_hash=None):
        self.path = Path(path)
        self.episode = episode
        self.task_hash = task_hash
        self.record = None
        self.release_confirmed = False
        self.before_release = False

    def _persist(self, journal):
        record = seal(journal)
        verify(record)
        if (self.episode is not None and journal.get('episode') != self.episode or
                self.task_hash is not None and journal.get('task_hash') != self.task_hash):
            from .errors import RuntimeFailure
            raise RuntimeFailure('Journal does not belong to the active attempt',
                code='record_episode_changed', outcome_uncertain=False)
        _durable_record(self.path, record)
        self.record = record

    async def __call__(self, journal):
        await _settled_record_transaction(self._persist, journal)

    async def readback(self):
        if self.record is None:
            raise ValueError('No record captured by this attempt')
        # Revalidate the exact bytes written by this sink; cannot adopt a stale,
        # replaced, symlinked or self-consistently rewritten record at the path.
        def check():
            verify(self.record)
            if os.name == 'nt':
                from .finalization import _windows_record_readback
                from .workspace import _fs, _is_private, _open_directory
                with _open_directory(self.path.parent) as directory:
                    if not _is_private(_fs.fstat(directory)):
                        raise ValueError('Captured record directory must remain private')
                    _windows_record_readback(directory, self.path.name, self.record)
                return
            for parent in self.path.absolute().parents:
                if not stat.S_ISDIR(parent.lstat().st_mode):
                    raise ValueError('Captured record ancestry changed')
            expected, length = hashlib.sha256(), 0
            for fragment in json.JSONEncoder(ensure_ascii=False, allow_nan=False, indent=2).iterencode(self.record):
                data = fragment.encode('utf-8')
                expected.update(data)
                length += len(data)
            descriptor = os.open(self.path, os.O_RDONLY | os.O_NOFOLLOW | os.O_NONBLOCK)
            with os.fdopen(descriptor, 'rb') as stream:
                info = os.fstat(stream.fileno())
                if (not stat.S_ISREG(info.st_mode) or info.st_uid != os.geteuid()
                        or info.st_mode & 0o077 or info.st_nlink != 1 or info.st_size != length):
                    raise ValueError('Captured record must remain a private regular file')
                actual, remaining = hashlib.sha256(), length
                while remaining:
                    block = stream.read(min(262144, remaining))
                    if not block:
                        raise ValueError('Captured record was truncated during readback')
                    actual.update(block)
                    remaining -= len(block)
                after = os.fstat(stream.fileno())
                if stream.read(1) or any(getattr(info, key) != getattr(after, key) for key in
                        ('st_dev', 'st_ino', 'st_size', 'st_mtime_ns', 'st_ctime_ns', 'st_mode', 'st_nlink')):
                    raise ValueError('Captured record changed during readback')
            if actual.digest() != expected.digest():
                raise ValueError('Captured record bytes changed')
        await _settled_record_transaction(check)
        return self.record


async def _capture_rollout_journal(arena, capture):
    # Older trusted test/adaptor arenas may expose the historical no-argument
    # journal method. Decide before the request, never retry after TypeError.
    supports_sink = 'before_release' in inspect.signature(arena.journal).parameters
    if supports_sink:
        capture.before_release = True
        await arena.journal(before_release=capture)
        capture.release_confirmed = True
    else:
        await capture(await arena.journal())
        capture.release_confirmed = True
    if capture.record is None:
        raise RuntimeError('Journal provider did not invoke its evidence sink')
    return capture.record


def public_attempt_context(attempt_index, max_attempts, *, game_index=1, games_per_attempt=1, game_ordinal=None, attempt_score_aggregation="mean"):
    """Public attempt metadata only; never seed, peer state or authority."""
    if (type(attempt_index) is not int or
            type(games_per_attempt) is not int or not 1 <= games_per_attempt <= 1000 or
            type(max_attempts) is not int or not 1 <= max_attempts*games_per_attempt <= 1000 or
            type(game_index) is not int or not 1 <= game_index <= games_per_attempt or
            attempt_score_aggregation not in ('mean','sum','min','max') or
            (game_ordinal is not None and (type(game_ordinal) is not int or
                game_ordinal != (attempt_index-1)*games_per_attempt+game_index))):
        raise ValueError('Invalid grouped public context')
    if (type(max_attempts) is not int or not 1 <= max_attempts <= 1000 or
            type(attempt_index) is not int or not 1 <= attempt_index <= max_attempts):
        raise ValueError('Invalid public rollout attempt')
    context = {'schema': 'agentark.rollout_attempt/0.1', 'current_attempt': attempt_index,
            'total_attempts': max_attempts, 'result_policy': RESULT_POLICY,
            'final_attempt_index': max_attempts, 'is_final_attempt': attempt_index == max_attempts}
    if games_per_attempt != 1:
        if type(game_index) is not int or not 1 <= game_index <= games_per_attempt:
            raise ValueError('Invalid game index')
        context.update(current_game=game_index, games_per_attempt=games_per_attempt,
            game_ordinal=game_ordinal or ((attempt_index-1)*games_per_attempt+game_index),
            total_games=max_attempts*games_per_attempt, strategy_update_boundary='attempt',
            attempt_score_aggregation=attempt_score_aggregation)
    return context


def attempt_instructions(attempt_index, max_attempts, **game):
    context = public_attempt_context(attempt_index, max_attempts, **game)
    if game.get("games_per_attempt", 1) > 1:
        return (f"Logical attempt {attempt_index} of {max_attempts}; game {context['current_game']} of {context['games_per_attempt']}. "
            "Write a persistent native strategy at the first game of each attempt; the same source is automatically reinstalled with fresh state for subsequent games. "
            "Only explicit runtime repair decisions allow fixes within an attempt; do not use repairs for tactical updates. "
            "Review own previous games and update strategy only at the next attempt. "
            "Only all games of the final configured attempt determine the final numeric aggregate; earlier attempts are practice, not best-of or cumulative. "
            "Categorical game outcomes remain separate; numeric scores never imply victory. "
            "Single-game rules remain unchanged. Public rollout context: " + json.dumps(context, separators=(",", ":")) + "\n")
    return (f'Rollout attempt {attempt_index} of {max_attempts}. '
        f'Only the result of the last configured attempt, attempt {max_attempts}, is the final rollout result. '
        'Earlier attempts are practice/history, not best-of, cumulative or any-success scoring. '
        'If the final configured attempt is not reached or has no conclusive outcome, the final result is unavailable; '
        'an earlier success never replaces it. These configured attempt counts and final-attempt ordinals override '
        'default or canonical profile counts in the task description; all single-episode rules, action limits and '
        'victory conditions remain unchanged. Public rollout context: ' +
        json.dumps(context, separators=(',', ':')) + '\n')


def derive_final_result(result, agents, *, failure_reason=None):
    """Select configured N, independently of audit/cleanup qualification.

    Never select the last *available* attempt or infer outcomes from scores.
    Known final physical outcomes survive failed recording/cleanup, with an
    explicit unqualified result. Aborted/uncertain outcomes remain unselected.
    This is a projection of this run, not a historical-results migration.
    """
    if result.get('games_per_attempt', 1) > 1:
        from .grouped_attempts import derive_grouped_final_result
        return derive_grouped_final_result(result, agents, failure_reason=failure_reason)
    total = result['max_attempts']
    public_attempt_context(1, total)
    attempt_id = (result.get('recovery', {}).get('attempt_ids', {}).get(str(total))
                  or f'attempt-{total:06d}')
    selected = [entry for entry in result.get('attempts', [])
                if entry.get('attempt_index') == total and entry.get('attempt_id') == attempt_id]
    final = {'schema': 'agentark.rollout_final_result/0.1', 'policy': RESULT_POLICY,
             'attempt_index': total, 'attempt_id': attempt_id, 'availability': 'not_run',
             'outcome_known': False, 'outcome': None, 'scores': None,
             'reason': 'configured_final_attempt_not_run', 'observed_status': None,
             'qualified': False, 'qualification_reason': 'final_result_unavailable'}
    if not selected:
        return final
    final['availability'] = 'unavailable'
    if len(selected) != 1:
        final['reason'] = 'ambiguous_final_attempt'
        return final
    attempt = selected[0]
    status = attempt.get('status')
    if attempt.get('reset_confirmed') is not True or attempt.get('status_belongs_to_attempt') is False:
        final['reason'] = 'final_attempt_reset_unconfirmed'
        return final
    if not isinstance(status, dict) or status.get('running') is True:
        final['reason'] = 'final_attempt_terminal_status_unavailable'
        return final
    if status.get('terminated') is not True and status.get('truncated') is not True:
        final['reason'] = 'final_attempt_terminal_status_unavailable'
        return final
    final['observed_status'] = {key: copy.deepcopy(status.get(key)) for key in
                               ('outcome', 'scores', 'terminated', 'truncated', 'reason')}
    if status.get('truncated') is not False or status.get('reason') == 'aborted':
        final['reason'] = 'final_attempt_truncated'
        return final
    outcomes = status.get('outcome')
    # Task-specific terminal categories are allowed. Explicit non-outcomes are
    # not categorical evidence, even when a task labels its status terminal.
    if (attempt.get('outcome_known') is not True or not isinstance(outcomes, dict) or
            not agents or any(type(outcomes.get(agent)) is not str or
                not outcomes[agent].strip() or outcomes[agent].lower() in
                ('ongoing', 'unknown', 'unavailable', 'pending') for agent in agents)):
        final['reason'] = 'final_attempt_outcome_unknown'
        return final
    final.update(availability='available', outcome_known=True,
        outcome={agent: copy.deepcopy(outcomes[agent]) for agent in agents},
        scores={agent: copy.deepcopy(status.get('scores', {}).get(agent)) for agent in agents},
        reason='configured_final_attempt_terminal')
    problem = failure_reason
    if problem is None and (result.get('stop_reason') == 'error' or result.get('error_type')):
        problem = 'rollout_error'
    if problem is None and (attempt.get('error_type') or attempt.get('audit_errors') or
                            attempt.get('cleanup_errors') or result.get('audit_error_type')):
        problem = 'final_attempt_audit_or_cleanup_error'
    if problem is None and attempt.get('record_saved') is not True:
        problem = 'final_attempt_record_unavailable'
    if problem is None and any(error.get('code') in ('provider_failure', 'model_timeout') or
            error.get('reason') == 'uncertain_prior_request' for error in attempt.get('errors', [])):
        problem = 'final_attempt_provider_failure'
    final['qualified'] = problem is None
    final['qualification_reason'] = problem or 'complete'
    return final


@dataclass(frozen=True)
class HistoryPolicy:
    """Independent same-agent retention and sampling; sample_size counts attempts.

    Original disk archives outlive working-history trimming. Visibility is bounded
    to retained prior attempts plus the current attempt, not the entire store.
    max_history_chars bounds the serialized sample, not original archive bytes.
    """
    max_history_attempts: int = 5
    max_history_steps_per_attempt: int = 100
    sample_mode: str = 'latest'
    sample_size: int = 3
    include_terminal: bool = True
    max_history_chars: int = 24000
    notes_scope: str = 'rollout'

    def __post_init__(self):
        for name, low, high in (('max_history_attempts', 0, 1000),
                                ('max_history_steps_per_attempt', 1, 100000),
                                ('sample_size', 1, 1000), ('max_history_chars', 2, 1000000)):
            value = getattr(self, name)
            if type(value) is not int or not low <= value <= high:
                raise ValueError('Invalid history ' + name)
        if self.sample_mode not in ('latest', 'random') or type(self.include_terminal) is not bool:
            raise ValueError('Invalid history sampling policy')
        if self.notes_scope not in ('rollout', 'attempt'):
            raise ValueError('Invalid notes_scope')


@dataclass(frozen=True)
class RolloutConfig:
    max_attempts: int = 1
    wall_timeout: float = 120
    model_timeout: float = 60
    max_decisions_per_agent: int = 1000
    images: bool = False
    stop_on_success: bool = False
    history: HistoryPolicy | dict[str, HistoryPolicy] = field(default_factory=HistoryPolicy)
    sampling_seed: int = 0
    peer_failure_policy: str = 'stop_all'
    min_model_start_interval: float = 0
    history_media: HistoryMediaPolicy | dict[str, HistoryMediaPolicy] | None = None
    temporal_drain_timeout: float = 120
    seed_mode: str = 'fixed'
    stop_on_non_natural: bool = False
    games_per_attempt: int = 1
    attempt_score_aggregation: str = "mean"
    poll_interval: float | None = None

    def __post_init__(self):
        validate_poll_interval(self.poll_interval)
        if type(self.games_per_attempt) is not int or not 1 <= self.games_per_attempt <= 1000:
            raise ValueError("games_per_attempt must be 1..1000")
        if type(self.max_attempts) is not int or not 1 <= self.max_attempts*self.games_per_attempt <= 1000:
            raise ValueError("total games must be 1..1000")
        if self.attempt_score_aggregation not in ("mean", "sum", "min", "max"):
            raise ValueError("Invalid attempt_score_aggregation")
        if self.games_per_attempt > 1 and self.stop_on_success:
            raise ValueError("Grouped attempts cannot stop on single-game success")
        resolve_rollout_seeds(seed_mode=self.seed_mode, max_attempts=self.max_attempts*self.games_per_attempt)
        if type(self.max_attempts) is not int or not 1 <= self.max_attempts <= 1000:
            raise ValueError('max_attempts must be 1..1000')
        validate_evaluation_limits(wall_timeout=self.wall_timeout, model_timeout=self.model_timeout,
                                   max_decisions_per_agent=self.max_decisions_per_agent,
                                   peer_failure_policy=self.peer_failure_policy,
                                   min_model_start_interval=self.min_model_start_interval)
        if type(self.images) is not bool or type(self.stop_on_success) is not bool:
            raise ValueError('images and stop_on_success must be boolean')
        if type(self.stop_on_non_natural) is not bool:
            raise ValueError('stop_on_non_natural must be boolean')
        if self.stop_on_success and self.max_attempts > 1:
            raise ValueError('stop_on_success=True conflicts with last_configured_attempt for max_attempts > 1')
        if type(self.sampling_seed) is not int:
            raise ValueError('sampling_seed must be integer')
        if not isinstance(self.history, HistoryPolicy) and not (
                isinstance(self.history, dict) and self.history and
                all(isinstance(k, str) and isinstance(v, HistoryPolicy) for k, v in self.history.items())):
            raise ValueError('history must be a policy or per-agent policy mapping')
        if self.history_media is not None and not isinstance(self.history_media, HistoryMediaPolicy) and not (
                type(self.history_media) is dict and self.history_media and
                all(type(k) is str and isinstance(v, HistoryMediaPolicy) for k, v in self.history_media.items())):
            raise ValueError('history_media must be a policy or per-agent policy mapping')
        import math
        if (type(self.temporal_drain_timeout) not in (int, float) or
                not math.isfinite(self.temporal_drain_timeout) or not 0 < self.temporal_drain_timeout <= 120):
            raise ValueError('temporal_drain_timeout must be in (0,120]')


def _indexed_files(policy):
    from .temporal_history import INDEXED_FILES_SCHEMA
    return (isinstance(policy, HistoryMediaPolicy) and
            policy.schema == INDEXED_FILES_SCHEMA and policy.delivery == 'files')


def validate_rollout_media(manifest, task_config, config, *, workspace_limits=None):
    """Pure cross-contract preflight, shared by launchers and run_rollout.

    No runtime hello, factory, workspace, view, model, filesystem or tool is
    touched. Returned policies are not proof of runtime/archive capability.
    Legacy schema0.1 keeps its exact ordered-media compatibility constraints.
    """
    from .presentation import resolve_presentation
    from .roster import resolve_agents
    from .workspace import WorkspaceLimits
    if not isinstance(config, RolloutConfig):
        raise ValueError('RolloutConfig required for media compatibility')
    agents = tuple(resolve_agents(manifest, task_config))
    presentation = resolve_presentation(manifest, task_config, images=config.images)
    media_policies = ({a: config.history_media for a in agents} if isinstance(config.history_media, HistoryMediaPolicy)
                      else {a: None for a in agents} if config.history_media is None else dict(config.history_media))
    if set(media_policies) != set(agents):
        raise ValueError('History media policies must match the exact roster')
    descriptor = manifest.get('temporal_capture')
    for policy in media_policies.values():
        if policy is not None and (descriptor is None or policy.channel != descriptor['channel']):
            raise ValueError('History media channel must match temporal capture')
        if (policy is not None and policy.delivery == 'ordered_images' and
                getattr(presentation, 'temporal_channel', None) != policy.channel):
            raise ValueError('Ordered history media requires the selected temporal model presentation')
        if (policy is not None and policy.delivery == 'files' and getattr(presentation, 'temporal_channel', None)
                and not _indexed_files(policy)):
            raise ValueError('Files-only policy cannot replace required ordered temporal images')
        if _indexed_files(policy) and presentation.temporal_channel != policy.channel:
            raise ValueError('Indexed files requires the selected exact temporal model channel')
    if getattr(presentation, 'temporal_channel', '') and any(policy is None for policy in media_policies.values()):
        raise ValueError('Selected temporal model presentation requires an explicit HistoryMediaPolicy')
    if any(_indexed_files(policy) for policy in media_policies.values()):
        limits = WorkspaceLimits() if workspace_limits is None else workspace_limits
        if type(limits) is not WorkspaceLimits:
            raise ValueError('Indexed files requires declared WorkspaceLimits')
        # Admission only guarantees that one descriptor-bounded original can be
        # retrieved. Aggregate quotas remain explicit and are never enlarged.
        if (limits.max_image_bytes < descriptor['max_frame_bytes'] or
                limits.max_total_image_bytes < descriptor['max_frame_bytes'] or
                limits.max_image_pixels < descriptor['width'] * descriptor['height']):
            raise ValueError('Indexed files limits cannot retrieve one declared original frame')
        histories = ({a: config.history for a in agents} if isinstance(config.history, HistoryPolicy)
                     else dict(config.history))
        if set(histories) != set(agents):
            raise ValueError('History policies must match the exact roster')
        if any(histories[a].max_history_attempts < config.max_attempts
               for a in agents if _indexed_files(media_policies[a])):
            raise ValueError('Indexed files requires explicit full-run archive retention')
    return media_policies


def _validate_indexed_files_harness(strategy, context, policy):
    """Structural adapter check AFTER normal bind and BEFORE reset.

    Never open a view or call a tool here. A view is admitted by the actual act
    after its input archive; preflight cannot spend quotas or freeze stale data.
    This cooperative typed adapter boundary is not a hostile-code sandbox.
    """
    from .workspace import FileWorkspace, WorkspaceScope
    if (not isinstance(strategy, SimpleHarness) or type(context.workspace) is not FileWorkspace or
            type(context.scope) is not WorkspaceScope or
            strategy.workspace is not context.workspace or strategy.workspace_scope is not context.scope or
            tuple(strategy.allowed_attempt_ids) != context.allowed_attempt_ids or
            strategy.notes_namespace != context.notes_namespace or strategy.history_media != policy or
            strategy.workspace.read_only or strategy.workspace._recovery_only or
            strategy._workspace_view is not None or strategy._agent is not None or strategy.messages or
            type(strategy.max_tool_rounds) is not int or strategy.max_tool_rounds < 1 or
            any(not callable(getattr(strategy, name, None))
                for name in ('_tool', '_begin_workspace', '_archive', 'act_with_delivery')) or
            any(not callable(getattr(strategy.model, name, None))
                for name in ('prepare_request', 'complete_prepared'))):
        raise ValueError('Indexed files requires an exact bound file-capable SimpleHarness adapter')


@dataclass(frozen=True)
class AttemptContext:
    """Factory input: own history/workspace only, not seed/config/journal/peers."""
    run_id: str
    agent: str
    attempt_index: int
    attempt_id: str
    history: tuple[dict, ...]
    workspace: object
    scope: object
    allowed_attempt_ids: tuple[str, ...]
    notes_namespace: str | None
    # Private typed producer metadata. Never inserted into the sampled entries,
    # whose old json.dumps character accounting and values remain unchanged.
    history_selection: object | None = None
    # Additive defaults preserve existing positional factory construction.
    max_attempts: int | None = None
    result_policy: str | None = None
    game_index: int = 1
    games_per_attempt: int = 1
    game_ordinal: int | None = None
    attempt_score_aggregation: str = "mean"

    @property
    def public_attempt(self):
        return (None if self.max_attempts is None else
                public_attempt_context(self.attempt_index, self.max_attempts, game_index=self.game_index,
                    games_per_attempt=self.games_per_attempt, game_ordinal=self.game_ordinal,
                    attempt_score_aggregation=self.attempt_score_aggregation))


class ExperienceStore:
    """Bounded semantic cache; disk originals and sealed summaries are separate.

    The coordinator creates this once per rollout, not once per attempt. Returned
    samples are defensive copies. Restarting a worker does not resume a world or
    an unsettled action; disk archive reopening is FileWorkspace's contract.
    """
    def __init__(self, agents, policies, *, sampling_seed=0):
        self._policies = ({a: policies for a in agents} if isinstance(policies, HistoryPolicy)
                          else dict(policies))
        if set(self._policies) != set(agents):
            raise ValueError('History policies must match the exact roster')
        self._completed = {a: [] for a in agents}
        self._current = {a: [] for a in agents}
        self._current_ordinals = {a: [] for a in agents}
        self._completed_ordinals = {a: {} for a in agents}
        self._next_ordinal = {a: 0 for a in agents}
        self._random = {a: random.Random(str(sampling_seed) + ':' + a) for a in agents}

    def record(self, agent, item, *, action=None, archive=None, error_type=None):
        if item.agent != agent:
            raise ValueError('Experience input has the wrong owner')
        policy = self._policies[agent]
        if not policy.max_history_attempts or ((item.terminated or item.truncated) and not policy.include_terminal):
            return
        projected = asdict(item)
        # Original media stays on disk; semantic context carries metadata only.
        projected['images'] = {name: {k: v for k, v in frame.items() if k != 'data'}
                               for name, frame in projected['images'].items()}
        entry = {'input': projected, 'action': copy.deepcopy(action)}
        if archive is not None:
            entry['archive'] = copy.deepcopy(archive)
        if error_type is not None:
            entry['error_type'] = error_type
        self._current[agent].append(entry)
        self._next_ordinal[agent] += 1
        self._current_ordinals[agent].append(self._next_ordinal[agent])
        del self._current[agent][:-policy.max_history_steps_per_attempt]
        del self._current_ordinals[agent][:-policy.max_history_steps_per_attempt]

    def finalize(self, agent, *, attempt_index, attempt_id, result):
        policy = self._policies[agent]
        episode = {'attempt_index': attempt_index, 'attempt_id': attempt_id,
                   'steps': self._current[agent], 'result': copy.deepcopy(result)}
        for key in ('logical_attempt_index', 'game_index', 'game_ordinal'):
            if key in result: episode[key] = result[key]
        self._current[agent] = []
        ordinals = tuple(self._current_ordinals[agent])
        self._current_ordinals[agent] = []
        if policy.max_history_attempts:
            self._completed[agent].append(copy.deepcopy(episode))
            self._completed_ordinals[agent][attempt_id] = ordinals
            del self._completed[agent][:-policy.max_history_attempts]
            retained = {entry['attempt_id'] for entry in self._completed[agent]}
            self._completed_ordinals[agent] = {key: value for key, value in
                self._completed_ordinals[agent].items() if key in retained}
        return episode

    def restore_completed(self, histories):
        """Restore verified, untrimmed legacy summaries with exact count ordinals.

        Only the recovery verifier supplies these originals. No random RNG state
        is guessed; unsupported random/trimmed historical sources are rejected.
        """
        if set(histories) != set(self._policies) or any(self._completed.values()):
            raise ValueError('Experience restore requires an empty matching store')
        for agent, episodes in histories.items():
            policy = self._policies[agent]
            if policy.sample_mode != 'latest':
                raise ValueError('Historical random RNG state is unavailable')
            for episode in episodes:
                steps = copy.deepcopy(episode['steps'])
                if len(steps) >= policy.max_history_steps_per_attempt:
                    raise ValueError('Historical trimmed experience ordinals are unavailable')
                start = self._next_ordinal[agent]
                self._current[agent] = steps
                self._current_ordinals[agent] = list(range(start + 1, start + len(steps) + 1))
                self._next_ordinal[agent] += len(steps)
                self.finalize(agent, attempt_index=episode['attempt_index'],
                    attempt_id=episode['attempt_id'], result=episode['result'])

    def export_checkpoint(self):
        if any(self._current.values()) or any(self._current_ordinals.values()):
            raise ValueError('Experience checkpoint requires closed game')
        return copy.deepcopy({'schema': 'agentark.experience_checkpoint/0.1',
            'policies': {a: asdict(p) for a,p in self._policies.items()},
            'completed': self._completed, 'completed_ordinals': self._completed_ordinals,
            'next_ordinal': self._next_ordinal,
            'random_state': {a: rng.getstate() for a,rng in self._random.items()}})

    def restore_checkpoint(self, checkpoint):
        if any(self._completed.values()) or any(self._current.values()):
            raise ValueError('Experience restore requires empty store')
        value = copy.deepcopy(checkpoint)
        agents = set(self._policies)
        if (type(value) is not dict or value.get('schema') != 'agentark.experience_checkpoint/0.1' or
                value.get('policies') != {a: asdict(p) for a,p in self._policies.items()} or
                any(type(value.get(k)) is not dict or set(value[k]) != agents for k in
                    ('completed','completed_ordinals','next_ordinal','random_state'))):
            raise ValueError('Invalid experience checkpoint identity')
        def tuples(v):
            return tuple(tuples(x) for x in v) if isinstance(v, (list, tuple)) else v
        randoms = {}
        for agent, policy in self._policies.items():
            episodes = value['completed'][agent]; ordinals = value['completed_ordinals'][agent]
            next_ordinal = value['next_ordinal'][agent]
            if (type(episodes) is not list or len(episodes) > policy.max_history_attempts or
                    type(ordinals) is not dict or type(next_ordinal) is not int or next_ordinal < 0 or
                    len({e.get('attempt_id') for e in episodes}) != len(episodes) or
                    set(ordinals) != {e.get('attempt_id') for e in episodes}):
                raise ValueError('Invalid experience checkpoint bounds')
            previous = 0
            last_step_ordinal = 0
            for episode in episodes:
                steps = episode.get('steps'); ids = ordinals[episode['attempt_id']]
                if (type(episode.get('attempt_index')) is not int or episode['attempt_index'] <= previous or
                        type(steps) is not list or len(steps) > policy.max_history_steps_per_attempt or
                        not isinstance(ids, (list,tuple)) or len(ids) != len(steps) or
                        any(type(i) is not int or not 1 <= i <= next_ordinal for i in ids) or
                        list(ids) != sorted(set(ids)) or (ids and ids[0] <= last_step_ordinal) or any(step.get('input', {}).get('agent') != agent for step in steps)):
                    raise ValueError('Invalid experience checkpoint episode')
                previous = episode['attempt_index']
                if ids: last_step_ordinal = ids[-1]
            rng = random.Random()
            try: rng.setstate(tuples(value['random_state'][agent]))
            except (ValueError, TypeError): raise ValueError('Invalid experience RNG state') from None
            randoms[agent] = rng
        self._completed = value['completed']
        self._completed_ordinals = {a: {k: tuple(v) for k,v in rows.items()} for a,rows in value['completed_ordinals'].items()}
        self._next_ordinal = value['next_ordinal']
        self._random = randoms

    def retained_attempt_ids(self, agent):
        return tuple(entry['attempt_id'] for entry in self._completed[agent])

    def sample(self, agent):
        return self._sample(agent, with_selection=False)

    def sample_with_selection(self, agent):
        """One old selection/trim operation plus an out-of-band certificate.

        In particular random sampling makes exactly one RNG draw; constructing
        the certificate cannot admit another step or alter any sample value.
        """
        return self._sample(agent, with_selection=True)

    def _sample(self, agent, *, with_selection):
        policy = self._policies[agent]
        pool = self._completed[agent]
        size = min(policy.sample_size, len(pool))
        selected = ([] if not size else pool[-size:] if policy.sample_mode == 'latest'
                    else sorted(self._random[agent].sample(pool, size), key=lambda e: e['attempt_index']))
        ordinals = {entry['attempt_id']: list(self._completed_ordinals[agent][entry['attempt_id']])
                    for entry in selected} if with_selection else {}
        selected = copy.deepcopy(selected)
        # Trim oldest entries first, retaining explicit result/attempt identity
        # when it fits. Never replace a missing original with a fabricated summary.
        while selected and len(json.dumps(selected, ensure_ascii=False)) > policy.max_history_chars:
            if selected[0]['steps']:
                selected[0]['steps'].pop(0)
                if with_selection:
                    ordinals[selected[0]['attempt_id']].pop(0)
            else:
                selected.pop(0)
        sample = tuple(selected)
        if not with_selection:
            return sample
        from .context.structured_history import (ExperienceSelection,
            ExperienceAttemptSelection, ExperienceStepSelection)
        from .context.types import canonical, digest
        selected_ids = set()
        attempts = []
        for entry in selected:
            attempt_id = entry['attempt_id']
            steps = tuple(ExperienceStepSelection(f'step-{ordinal:012d}', ordinal,
                digest(canonical(value))) for ordinal, value in
                zip(ordinals[attempt_id], entry['steps'], strict=True))
            selected_ids.update(step.record_id for step in steps)
            result_id = 'result-' + attempt_id
            selected_ids.add(result_id)
            attempts.append(ExperienceAttemptSelection(attempt_id, entry['attempt_index'],
                steps, result_id, digest(canonical(entry['result']))))
        all_ids = [identity for entry in pool for identity in (
            *(f'step-{ordinal:012d}' for ordinal in self._completed_ordinals[agent][entry['attempt_id']]),
            'result-' + entry['attempt_id'])]
        serialized = json.dumps(selected, ensure_ascii=False)
        certificate = ExperienceSelection(agent, tuple(attempts),
            digest(serialized.encode('utf-8')), len(serialized), digest(canonical(asdict(policy))),
            tuple(identity for identity in all_ids if identity not in selected_ids))
        return sample, certificate


class _RecordingHarness:
    """General producer bridge: even non-chat strategies receive durable inputs."""
    def __init__(self, strategy, context, experience, strategy_cache=None):
        self.strategy = strategy
        self.strategy_cache = strategy_cache
        self.context = context
        self.experience = experience
        self._decision_index = 0
        self._terminal_started = False
        self._observation_index = 0
        self._last_input_archive = None
        total = getattr(context, 'max_attempts', None)
        self._attempt_instructions = ('' if total is None else
            attempt_instructions(context.attempt_index, total, game_index=context.game_index,
                games_per_attempt=context.games_per_attempt, game_ordinal=context.game_ordinal,
                attempt_score_aggregation=context.attempt_score_aggregation))
        bind = getattr(strategy, 'bind_rollout_attempt', None)
        if self._attempt_instructions and callable(bind):
            bind(context.attempt_index, total)
        bind_game = getattr(strategy, "bind_rollout_game", None)
        if context.games_per_attempt > 1 and callable(bind_game):
            bind_game(context.public_attempt)
        if (self._attempt_instructions and isinstance(strategy, SimpleHarness) and
                strategy.compressor is not None):
            # Legacy optional compressor callbacks otherwise receive only old
            # non-system messages. Preserve their call signature while giving
            # any model they use the same public attempt contract.
            compressor = strategy.compressor
            instruction = self._attempt_instructions
            async def compress_with_attempt(history):
                return await compressor([{'role': 'system', 'content': instruction}, *history])
            strategy.compressor = compress_with_attempt

    def _public_input(self, item):
        # Every strategy receives the contract, including non-chat factories,
        # terminal/autonomous archival paths and invocation-based adapters.
        return replace(item, prompt=self._attempt_instructions + item.prompt)

    @property
    def _evaluation_used(self):
        return getattr(self.strategy, '_evaluation_used', False)

    @_evaluation_used.setter
    def _evaluation_used(self, value):
        self.strategy._evaluation_used = value

    def _archive(self, kind, value, *, images=None):
        scope = replace(self.context.scope, decision_id=f'decision-{self._decision_index:06d}')
        return archive_value(self.context.workspace, scope, kind, value, images=images)

    async def act(self, item):
        return await self._act(item)

    async def act_with_delivery(self, item, on_handoff):
        return await self._act(item, on_handoff=on_handoff)

    def new_decision_invocation(self, timeout):
        create = getattr(self.strategy, 'new_decision_invocation', None)
        return create(timeout) if callable(create) else None

    async def act_with_invocation(self, item, invocation, *, on_handoff=None):
        return await self._act(item, on_handoff=on_handoff, invocation=invocation)

    async def _act(self, item, *, on_handoff=None, invocation=None):
        if item.agent != self.context.agent:
            raise ValueError('Input does not belong to this attempt lane')
        if self.strategy_cache is not None:
            from .grouped_attempts import repair_requested
            if ('persistent' not in item.code_capabilities.get('lifetimes', ['once','persistent']) or
                    not item.code_capabilities.get('native_gdscript_trusted')):
                raise ValueError('Grouped attempts require persistent native code')
            if self.strategy_cache.attempt_index != self.context.attempt_index:
                raise ValueError('Strategy cache belongs to another logical attempt')
            cached = self.strategy_cache.actions.get(self.context.agent)
            if cached is None and self.context.game_index > 1:
                raise ValueError('Missing grouped source cache; refusing fresh model call')
            if cached is not None and self._decision_index == 0 and self.context.game_index > 1:
                self._decision_index += 1
                original = self._public_input(copy.deepcopy(item))
                archive = self._archive('input', asdict(original), images=original.images)
                action = copy.deepcopy(cached)
                self._archive('strategy-reuse', {'action': action, 'model_invoked': False,
                    'notice_disposition': 'not_presented_to_model'})
                self.experience.record(self.context.agent, original, action=action, archive=archive)
                self._last_input_archive = archive
                return action
            if self._decision_index > 0 and not repair_requested(item):
                raise ValueError('Grouped strategy update requires explicit runtime repair decision')
        item = self._public_input(item)
        self._decision_index += 1
        original = copy.deepcopy(item)
        archive = None if isinstance(self.strategy, SimpleHarness) else self._archive(
            'input', asdict(original), images=original.images)
        self._last_input_archive = archive
        try:
            if invocation is not None:
                action = await self.strategy.act_with_invocation(item, invocation,
                    on_handoff=on_handoff)
            elif isinstance(self.strategy, SimpleHarness) and on_handoff is not None:
                action = await self.strategy.act_with_delivery(item, on_handoff)
            else:
                if on_handoff is not None:
                    on_handoff(archive)
                from .commentary import detach_intent
                action = detach_intent(await self.strategy.act(item))
            if isinstance(self.strategy, SimpleHarness):
                archive = self.strategy._last_input_archive
            else:
                self._archive('action', action)
        except BaseException as exc:
            if isinstance(self.strategy, SimpleHarness):
                archive = self.strategy._last_input_archive
            self.experience.record(self.context.agent, original, archive=archive,
                                   error_type=type(exc).__name__)
            self._last_input_archive = archive
            raise
        if self.strategy_cache is not None:
            self.strategy_cache.save(self.context.agent, action)
        self._last_input_archive = archive
        self.experience.record(self.context.agent, original, action=action, archive=archive)
        return action

    async def on_end(self, item):
        if item.agent != self.context.agent:
            raise ValueError('Terminal input does not belong to this attempt lane')
        item = self._public_input(item)
        self._terminal_started = True
        original = copy.deepcopy(item)
        if isinstance(self.strategy, SimpleHarness):
            await self.strategy.on_end(item)
            archive = self.strategy._last_input_archive
        else:
            archive = self._archive('terminal-input', asdict(original), images=original.images)
            await self.strategy.on_end(item)
        self.experience.record(self.context.agent, original, archive=archive)
        self._last_input_archive = archive

    async def on_failure(self, event):
        """Durably retain only this retired lane's evaluator failure metadata."""
        if not isinstance(event, dict) or event.get('agent') != self.context.agent:
            raise ValueError('Evaluator failure does not belong to this attempt lane')
        own = {key: copy.deepcopy(event[key]) for key in (
            'agent', 'code', 'reason', 'type', 'capture_tick',
            'action_submitted', 'isolated', 'cancellation_complete', 'late_result_discarded')
            if key in event}
        if isinstance(self.strategy, SimpleHarness):
            return await self.strategy.on_failure(own)
        self._archive('evaluator-failure', own)
        callback = getattr(self.strategy, 'on_failure', None)
        if callable(callback):
            result = callback(copy.deepcopy(own))
            if inspect.isawaitable(result):
                await result
        return True

    async def on_observation(self, item):
        if item.agent != self.context.agent:
            raise ValueError('Autonomous input does not belong to this attempt lane')
        if not item.feedback and not item.images:
            return False
        if item.terminated or item.truncated:
            raise ValueError('Terminal observations must use on_end')
        item = self._public_input(item)
        original = copy.deepcopy(item)
        self._observation_index += 1
        if isinstance(self.strategy, SimpleHarness):
            if await self.strategy.on_observation(item) is not True:
                return False
            archive = self.strategy._last_observation_archive
        else:
            scope = replace(self.context.scope, decision_id=(
                f'decision-{self._decision_index:06d}-autonomous-{self._observation_index:06d}'))
            archive = archive_value(self.context.workspace, scope,
                                    'autonomous-feedback' if item.feedback else 'autonomous-observation',
                                    asdict(original), images=original.images)
            observer = getattr(self.strategy, 'on_observation', None)
            if callable(observer):
                await observer(item)
        # Uses the same per-agent bounded entry retention as other inputs, not a
        # second unbounded callback buffer. Original batches are already durable.
        self.experience.record(self.context.agent, original, archive=archive)
        return True


def _write_new_json(path, value):
    # Coordinator-owned path, never supplied by a model; never overwrite a prior
    # attempt or an ambiguous interrupted rollout's audit.
    if os.name == 'nt':
        from .finalization import _windows_durable_record
        return _windows_durable_record(path, value, exclusive=True)
    with path.open('x', encoding='utf-8') as stream:
        json.dump(value, stream, ensure_ascii=False, allow_nan=False, indent=2)
        stream.flush()
        os.fsync(stream.fileno())
    directory = os.open(path.parent, os.O_RDONLY | os.O_DIRECTORY)
    try:
        os.fsync(directory)
    finally:
        os.close(directory)


async def _abort_and_drain(arena, harnesses, primary, *, drain=True, finalizer=None):
    """Reuse evaluator stop ownership; never repeat an ambiguous mutation/callback."""
    finalizer = finalizer or _Finalization()
    def project(observation):
        return project_input(observation, prompt=arena.task_manifest.get('description', ''),
                             schema=arena.task_manifest['action_schema'],
                             own_history=finalizer.history_references(observation['agent']),
                             notice_references=observation.get('_resolved_notice_references'),
                             temporal_history=finalizer.temporal_history_references(observation['agent']))
    failures = await finalizer.drain(arena, harnesses, project, capture=drain)
    for problem in failures:
        primary.add_note('Rollout cleanup failed: ' + type(problem).__name__)
    summary = getattr(primary, 'evaluation_summary', {})
    summary['cleanup_errors'] = copy.deepcopy(finalizer.cleanup_errors)
    primary.evaluation_summary = summary


class _ArtifactPublisherReset:
    """Stop/preserve one publisher, then drain a frozen old-episode prefix.

    The worker outbox is shared across resets. A newer suffix is deliberately
    left for the next episode's publisher; its cursor is never an old ACK target.
    """
    def __init__(self, publisher, *, require_zero_baseline=False):
        self.publisher = publisher
        self.require_zero_baseline = require_zero_baseline

    async def pause(self):
        publisher = self.publisher
        publisher._stop.set()
        if publisher._task is not None:
            await publisher._task
        async with publisher._lock:
            if publisher._failure is not None:
                raise publisher._failure

    async def resume(self):
        publisher = self.publisher
        if publisher._failure is not None:
            raise publisher._failure
        if publisher.enabled:
            publisher._stop.clear()
            publisher._task = asyncio.create_task(publisher._run())

    async def retire(self):
        await self.pause()  # No new-world flush under the old scope.

    async def drain_previous(self, final_seq):
        from .artifacts import ArtifactPublicationError
        publisher = self.publisher
        if (type(final_seq) is not int or not 0 <= final_seq < 2**63 or
                publisher.cursor > final_seq or
                (publisher._task is not None and not publisher._task.done())):
            raise ArtifactPublicationError('invalid_previous_artifact_cutoff')
        if not publisher.enabled:
            if final_seq:
                raise ArtifactPublicationError('previous_artifact_service_unavailable')
            return {'durable': True, 'final_seq': 0}
        original_arena = publisher.arena
        require_zero_baseline = self.require_zero_baseline

        class FrozenPrefix:
            hello = getattr(original_arena, 'hello', {})

            async def artifacts(self, *, after_seq):
                envelope = await original_arena.artifacts(after_seq=after_seq)
                if type(envelope) is not dict:
                    raise ArtifactPublicationError('invalid_previous_artifact_envelope')
                items, cursor, floor = (envelope.get(key) for key in ('artifacts', 'cursor', 'acknowledged_cursor'))
                if (type(items) is not list or len(items) > 256 or type(cursor) is not int or
                        type(floor) is not int or not 0 <= floor <= final_seq <= cursor < 2**63):
                    raise ArtifactPublicationError('invalid_previous_artifact_cursor')
                if require_zero_baseline and not publisher._initialized and floor != 0:
                    raise ArtifactPublicationError('adopted_artifact_baseline_has_no_durable_provenance')
                previous = max(after_seq, floor)
                selected = []
                for item in items:
                    if (type(item) is not dict or type(item.get('seq')) is not int or
                            item['seq'] != previous + 1 or item['seq'] > cursor):
                        raise ArtifactPublicationError('previous_artifact_sequence_gap')
                    if item['seq'] <= final_seq:
                        if item.get('episode') != publisher.episode:
                            raise ArtifactPublicationError('previous_artifact_episode_mismatch')
                        selected.append(item)
                    elif item.get('episode') == publisher.episode:
                        raise ArtifactPublicationError('previous_artifact_after_frozen_cutoff')
                    previous = item['seq']
                if previous != cursor:
                    raise ArtifactPublicationError('previous_artifact_sequence_gap')
                # This is an explicitly frozen SDK prefix view, not a claim that
                # the original response's current global cursor was final_seq.
                return {'artifacts': selected, 'cursor': final_seq, 'acknowledged_cursor': floor}

            async def acknowledge_artifacts(self, up_to):
                if up_to != final_seq:
                    raise ArtifactPublicationError('previous_artifact_ack_not_exact_cutoff')
                result = await original_arena.acknowledge_artifacts(up_to)
                if (type(result) is not dict or set(result) != {'acknowledged'} or
                        type(result['acknowledged']) is not int or result['acknowledged'] != final_seq):
                    raise ArtifactPublicationError('previous_artifact_ack_mismatch')
                return result

        # The background worker is already stopped; flush retains its original
        # lock, exact validation, all-audience publication and ACK reconciliation.
        publisher.arena = FrozenPrefix()
        try:
            await publisher.flush()
        finally:
            publisher.arena = original_arena
        if publisher.cursor != final_seq:
            raise ArtifactPublicationError('previous_artifact_prefix_incomplete')
        return {'durable': True, 'final_seq': final_seq}


async def _evaluate_with_artifacts(arena, harnesses, contexts, config, *, presentation=None, human_sink=None,
                                   finalizer=None, commentary=None):
    """Own ALL post-reset initialization, publication and evaluation cleanup."""
    from .artifacts import TaskArtifactPublisher
    from .own_history import OwnEventArchiver
    finalizer = finalizer or _Finalization(
        images=presentation.model_images if presentation is not None else config.images,
        human_sink=human_sink, human_images=presentation.human_images if presentation is not None else False,
        archive_model_images=presentation.archive_model_images if presentation is not None else False)
    poll_interval = getattr(config, "poll_interval", None)
    validate_poll_interval(poll_interval, mode=getattr(config, "mode", None), manifest=arena.task_manifest)
    publisher = archiver = evaluating = None
    failures = []
    primary, evaluated = None, None
    try:
        finalizer.bind(await arena.status())
        publisher = TaskArtifactPublisher(arena,
            workspaces={a: context.workspace for a, context in contexts.items()},
            scopes={a: context.scope for a, context in contexts.items()},
            episode=finalizer.episode, interval=.02 if poll_interval is None else poll_interval)
        await publisher.start()
        if getattr(arena, 'hello', {}).get('strategy_delivery') == 'agentark.strategy_delivery/0.1':
            coordinator = getattr(arena, '_delivery_coordinator', None)
            archiver = coordinator.archiver if coordinator is not None else None
            if archiver is not None:
                if coordinator.finalizer is not finalizer or archiver.episode != finalizer.episode:
                    raise RuntimeError('Prepared archiver belongs to another evaluation')
            else:
                archiver = OwnEventArchiver(arena,
                    workspaces={a: context.workspace for a, context in contexts.items()},
                    scopes={a: context.scope for a, context in contexts.items()}, episode=finalizer.episode)
            if poll_interval is not None:
                archiver.interval = poll_interval  # Prepared archiver has not started; same validated constructor range.
            finalizer.archiver = archiver
            if coordinator is not None:
                coordinator.store = archiver.store
                coordinator.attach(finalizer, archiver=archiver, publisher=_ArtifactPublisherReset(publisher))
            await archiver.start()
        if 'temporal_capture' in arena.task_manifest:
            coordinator = getattr(arena, '_delivery_coordinator', None)
            if coordinator is None or archiver is None:
                raise ValueError('Temporal capture requires a coordinated durable own-history sink')
            coordinator.attach_temporal(timeout=getattr(config, 'temporal_drain_timeout', 120))
            channel = arena.task_manifest['temporal_capture']['channel']
            for agent, context in contexts.items():
                strategy = getattr(harnesses[agent], 'strategy', harnesses[agent])
                configured = getattr(config, 'history_media', None)
                if isinstance(configured, dict):
                    configured = configured.get(agent)
                policy = getattr(strategy, 'history_media', None) or configured or HistoryMediaPolicy(channel, delivery='files')
                finalizer.media_workspaces[agent] = context.workspace
                finalizer.media_attempts[agent] = context.allowed_attempt_ids
                finalizer.media_policies[agent] = policy
        evaluating = asyncio.create_task(evaluate(arena, harnesses,
            images=presentation.model_images if presentation is not None else config.images,
            human_sink=human_sink, human_images=presentation.human_images if presentation is not None else False,
            archive_model_images=presentation.archive_model_images if presentation is not None else False,
            wall_timeout=config.wall_timeout, model_timeout=config.model_timeout,
            max_decisions_per_agent=config.max_decisions_per_agent,
            peer_failure_policy=config.peer_failure_policy,
            min_model_start_interval=config.min_model_start_interval, poll_interval=poll_interval, _finalizer=finalizer,
            **({'commentary': commentary} if commentary is not None else {})))
        failures = [asyncio.create_task(service.wait_failed()) for service in (publisher, archiver)
                    if service is not None and service.enabled]
        if failures:
            done, _ = await asyncio.wait((evaluating, *failures), return_when=asyncio.FIRST_COMPLETED)
            for failed in failures:
                if failed in done:
                    await failed
        evaluated = await evaluating
    except BaseException as exc:
        primary = exc
    finally:
        if evaluating is not None and not evaluating.done():
            evaluating.cancel()
        for failed in failures:
            failed.cancel()

    async def settle():
        nonlocal primary, evaluated
        try:
            tasks = ([evaluating] if evaluating is not None else []) + failures
            settled = await asyncio.gather(*tasks, return_exceptions=True)
            if evaluated is None and settled and isinstance(settled[0], dict) and 'status' in settled[0]:
                # A publisher failure may win the wait just as evaluation
                # returns its authenticated terminal witness.
                evaluated = settled[0]
            if primary is not None and settled and isinstance(settled[0], BaseException):
                summary = getattr(settled[0], 'evaluation_summary', None)
                if summary is not None:
                    primary.evaluation_summary = copy.deepcopy(summary)
            if primary is not None:
                await _abort_and_drain(arena, harnesses, primary, finalizer=finalizer)
        except BaseException as problem:
            if primary is None:
                primary = problem
            else:
                primary.add_note('Rollout cleanup failed: ' + type(problem).__name__)
        finally:
            # Natural terminal/known abort has frozen production. Drain exact own
            # high-waters before callers may acquire the full journal lease.
            if archiver is not None and not finalizer.retired:
                try:
                    await archiver.finish()
                except BaseException as problem:
                    if primary is None:
                        primary = problem
                    else:
                        primary.add_note('Own-event archiver cleanup failed: ' + type(problem).__name__)
            if publisher is not None and not finalizer.retired:
                try:
                    await asyncio.wait_for(publisher.finish(), 10)
                except BaseException as problem:
                    if primary is None:
                        primary = problem
                    else:
                        primary.add_note('Artifact publisher cleanup failed: ' + type(problem).__name__)
    settling = asyncio.create_task(settle())
    while not settling.done():
        try:
            await asyncio.shield(settling)
        except asyncio.CancelledError as exc:
            if primary is None:
                primary = exc
        except BaseException:
            break
    try:
        await settling
    except BaseException as problem:
        if primary is None:
            primary = problem
        else:
            primary.add_note('Rollout finalization failed: ' + type(problem).__name__)
    if primary is not None:
        if evaluated is not None:
            # Evaluation already authenticated this terminal status. A later
            # publisher/archiver failure must not erase it if recovery reads fail.
            known = copy.deepcopy(evaluated)
            known.update(copy.deepcopy(getattr(primary, 'evaluation_summary', {})))
            known['status'] = copy.deepcopy(evaluated['status'])
            primary.evaluation_summary = known
        raise primary
    evaluated['artifact_publications'] = copy.deepcopy(publisher.published)
    if archiver is not None:
        evaluated['own_event_archive'] = {'durable': True, 'cursors': dict(archiver.collector.cursors),
                                          'metrics': copy.deepcopy(archiver.metrics)}
    return evaluated


async def run_rollout(arena, harness_factory, *, workspace_root, config=None,
                      seed=0, mode='sync', task_config=None, run_id=None, workspace_limits=None, recovery=None,
                      stop_after_games=None, human_capture=None, commentary=None):
    """Run configured attempts on an already loaded Arena using fresh strategies.

    ``harness_factory(AttemptContext)`` may return a harness or awaitable harness.
    SimpleHarness is automatically bound to the context's workspace/history. Other
    strategies consume own history through the factory. Factory inputs carry no
    fresh action authority. Per-attempt limits reset; provider budgets are separate
    and must be explicitly supplied by the caller/provider factory.

    Optional ``human_capture`` is a trusted evaluator-only sink implementing async
    begin(arena, attempt_id=..., episode=..., roles=...) / end(reason=...). It is
    never passed to role harnesses. begin follows confirmed reset; end precedes
    record sealing. Sampling can consume real wall time, including async action
    budgets; it must not pause/advance the task or change clock configuration.

    Own archives are required. Full records/results live under evaluator/run_id
    and are NEVER published to a role workspace. Runtime or archive failures stop
    the rollout and propagate with ``rollout_summary``; they are not retried.
    """
    from .workspace import FileWorkspace, WorkspaceScope
    from .presentation import resolve_presentation, HumanCaptureArchive
    if getattr(getattr(arena, '_delivery_coordinator', None), 'owner', None) is not None:
        raise ValueError('This Arena belongs to an explicit DurableEvaluation context')
    config = config or RolloutConfig()
    if not isinstance(config, RolloutConfig) or not callable(harness_factory):
        raise ValueError('A RolloutConfig and harness factory are required')
    if type(seed) is not int or not -(2**63) <= seed < 2**63 or mode not in ('sync', 'async'):
        raise ValueError('Invalid seed or mode')
    grouped = config.games_per_attempt > 1
    if os.name == 'nt' and (grouped or recovery is not None):
        raise ValueError('Grouped rollout and rollout recovery require POSIX')
    total_games = config.max_attempts * config.games_per_attempt
    if stop_after_games is not None and (not grouped or type(stop_after_games) is not int or not 1 <= stop_after_games <= total_games):
        raise ValueError('stop_after_games requires grouped absolute physical game ordinal')
    from .grouped_attempts import StrategyCache, game_identity, write_grouped_state, write_game_index, write_game_checkpoint
    strategy_cache = StrategyCache() if grouped else None
    if grouped and arena.task_manifest.get('code_profile') != 'native_gdscript_trusted':
        raise ValueError('Grouped attempts require native persistent tasks')
    attempt_seeds = resolve_rollout_seeds(seed, seed_mode=config.seed_mode, max_attempts=total_games)
    # Mode is chosen by the run, not RolloutConfig. Reject an incompatible policy
    # before factories, workspace writes or reset can consume live authority.
    validate_evaluation_limits(wall_timeout=config.wall_timeout, model_timeout=config.model_timeout,
        max_decisions_per_agent=config.max_decisions_per_agent, peer_failure_policy=config.peer_failure_policy,
        min_model_start_interval=config.min_model_start_interval, mode=mode)
    validate_poll_interval(config.poll_interval, mode=mode, manifest=arena.task_manifest)
    if task_config is not None and not isinstance(task_config, dict):
        raise ValueError('task_config must be a dictionary')
    measure({} if task_config is None else task_config)
    task_config = json.loads(json.dumps(task_config or {}, allow_nan=False))
    run_id = run_id or (recovery.source_run_id if recovery is not None else 'rollout-' + uuid.uuid4().hex)
    if not isinstance(run_id, str) or not re.fullmatch(r'[A-Za-z0-9][A-Za-z0-9_-]{0,95}', run_id):
        raise ValueError('Invalid run_id')
    from .roster import resolve_agents, normalize_roster_config
    agents = tuple(resolve_agents(arena.task_manifest, task_config))
    task_config = normalize_roster_config(arena.task_manifest, task_config)
    presentation = resolve_presentation(arena.task_manifest, task_config, images=config.images)
    if presentation.graphics_required and not getattr(arena, 'hello', {}).get('graphics', False):
        raise ValueError('Configured presentation requires a graphical runtime')
    policies = ({a: config.history for a in agents} if isinstance(config.history, HistoryPolicy)
                else dict(config.history))
    if grouped:
        policies = {a: replace(p, max_history_attempts=min(1000, p.max_history_attempts*config.games_per_attempt),
            sample_size=min(1000, p.sample_size*config.games_per_attempt)) for a,p in policies.items()}
    experience = ExperienceStore(agents, policies, sampling_seed=config.sampling_seed)
    media_policies = validate_rollout_media(arena.task_manifest, task_config, config,
                                              workspace_limits=workspace_limits)
    if (any(_indexed_files(policy) for policy in media_policies.values()) and
            getattr(arena, 'hello', {}).get('strategy_delivery') != 'agentark.strategy_delivery/0.1'):
        raise ValueError('Indexed files requires runtime coordinated durable own history')
    media_retained = {a: [] for a in agents}
    root = Path(workspace_root)
    recovery_plan = None
    recovery_claim = None
    start_attempt = 1
    physical_attempt_ids = {}
    retained_recovery_history = ()
    if recovery is not None:
        from .recovery import RolloutRecovery, InterruptedRolloutRestart
        from .closed_branch_restart import ClosedBranchRestart
        from .grouped_recovery import GroupedRolloutRecovery
        if grouped != isinstance(recovery, GroupedRolloutRecovery):
            raise ValueError('Grouped recovery requires GroupedRolloutRecovery exclusively')
        if type(recovery) not in (RolloutRecovery, InterruptedRolloutRestart, ClosedBranchRestart, GroupedRolloutRecovery):
            raise ValueError('Explicit supported rollout recovery required')
        recovery_plan = recovery.validate(arena, root=root, run_id=run_id, config=config,
            seed=seed, mode=mode, task_config=task_config, agents=agents, workspace_limits=workspace_limits)
        if grouped and stop_after_games is not None and stop_after_games < recovery_plan['restart_game']:
            raise ValueError('stop_after_games precedes the next resumable game')
        # Read-only status only after all supplied identities have passed. Even a
        # stopped pre-existing world is not a fresh recovery execution.
        status = await arena.status()
        if status.get('episode') or status.get('running'):
            raise ValueError('Recovery requires a fresh runtime without an episode')
        recovery_claim = recovery.consume(recovery_plan, root)
        start_attempt = recovery_plan['restart_game' if grouped else 'restart_attempt']
        physical_attempt_ids = {str(i): f'restart-{i:06d}-{recovery.execution_id}'
                                for i in range(start_attempt, total_games + 1)}
        if grouped:
            physical_attempt_ids = {**recovery_plan['boundary']['physical_attempt_ids'], **physical_attempt_ids}
            experience.restore_checkpoint(recovery_plan['experience_checkpoint'])
            strategy_cache.begin(recovery_plan['strategy_attempt'])
            for agent, action in recovery_plan['strategy_actions'].items():
                strategy_cache.save(agent, action)
            for agent in agents:
                if media_policies[agent] is not None:
                    media_retained[agent] = [row['attempt_id'] for row in recovery_plan['completed_results']][-media_policies[agent].max_sections:]
        else:
            experience.restore_completed(recovery_plan['history'])
        retained_recovery_history = tuple(recovery_plan.get('retained_history_attempt_ids', ()))
    workspaces = {a: FileWorkspace(root / 'agents', run_id=run_id, agent_id=a, limits=workspace_limits) for a in agents}
    human_workspaces = ({a: FileWorkspace(root / 'human', run_id=run_id, agent_id=a, limits=workspace_limits)
                         for a in agents} if presentation.human else None)
    audit_dir = root / 'evaluator' / run_id
    if os.name == 'nt':
        from .workspace import _fs, _is_private, _open_directory
        with _open_directory(audit_dir.parent, create=True) as directory:
            if not _is_private(_fs.fstat(directory)):
                raise ValueError('Evaluator directory must be private and owned by this user')
            _fs.create_subdir(directory, audit_dir.name)
    else:
        audit_dir.mkdir(parents=True, exist_ok=False, mode=0o700)
    _write_new_json(audit_dir / 'run-config.json', {
        'schema': 'agentark.rollout_config/0.1', 'run_id': run_id,
        'result_policy': RESULT_POLICY, 'final_attempt_index': config.max_attempts,
        'task_id': arena.task_manifest.get('id'), 'task_hash': getattr(arena, 'task_hash', None),
        'seed': seed, 'mode': mode, 'task_config': task_config, 'rollout': asdict(config)})
    result = {'schema': 'agentark.rollout/0.1', 'run_id': run_id,
              'max_attempts': config.max_attempts, 'attempts': [], 'stop_reason': None,
              'result_policy': RESULT_POLICY,
              'base_seed': seed, 'seed_mode': config.seed_mode,
              'presentation': asdict(presentation)}
    if grouped:
        result.update(schema='agentark.rollout/0.2', games_per_attempt=config.games_per_attempt,
            total_games=total_games, attempt_score_aggregation=config.attempt_score_aggregation)
    if recovery_plan is not None:
        recovery.import_prefix_records(recovery_plan,audit_dir)
        result['attempts'] = copy.deepcopy(recovery_plan['source_result']['attempts'][:start_attempt - 1])
        result['recovery'] = {**recovery_claim, 'restart_attempt': start_attempt,
            'attempt_ids': physical_attempt_ids, 'new_world': True,
            'source_final_result': recovery_plan['source_result'].get('final_result'),
            'source_stop_reason': recovery_plan['source_result'].get('stop_reason'),
            'qualification_scope': 'new_execution_suffix_only; source_qualification_unchanged'}
        _write_new_json(audit_dir / 'recovery-source.json', recovery_plan)
        _write_new_json(audit_dir / 'recovery-claim.json', recovery_claim)
    strategies = []  # Strong references also prevent identity reuse after GC.
    active_attempt = None
    record_capture = None
    finalizer = None
    coordinator = getattr(arena, '_delivery_coordinator', None)
    separated = getattr(arena, 'hello', {}).get('strategy_delivery') == 'agentark.strategy_delivery/0.1'

    async def retain_failed_attempt(exc):
        """Read-only, bounded audit recovery; never retry an action or reset."""
        failed = {**active_attempt, 'error_type': type(exc).__name__, 'status': None,
                  'record_saved': False, 'outcome_known': False, 'audit_errors': []}
        rejected_reset = not active_attempt.get('reset_confirmed') and isinstance(exc, ActionRejected)
        failed['record_association'] = ('confirmed_attempt' if active_attempt.get('reset_confirmed') else
                                        'rejected_reset' if rejected_reset else 'uncertain_reset')
        failed.update(copy.deepcopy(getattr(exc, 'evaluation_summary', {})))
        # Reuse an authenticated terminal witness obtained BEFORE a failed
        # record/closure operation. Recovery remains read-only and may fail too.
        cached_status = failed.get('status') or active_attempt.get('status')
        cached_owned = (active_attempt.get('reset_confirmed') and isinstance(cached_status, dict) and
            (not separated or (finalizer is not None and cached_status.get('episode') == finalizer.episode)))
        if cached_owned and (cached_status.get('terminated') or cached_status.get('truncated')):
            failed['status'] = copy.deepcopy(cached_status)
            failed['outcome_known'] = True
            if separated:
                failed['status_belongs_to_attempt'] = True
        try:
            recovered_status = await asyncio.wait_for(arena.status(), 5)
            same_episode = (not separated or (finalizer is not None and
                recovered_status.get('episode') == finalizer.episode))
            if not failed['outcome_known']:
                failed['status'] = recovered_status
                failed['outcome_known'] = bool(active_attempt.get('reset_confirmed') and same_episode and (
                    recovered_status.get('terminated') or recovered_status.get('truncated')))
                if separated:
                    failed['status_belongs_to_attempt'] = same_episode
            elif not same_episode or recovered_status != failed['status']:
                failed['audit_errors'].append({'stage': 'status', 'type': 'TerminalStatusChanged'})
        except Exception as problem:
            failed['audit_errors'].append({'stage': 'status', 'type': type(problem).__name__})
        try:
            if separated and not active_attempt.get('reset_confirmed'):
                raise RuntimeError('Unconfirmed reset has no record owned by this attempt')
            captured = record_capture is not None and record_capture.record is not None
            if captured:
                record = await record_capture.readback()
                failed['record_evidence'] = {
                    'stage': 'before_journal_release' if record_capture.before_release else 'after_journal_read',
                    'sha256': record['sha256'],
                    'journal_release_confirmed': record_capture.release_confirmed,
                    'record_saved_does_not_confirm_delivery_closure': True}
            else:
                record = seal(await asyncio.wait_for(arena.journal(), 5))
            if separated and (finalizer is None or record['journal'].get('episode') != finalizer.episode):
                from .errors import RuntimeFailure
                raise RuntimeFailure('Failure audit cannot adopt a different episode',
                    code='record_episode_changed', outcome_uncertain=False)
            if not captured:
                try:
                    verify(record)
                except ValueError:
                    _write_new_json(audit_dir / f"{active_attempt['attempt_id']}-incomplete-record.json", record)
                    failed['partial_record_saved'] = True
                    raise
                _durable_record(audit_dir / f"{active_attempt['attempt_id']}-record.json", record)
            failed['record_saved'] = True
            if coordinator is not None and coordinator.finalizer is finalizer and not finalizer.retired:
                coordinator.confirm_record(record, audit_dir / f"{active_attempt['attempt_id']}-record.json")
                try:
                    async with coordinator.authority(finalizer.episode):
                        closure = await coordinator.close_terminal(record)
                    failed['own_event_archive'] = {'durable': True, 'closure': closure}
                except Exception as problem:
                    failed['audit_errors'].append({'stage': 'own_event_closure', 'type': type(problem).__name__,
                        **({'code': problem.code} if getattr(problem, 'code', None) else {})})
        except Exception as problem:
            failed['audit_errors'].append({'stage': 'record', 'type': type(problem).__name__})
        result['attempts'].append(failed)
        _write_new_json(audit_dir / f"{active_attempt['attempt_id']}-result.json", failed)

    try:
        for attempt_index in range(start_attempt, total_games + 1):
            if asyncio.current_task().cancelling():
                raise asyncio.CancelledError
            logical_index, game_index, grouped_id = game_identity(attempt_index, config.games_per_attempt)
            attempt_id = physical_attempt_ids.get(str(attempt_index), grouped_id if grouped else f'attempt-{attempt_index:06d}')
            if grouped:
                strategy_cache.begin(logical_index)
                physical_attempt_ids[str(attempt_index)] = attempt_id
                write_grouped_state(audit_dir, state='in_progress', completed_games=attempt_index-1,
                    next_game=attempt_index, physical_attempt_ids={str(i): physical_attempt_ids[str(i)] for i in range(1,attempt_index+1)})
            attempt_seed = attempt_seeds[attempt_index - 1]
            contexts = {}
            harnesses = {}
            # Build and validate before resetting a live world. Reusing either a
            # strategy or the old evaluation marker cannot bypass evaluate().
            for agent in agents:
                selected_history, history_selection = experience.sample_with_selection(agent)
                context = AttemptContext(run_id, agent, logical_index, attempt_id,
                    selected_history, workspaces[agent],
                    WorkspaceScope(run_id, attempt_id, agent, source='harness'),
                    tuple(sorted(set((*experience.retained_attempt_ids(agent), *media_retained[agent],
                                      *retained_recovery_history, attempt_id)))),
                    (f'attempt-{logical_index:06d}' if grouped else attempt_id) if policies[agent].notes_scope == 'attempt' else None,
                    history_selection, max_attempts=config.max_attempts, result_policy=RESULT_POLICY,
                    game_index=game_index, games_per_attempt=config.games_per_attempt, game_ordinal=attempt_index,
                    attempt_score_aggregation=config.attempt_score_aggregation)
                strategy = harness_factory(context)
                if inspect.isawaitable(strategy):
                    strategy = await strategy
                if (not callable(getattr(strategy, 'act', None)) or not callable(getattr(strategy, 'on_end', None)) or
                        any(strategy is previous for previous in strategies) or
                        getattr(strategy, '_evaluation_used', False)):
                    raise ValueError('Factory must create a fresh distinct strategy per agent and attempt')
                if isinstance(strategy, SimpleHarness):
                    strategy.bind_workspace(context.workspace, context.scope,
                        allowed_attempt_ids=context.allowed_attempt_ids, experience=context.history,
                        notes_namespace=context.notes_namespace, history_media=media_policies[agent])
                    bind_selection = getattr(strategy, 'bind_history_selection', None)
                    if callable(bind_selection):
                        bind_selection(context.history_selection)
                elif media_policies[agent] is not None and media_policies[agent].delivery == 'ordered_images':
                    raise ValueError('Required history media needs a typed-media SimpleHarness adapter')
                if _indexed_files(media_policies[agent]):
                    _validate_indexed_files_harness(strategy, context, media_policies[agent])
                strategies.append(strategy)
                contexts[agent] = context
                harnesses[agent] = _RecordingHarness(strategy, context, experience, strategy_cache)
            record_capture = None
            active_attempt = {'attempt_index': attempt_index, 'attempt_id': attempt_id,
                              'seed': attempt_seed, 'base_seed': seed, 'seed_mode': config.seed_mode,
                              'reset_confirmed': False}
            if grouped:
                active_attempt.update(logical_attempt_index=logical_index, game_index=game_index, game_ordinal=attempt_index)
            human_sink = (HumanCaptureArchive(human_workspaces,
                {a: context.scope for a, context in contexts.items()}, manifest=arena.task_manifest) if human_workspaces is not None else None)
            finalizer = _Finalization(images=presentation.model_images, human_sink=human_sink,
                human_images=presentation.human_images, archive_model_images=presentation.archive_model_images)
            finalizer.separated_delivery = separated
            if separated:
                from .own_history import OwnHistoryStore
                next_store = OwnHistoryStore(workspaces=workspaces,
                    scopes={a: context.scope for a, context in contexts.items()})
                if coordinator is None:
                    prior_status = await arena.status()
                    previous_store = next_store
                    if prior_status.get('episode'):
                        # Adopted low-level history is a distinct, non-model-
                        # visible attempt, never relabelled as the new attempt.
                        prior_id = 'adopted-' + hashlib.sha256(prior_status['episode'].encode()).hexdigest()[:32]
                        prior_workspaces = {a: workspaces.get(a) or FileWorkspace(root / 'agents',
                            run_id=run_id, agent_id=a, limits=workspace_limits) for a in prior_status['agents']}
                        previous_store = OwnHistoryStore(workspaces=prior_workspaces,
                            scopes={a: WorkspaceScope(run_id, prior_id, a, source='own_history') for a in prior_workspaces})
                    coordinator = _DeliveryCoordinator(arena, store=previous_store, audit_dir=audit_dir)
                    arena._delivery_coordinator = coordinator
                if not isinstance(coordinator, _DeliveryCoordinator):
                    raise RuntimeError('Arena already has a different delivery coordinator')
                coordinator.prepare_attempt(store=next_store, finalizer=finalizer, audit_dir=audit_dir)
            reset_status = await arena.reset(seed=attempt_seed, mode=mode, config=copy.deepcopy(task_config))
            active_attempt['reset_confirmed'] = True
            if isinstance(reset_status, dict) and reset_status.get('episode'):
                finalizer.bind(reset_status)
            # The coordinated reset already verified/persisted old history while
            # holding its lease. Do not keep a second old decoded journal alive
            # throughout the next attempt merely via this otherwise-unused reply.
            del reset_status
            if recovery_plan is not None and not grouped and attempt_index == start_attempt:
                witness = await recovery.verify_reset(arena, recovery_plan, episode=finalizer.episode)
                _write_new_json(audit_dir / 'recovery-reset-equivalence.json', witness)
                result['recovery']['reset_equivalence'] = witness
            if human_capture is not None:
                await human_capture.begin(arena, attempt_id=attempt_id,
                    episode=finalizer.episode, roles=agents)
            try:
                evaluated = await _evaluate_with_artifacts(arena, harnesses, contexts, config,
                    presentation=presentation, human_sink=human_sink, finalizer=finalizer,
                    **({'commentary': commentary} if commentary is not None else {}))
            except BaseException as evaluation_error:
                if human_capture is not None:
                    try:
                        await human_capture.end(reason='evaluation_error')
                    except BaseException as capture_error:
                        evaluation_error.add_note('Human capture closure failed: ' + type(capture_error).__name__)
                raise
            else:
                if human_capture is not None:
                    await human_capture.end(reason='evaluation_returned')
            # Record/closure can fail after evaluation already produced useful
            # results. Retain every authenticated evaluation field, while the
            # coordinator's attempt identity/reset confirmation stays authoritative.
            active_attempt = {**copy.deepcopy(evaluated), **active_attempt}
            async with (coordinator.authority(finalizer.episode) if coordinator is not None else nullcontext()):
                record_path = audit_dir / f'{attempt_id}-record.json'
                record_capture = _RolloutRecordCapture(record_path,
                    episode=finalizer.episode if separated else None,
                    task_hash=getattr(arena, 'task_hash', None))
                record = await _capture_rollout_journal(arena, record_capture)
                if coordinator is not None:
                    coordinator.confirm_record(record, record_path)
                    closure = await coordinator.close_terminal(record)
                    evaluated['own_event_archive']['closure'] = closure
                    if coordinator.temporal is not None:
                        evaluated['temporal_delivery'] = coordinator.temporal.summary()
            # Retain only immutable disk identity, not a complete old record into
            # the next reset's snapshot hydration peak.
            del record
            record_capture = None
            attempt = {'attempt_index': attempt_index, 'attempt_id': attempt_id,
                       'seed': attempt_seed, 'base_seed': seed, 'seed_mode': config.seed_mode,
                       'reset_confirmed': True, 'record_saved': True, 'outcome_known': True, **evaluated}
            if grouped:
                attempt.update(logical_attempt_index=logical_index, game_index=game_index, game_ordinal=attempt_index)
            result['attempts'].append(copy.deepcopy(attempt))
            active_attempt = None
            _write_new_json(audit_dir / f'{attempt_id}-result.json', attempt)
            status = evaluated['status']
            for agent, context in contexts.items():
                own_result = {'score': status.get('scores', {}).get(agent),
                    'outcome': status.get('outcome', {}).get(agent),
                    'terminated': status['terminated'], 'truncated': status['truncated'],
                    'reason': status['reason'], 'decisions': evaluated['decisions'][agent],
                    'errors': [{key: copy.deepcopy(e[key]) for key in
                               ('code', 'reason', 'type', 'phase', 'line', 'column', 'stage', 'diagnostic')
                               if key in e} for e in evaluated['errors'] if e.get('agent') == agent]}
                if grouped:
                    own_result.update(logical_attempt_index=logical_index, game_index=game_index, game_ordinal=attempt_index)
                summary = experience.finalize(agent, attempt_index=attempt_index,
                                               attempt_id=attempt_id, result=own_result)
                archive_value(context.workspace, replace(context.scope, source='experience'),
                              'attempt-experience', summary)
                if media_policies[agent] is not None:
                    media_retained[agent].append(attempt_id)
                    del media_retained[agent][:-media_policies[agent].max_sections]
            if grouped:
                directory = write_game_index(audit_dir, attempt, strategy_cache)
                write_game_checkpoint(directory, strategy_cache, experience, attempt_index)
                write_grouped_state(audit_dir, state='closed_boundary', completed_games=attempt_index,
                    next_game=attempt_index+1, physical_attempt_ids={str(i): physical_attempt_ids[str(i)] for i in range(1,attempt_index+1)})
            if (recovery_plan is not None and not grouped and attempt_index == start_attempt and
                    type(recovery) in (InterruptedRolloutRestart, ClosedBranchRestart)):
                prefix_receipt = await recovery.verify_artifact_prefix(recovery_plan,
                    record_path=record_path, attempt=attempt)
                if prefix_receipt is not None:
                    _write_new_json(audit_dir / 'recovery-artifact-prefix.json', prefix_receipt)
                    result['recovery']['artifact_prefix_verification'] = prefix_receipt
            if any(e.get('code') in ('provider_failure', 'model_timeout') or
                   e.get('reason') == 'uncertain_prior_request' for e in evaluated['errors']):
                result['stop_reason'] = 'provider_failure'
                break  # Do not turn uncertain inference into a fresh-attempt retry.
            # Qualification callers can require natural completion without
            # resetting a successor or constructing its model/harness first.
            # Preserve the sealed nonnatural attempt and unreached final slot.
            if config.stop_on_non_natural and not (
                    status.get('running') is False and status.get('terminated') is True and
                    status.get('truncated') is False and status.get('reason') == 'task_terminal'):
                result['stop_reason'] = 'non_natural_completion'
                break
            if stop_after_games is not None and attempt_index >= stop_after_games:
                result['stop_reason'] = 'closed_boundary'
                break
            # Explicit categorical all-agent success only. Scores never imply it;
            # default behavior always runs all configured attempts.
            if config.stop_on_success and all(status.get('outcome', {}).get(a) == 'success' for a in agents):
                result['stop_reason'] = 'success_policy'
                break
        if result['stop_reason'] is None:
            result['stop_reason'] = 'max_attempts'
        result['final_result'] = derive_final_result(result, agents)
        _write_new_json(audit_dir / 'rollout-result.json', result)
    except BaseException as exc:
        if active_attempt is not None:
            async def recover_failure():
                try:
                    confirmed = active_attempt.get('reset_confirmed', False)
                    internally_confirmed = (coordinator is not None and coordinator.finalizer is finalizer
                        and finalizer is not None and finalizer.episode is not None)
                    if confirmed or (not isinstance(exc, ActionRejected) and (not separated or internally_confirmed)):
                        await _abort_and_drain(arena, harnesses, exc,
                            drain=confirmed, finalizer=finalizer)
                    # A known nonmutating reset rejection leaves the OLD healthy
                    # world and its pending inference intact. An ambiguous reset
                    # is disposed by the client, never followed by a blind abort.
                except BaseException as problem:
                    exc.add_note('Rollout outer cleanup failed: ' + type(problem).__name__)
                try:
                    await retain_failed_attempt(exc)
                finally:
                    if (isinstance(exc, ActionRejected) and not active_attempt.get('reset_confirmed') and
                            coordinator is not None and coordinator.owner is None and
                            coordinator._pending is not None and coordinator._pending[1] is finalizer):
                        # Only this failed rollout relinquishes its unconsumed
                        # sink, even if its failure-audit write also failed.
                        # Public contexts keep their prepared retry state.
                        coordinator._pending = None
            retaining = asyncio.create_task(recover_failure())
            while not retaining.done():
                try:
                    await asyncio.shield(retaining)
                except asyncio.CancelledError:
                    continue  # Finish bounded read-only recovery, preserve primary.
                except Exception:
                    break
            try:
                await retaining
            except BaseException as problem:
                result['audit_error_type'] = type(problem).__name__
        result['stop_reason'] = 'error'
        result['error_type'] = type(exc).__name__
        if hasattr(exc, 'evaluation_summary'):
            result['incomplete_attempt'] = copy.deepcopy(exc.evaluation_summary)
        result['final_result'] = derive_final_result(result, agents)
        exc.rollout_summary = copy.deepcopy(result)
        try:
            _write_new_json(audit_dir / 'rollout-result.json', result)
        except Exception:
            exc.add_note('Rollout failure audit could not be saved; existing files were not overwritten.')
        raise
    return result
