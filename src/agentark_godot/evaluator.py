"""Independent agent lanes: slow inference never pauses an async runtime."""
from __future__ import annotations

import asyncio
import copy
from dataclasses import asdict
import hashlib
import json
import math
from contextlib import ExitStack, asynccontextmanager
import os
from .errors import ActionRejected, ActionParseError, RuntimeFailure
from .harness import project_input
from .finalization import _Finalization
from .providers import BudgetExhausted, ProviderError
from .policy import PolicyError


def validate_evaluation_limits(*, wall_timeout, model_timeout, max_decisions_per_agent,
                               peer_failure_policy='stop_all', min_model_start_interval=0,
                               mode=None):
    for value, upper, name in ((wall_timeout, 86400, 'wall_timeout'), (model_timeout, 3600, 'model_timeout')):
        if type(value) not in (int, float) or not 0 < value <= upper or not math.isfinite(value):
            raise ValueError('Invalid ' + name)
    if type(max_decisions_per_agent) is not int or not 1 <= max_decisions_per_agent <= 100000:
        raise ValueError('Invalid max_decisions_per_agent')
    if (type(min_model_start_interval) not in (int, float) or
            not 0 <= min_model_start_interval <= 86400 or not math.isfinite(min_model_start_interval)):
        raise ValueError('Invalid min_model_start_interval')
    if peer_failure_policy not in ('stop_all', 'isolate_failed_lane'):
        raise ValueError('Invalid peer_failure_policy')
    if mode is not None and mode not in ('sync', 'async'):
        raise ValueError('Invalid evaluation mode')
    if mode is not None and mode != 'async' and peer_failure_policy == 'isolate_failed_lane':
        raise ValueError('isolate_failed_lane requires async mode')


def validate_poll_interval(interval, *, mode=None, manifest=None):
    """Opt-in scheduling only; defaults preserve historical polling rates.

    Restricted to input-waiting synchronous explicit-state tasks. No tick cache,
    authority reuse, skipped feedback or changes to original decision deadlines.
    """
    if interval is None:
        return
    if type(interval) not in (int, float) or not math.isfinite(interval) or not .005 <= interval <= 1:
        raise ValueError('poll_interval must be None or finite in [.005,1]')
    if mode is not None and mode != 'sync':
        raise ValueError('poll_interval requires synchronous input-waiting evaluation')
    if manifest is not None and (manifest.get('simulation') != 'explicit_state'
            or 'lifecycle' in manifest or 'temporal_capture' in manifest
            or 'code' in manifest.get('action_modes', ['legacy', 'func', 'code'])):
        raise ValueError('poll_interval excludes autonomous/native/temporal profiles')


def _strategy(harness):
    # The rollout wrapper owns archives; the strategy owns the actual model.
    # Do not expose either object to a model or discover arbitrary recursive state.
    return getattr(harness, 'strategy', harness)


class _ModelDeadline(TimeoutError):
    def __init__(self, *, local_model, cancellation_complete, late_result_discarded):
        self.local_model = local_model
        self.cancellation_complete = cancellation_complete
        self.late_result_discarded = late_result_discarded


class _ModelRetirementFailure(RuntimeFailure):
    """Internal origin marker, not a public-code exemption for runtime faults."""


class _PassiveArchiveSamples:
    """Coalesce repeated evaluator sampling, never feedback delivery/ACK.

    One digest per lane, scoped to this evaluation only. Keep the complete
    projected input/media plus evaluator-only boundary and notice provenance:
    inline notice identities need not survive the model-facing projection.
    Explicit harness callbacks retain their distinct-occurrence semantics.
    """
    def __init__(self):
        self._last = {}

    def clear(self, agent):
        self._last.pop(agent, None)

    async def archive(self, item, observation, observer):
        identity = hashlib.sha256(json.dumps({
            'input': asdict(item), 'episode': observation['episode'],
            'tick': observation['tick'], 'feedback': observation.get('feedback', []),
        }, ensure_ascii=False, allow_nan=False, separators=(',', ':')).encode('utf-8')).digest()
        if self._last.get(item.agent) == identity:
            return False
        # A failed/refused publication cannot become evidence for suppression.
        self.clear(item.agent)
        if await observer(item) is True:
            self._last[item.agent] = identity
            return True
        return False


async def _model_decision(harness, item, timeout, *, on_retirement=None,
                          on_handoff=None, before_start=None, on_start=None):
    """Fence deadlines, retaining ownership of bounded retirement on cancellation.

    Only the caller can submit a returned action. A late result never regains
    that path. The done callback retrieves exceptions even after the bounded
    retirement window; an unfinished provider is audited as incomplete, never
    as safely isolated or cleanly retired.
    """
    dispatched = asyncio.Event()
    loop = asyncio.get_running_loop()
    deadline = finished_at = None
    async def invoke():
        nonlocal deadline, finished_at
        try:
            if before_start is not None:
                await before_start()
            # One absolute decision clock, anchored before any harness work.
            # A delayed waiter or a tool continuation cannot renew this lease.
            deadline = loop.time() + timeout
        finally:
            dispatched.set()
        try:
            # Only the opt-in ContextHarness creates this authority-free clock/
            # correlation value. The existing model signatures and AgentInput stay
            # untouched; no engine observation token enters the invocation.
            create_invocation = getattr(harness, 'new_decision_invocation', None)
            invocation = create_invocation(timeout) if callable(create_invocation) else None
            if on_start is not None:
                on_start()
            if invocation is not None:
                return await harness.act_with_invocation(item, invocation,
                    on_handoff=on_handoff)
            delivered = getattr(harness, 'act_with_delivery', None)
            if on_handoff is not None and callable(delivered):
                return await delivered(item, on_handoff)
            if on_handoff is not None:
                on_handoff(None)  # No durable input archive, so never auto-ACK.
            return await harness.act(item)
        finally:
            finished_at = loop.time()
    job = asyncio.create_task(invoke())
    # Register before ANY await: outer cancellation can interrupt every later
    # phase, including the retirement grace period itself.
    job.add_done_callback(lambda task: None if task.cancelled() else task.exception())
    retired = False

    async def cancel():
        nonlocal retired
        retired = True
        job.cancel()  # Exactly once; do not interrupt a provider settling a receipt.

        async def settle():
            await asyncio.wait((job,), timeout=5)
            if not job.done():
                return False, False, None
            failure = None if job.cancelled() else job.exception()
            late = (failure is None and (not job.cancelled() or
                    getattr(_strategy(harness), '_late_model_response_discarded', False)))
            return True, late, failure

        cleanup = asyncio.create_task(settle())
        interrupted = None
        while not cleanup.done():
            try:
                await asyncio.shield(cleanup)
            except asyncio.CancelledError as exc:
                # Preserve the caller's original cancellation after collecting a
                # bounded outcome. Repeated cancellation never resets the5s clock
                # and never sends a second cancellation into the model adapter.
                if interrupted is None:
                    interrupted = exc
        complete, late, failure = cleanup.result()
        if interrupted is not None or not complete or failure is not None:
            if on_retirement is not None:
                on_retirement({
                    'stage': 'model_cleanup',
                    'code': ('model_cancellation_incomplete' if not complete else
                             'model_retirement_interrupted' if interrupted is not None else
                             'model_cleanup_failed'),
                    'cancellation_interrupted': interrupted is not None,
                    'cancellation_complete': complete,
                    'retirement_result': ('pending' if not complete else
                                          'failed' if failure is not None else 'retired'),
                    'late_exception_type': type(failure).__name__ if failure is not None else None,
                    'late_result_discarded': late, 'action_submitted': False})
        if interrupted is not None:
            raise interrupted  # Do not replace outer TimeoutError/CancelledError.
        if failure is not None:
            raise _ModelRetirementFailure('Model cancellation cleanup failed',
                                          code='model_cleanup_failed', outcome_uncertain=False) from failure
        return complete, late

    try:
        # A nonmutating reset fence is not inference time. Its wait remains
        # bounded by the outer evaluation deadline/cancellation, not a newly
        # consumed model decision or an invented model-timeout repair.
        await dispatched.wait()
        remaining = max(0, deadline - loop.time()) if deadline is not None else 0
        done, _ = await asyncio.wait((job,), timeout=remaining)
        if done:
            # Preserve a completed failure's type/provenance, even if late.
            result = job.result()
            if deadline is None or finished_at < deadline:
                return result
            # A successful late result has no submission path. Do not claim
            # that synchronous overrun was an isolatable local provider wait.
            complete, late = await cancel()
            raise _ModelDeadline(local_model=False, cancellation_complete=complete,
                                 late_result_discarded=late)
        strategy = _strategy(harness)
        local = (getattr(strategy, '_model_await_active', False) is True and
                 not getattr(strategy, '_model_archive_failed', False))
        complete, late = await cancel()
        raise _ModelDeadline(local_model=local, cancellation_complete=complete,
                             late_result_discarded=late)
    finally:
        if not retired and not job.done():
            await cancel()


async def evaluate(arena, harnesses: dict, *, images=False, wall_timeout=120,
                   model_timeout=60, max_decisions_per_agent=1000,
                   human_sink=None, human_images=False, archive_model_images=False,
                   peer_failure_policy='stop_all', min_model_start_interval=0,
                   delivery=None, poll_interval=None, commentary=None, _finalizer=None) -> dict:
    """Independent async lanes, with conservative opt-in local failure isolation.

    model_timeout bounds one complete harness decision, including summaries and
    tool continuations. Provider requests keep their independent adapter bounds.
    wall_timeout remains the separate outer evaluation cap; it is never enlarged
    automatically to accommodate a requested decision timeout.

    Default stop_all is unchanged. Isolation never fabricates/retries/rebinds an
    action, changes a roster, or transfers a role. A quarantined lane only drains
    durably archived own feedback and terminal input; all-lanes-failed still waits
    for natural terminal or the outer deadline. TaskArtifactPublisher remains the
    rollout's independent non-authority task-history drain.

    With the new delivery profile, no-context calls are explicitly non-durable
    and never automatically acknowledge own notifications. Use run_rollout for
    turnkey durable attempts, or an explicitly bound DurableEvaluation context.
    """
    if delivery is not None:
        if _finalizer is not None or not isinstance(delivery, DurableEvaluation):
            raise ValueError('A public delivery context cannot be combined with a private finalizer')
        return await delivery._evaluate(arena, harnesses, images=images, wall_timeout=wall_timeout,
            model_timeout=model_timeout, max_decisions_per_agent=max_decisions_per_agent,
            human_sink=human_sink, human_images=human_images, archive_model_images=archive_model_images,
            peer_failure_policy=peer_failure_policy, min_model_start_interval=min_model_start_interval,
            poll_interval=poll_interval, **({'commentary': commentary} if commentary is not None else {}))
    from dataclasses import replace
    from .commentary import CommentaryFeed, DecisionIntent, _decision, detach_intent, instructions
    if commentary is not None:
        if not isinstance(commentary, CommentaryFeed):
            raise ValueError('Expected a CommentaryFeed')
        if commentary.visibility == 'off' or len(harnesses) < 2:
            commentary = None
    bound = getattr(arena, '_delivery_coordinator', None)
    if getattr(bound, 'owner', None) is not None and (
            _finalizer is not bound.finalizer or bound.owner.state != 'evaluating'):
        raise ValueError('Use the bound public delivery context for this Arena')
    limits = dict(wall_timeout=wall_timeout, model_timeout=model_timeout,
                  max_decisions_per_agent=max_decisions_per_agent,
                  peer_failure_policy=peer_failure_policy,
                  min_model_start_interval=min_model_start_interval)
    validate_evaluation_limits(**limits)
    if type(images) is not bool:
        raise ValueError('images must be boolean')
    if type(human_images) is not bool or (human_sink is not None and not callable(human_sink)) or (human_images and human_sink is None):
        raise ValueError('Human capture requires an explicit durable sink')
    if type(archive_model_images) is not bool or (archive_model_images and not images):
        raise ValueError('Model archive images require image observations')
    validate_poll_interval(poll_interval, manifest=arena.task_manifest)
    status = await arena.status()
    validate_poll_interval(poll_interval, mode=status.get("mode"))
    if poll_interval is not None and (status.get('mode') != 'sync' or status.get('simulation') != 'explicit_state'
            or status.get('active_code_agents') or getattr(arena, 'hello', {}).get('strategy_delivery') != 'agentark.strategy_delivery/0.1'):
        raise ValueError('poll_interval requires confirmed routed explicit-state input waiting')
    # None is useful when constructing limits before an episode exists, but is
    # never positive evidence that this live runtime supports async isolation.
    if peer_failure_policy == 'isolate_failed_lane' and status.get('mode') != 'async':
        raise ValueError('isolate_failed_lane requires a confirmed async episode')
    validate_evaluation_limits(**limits, mode=status.get('mode', 'sync'))
    if not isinstance(harnesses, dict) or set(harnesses) != set(status['agents']):
        raise ValueError('Provide exactly one harness per declared agent')
    if len({id(h) for h in harnesses.values()}) != len(harnesses):
        raise ValueError('Harness instances must not be shared')
    if any(getattr(h, '_evaluation_used', False) for h in harnesses.values()):
        raise ValueError('Create a fresh harness for each evaluation run')
    for harness in harnesses.values():
        harness._evaluation_used = True
    manifest = arena.task_manifest
    if 'temporal_capture' in manifest and getattr(arena, '_delivery_coordinator', None) is None:
        raise ValueError('Temporal capture requires run_rollout or DurableEvaluation')
    errors = []
    finalizer = _finalizer or _Finalization(images=images, human_sink=human_sink,
        human_images=human_images, archive_model_images=archive_model_images)
    finalizer.bind(status)
    separated = getattr(arena, 'hello', {}).get('strategy_delivery') == 'agentark.strategy_delivery/0.1'
    finalizer.separated_delivery = separated
    coordinator = getattr(arena, '_delivery_coordinator', None)
    if coordinator is not None:
        coordinator.attach(finalizer)
    cleanup_errors = finalizer.cleanup_errors
    counts = {agent: 0 for agent in harnesses}
    submissions = {agent: 0 for agent in harnesses}
    observations = {agent: 0 for agent in harnesses}
    passive_samples = _PassiveArchiveSamples()
    isolated = set()
    stop = asyncio.Event()
    loop = asyncio.get_running_loop()
    cached_status = status
    status_changed = asyncio.Condition()
    status_requests = 1
    status_generation = 1

    async def refresh_status():
        nonlocal cached_status, status_requests, status_generation
        while True:
            # One worker-wide read at the existing archive service cadence,
            # never one polling stream per model lane/role.
            await asyncio.sleep(.02 if poll_interval is None else poll_interval)
            status_requests += 1
            current = await arena.status()
            async with status_changed:
                cached_status = current
                status_generation = status_requests
                status_changed.notify_all()

    async def next_status(previous, *, after_request=0):
        async with status_changed:
            await status_changed.wait_for(lambda: cached_status is not previous and status_generation > after_request)
            return cached_status

    def shared_budget_blocked():
        budgets = [getattr(getattr(_strategy(h), 'model', None), 'budget', None)
                   for h in harnesses.values()]
        return any(b is not None and sum(other is b for other in budgets) > 1 and
                   getattr(b, 'stop_on_uncertain', False) and getattr(b, 'uncertain', False)
                   for b in budgets)

    observe = finalizer.observe

    @asynccontextmanager
    async def authority():
        if coordinator is None:
            yield
        else:
            async with coordinator.authority(finalizer.episode):
                yield

    async def before_model_start():
        async with authority():
            pass

    commentary_game = commentary.begin_game() if commentary is not None else None

    def project(obs, *, active=False):
        prompt = manifest.get('description', '')
        if commentary is not None and active:
            prompt += '\n' + instructions(commentary.visibility)
        item = project_input(obs, prompt=prompt, schema=manifest['action_schema'],
                             own_history=finalizer.history_references(obs['agent']),
                             notice_references=obs.get('_resolved_notice_references'),
                             temporal_history=finalizer.temporal_history_references(obs['agent']))
        if commentary is not None and active:
            peers = commentary.peer_events(commentary_game, obs['agent'])
            if peers:
                item = replace(item, observation={**item.observation, 'arkarena_commentary': peers})
        return item

    async def terminal(agent, harness, view, obs):
        await finalizer.terminal(agent, harness, view, obs, project)

    async def archive_idle(harness, view, obs):
        observer = getattr(harness, 'on_observation', None)
        if (obs.get('feedback') or obs.get('images')) and callable(observer):
            if separated:
                # Human capture has already run independently. Sampling an
                # unchanged inactive lane is not a new feedback occurrence and
                # neither a new nor reused archive permits a notice ACK here.
                await passive_samples.archive(project(obs), obs, observer)
            elif await observer(project(obs)) is True:
                await view.acknowledge(obs)  # Preserve legacy delivery semantics.
        else:
            passive_samples.clear(obs['agent'])

    async def failed(agent, harness, obs, error, *, safe=False, deadline=None):
        can_isolate = (peer_failure_policy == 'isolate_failed_lane' and safe and
                       not shared_budget_blocked())
        if peer_failure_policy == 'isolate_failed_lane':
            error = {**error, 'isolated': can_isolate, 'episode': obs.get('episode'),
                     'decision': obs.get('decision'), 'capture_tick': obs.get('tick'),
                     'action_submitted': False}
            if deadline is not None:
                error.update(cancellation_complete=deadline.cancellation_complete,
                             late_result_discarded=deadline.late_result_discarded)
        errors.append(error)
        if not can_isolate:
            stop.set()
            return False
        isolated.add(agent)
        event = {**error, 'episode': obs.get('episode'), 'decision': obs.get('decision'),
                 'capture_tick': obs.get('tick'), 'action_submitted': False,
                 'cancellation_complete': True, 'late_result_discarded': False}
        if deadline is not None:
            event.update(cancellation_complete=deadline.cancellation_complete,
                         late_result_discarded=deadline.late_result_discarded)
        # Authority correlation remains evaluator-only, never model file tools.
        observer = getattr(harness, 'on_failure', None)
        if callable(observer):
            await observer({key: value for key, value in event.items()
                            if key not in ('episode', 'decision')})  # Archive failure is global, never quarantined.
        return True

    async def lane(agent, harness):
        view = arena.agent(agent)
        last_start = None
        while not stop.is_set():
            # Pacing happens BEFORE a new actionable observation is captured.
            # Read-only status permits prompt terminal draining during cooldown;
            # no separate observer supersedes this lane's in-flight authority.
            if agent not in isolated and last_start is not None and min_model_start_interval:
                while not stop.is_set() and loop.time() < last_start + min_model_start_interval:
                    current = cached_status if separated else await arena.status()
                    if current.get('terminated') or current.get('truncated'):
                        break
                    await asyncio.sleep(min(.05, max(0, last_start + min_model_start_interval - loop.time())))
            if stop.is_set():
                return
            current = cached_status if separated else None
            terminal_now = bool(current and (current.get('terminated') or current.get('truncated')))
            eligible = True
            if separated:
                if current.get('episode') != finalizer.episode:
                    raise RuntimeFailure('Evaluation episode was reset', code='evaluation_episode_reset', outcome_uncertain=False)
                eligibility = current.get('decision_eligibility')
                if type(eligibility) is not dict or type(eligibility.get(agent)) is not bool:
                    raise RuntimeFailure('Missing cached decision eligibility',
                        code='decision_eligibility_invalid', outcome_uncertain=False)
                eligible = eligibility[agent] and agent not in isolated
                if not terminal_now and not eligible and not (human_sink is not None or archive_model_images):
                    # Archive progress has its own worker. Routine success must
                    # not mint/supersede authority or invoke a task/capture hook.
                    await asyncio.sleep((.05 if agent in isolated else .01) if poll_interval is None else poll_interval)
                    continue
            capture_images = images
            if agent in isolated and images:
                current = cached_status if separated else await arena.status()
                capture_images = bool(current.get('terminated') or current.get('truncated'))
            try:
                async with authority():
                    obs = await observe(view, model_images=capture_images,
                        final=terminal_now, purpose='decision_or_terminal' if eligible else 'passive')
                    observations[agent] += 1
                    after_capture = status_requests
            except ActionRejected as exc:
                if exc.code == 'stale_capture':
                    continue
                raise
            if obs['terminated'] or obs['truncated']:
                passive_samples.clear(agent)
                if ((separated and obs['resolved_purpose'] != 'terminal_delivery') or
                        (agent in isolated and images and not capture_images)):
                    # Atomic terminal captures already contain the requested
                    # final media and exact receipt. Only passive/isolated
                    # captures need a terminal-class capture before handoff.
                    async with authority():
                        obs = await observe(view, model_images=images, final=True)
                        observations[agent] += 1
                async with authority():
                    await terminal(agent, harness, view, obs)
                return
            if agent in isolated or not obs['actionable']:
                # Quarantined lanes may capture ONLY after inference is retired.
                # Their tokens are never supplied to another model/action path.
                if not separated or human_sink is not None or archive_model_images:
                    await archive_idle(harness, view, obs)
                if separated and eligible:
                    # A transient gate may already have reopened. Only a poll
                    # started after this passive response is a fresh hint; do
                    # not spin/capture against pre-response eligibility.
                    await next_status(cached_status, after_request=after_capture)
                await asyncio.sleep((.05 if agent in isolated else .01) if poll_interval is None else poll_interval)
                continue
            # Never coalesce across eligible handoffs, even if later passive
            # input bytes happen to match an earlier sample.
            passive_samples.clear(agent)
            if stop.is_set():
                return
            if counts[agent] >= max_decisions_per_agent:
                errors.append({'agent': agent, 'code': 'decision_budget_exhausted'})
                stop.set()
                return
            def started():
                nonlocal last_start
                counts[agent] += 1
                last_start = loop.time()
            finalizer.track_input(agent, obs)
            presentation_failed = False
            intent = DecisionIntent() if commentary is not None else None
            try:
                context = _decision.set(intent) if intent is not None else None
                try:
                    action = await _model_decision(harness, project(obs, active=True), model_timeout,
                        on_retirement=lambda event: cleanup_errors.append({'agent': agent, **event}),
                        on_handoff=lambda archive: finalizer.mark_handoff(agent, archive),
                        before_start=before_model_start, on_start=started)
                    action = detach_intent(action)
                finally:
                    if context is not None:
                        _decision.reset(context)
                    if separated and not finalizer.retired:
                        try:
                            async with authority():
                                await finalizer.acknowledge_presented(agent, view)
                        except BaseException:
                            presentation_failed = True
                            raise
            except BudgetExhausted as exc:
                if presentation_failed:
                    raise
                errors.append({'agent': agent, 'code': 'budget_exhausted', 'reason': exc.code})
                stop.set()
                return
            except ActionParseError as exc:
                if presentation_failed:
                    raise
                diagnostic = exc.as_dict()
                diagnostic['phase'] = 'client_parse'
                errors.append({'agent': agent, 'code': 'action_parse_failure',
                               'diagnostic': diagnostic, 'decision': obs['decision']})
                try:
                    async with authority():
                        if not separated:
                            await view.acknowledge(obs)
                        await view.report_error(obs, diagnostic)
                except ActionRejected as rejected:
                    errors.append({'agent': agent, 'code': rejected.code, 'stage': 'local_error_authority'})
                continue
            except PolicyError as exc:
                if presentation_failed:
                    raise
                diagnostic = exc.as_dict()
                diagnostic['phase'] = 'policy_compile' if exc.phase in ('parse', 'compile') else 'policy_runtime'
                errors.append({'agent': agent, 'code': 'policy_failure', 'reason': exc.code,
                               'phase': exc.phase, 'line': exc.line, 'column': exc.column,
                               'decision': obs['decision']})
                try:
                    async with authority():
                        if not separated:
                            await view.acknowledge(obs)
                        await view.report_error(obs, diagnostic)
                except ActionRejected as rejected:
                    errors.append({'agent': agent, 'code': rejected.code, 'stage': 'local_error_authority'})
                continue
            except _ModelRetirementFailure as exc:
                if presentation_failed:
                    raise
                # A locally failed, bounded model retirement historically
                # returns a globally aborted result. It is never isolatable.
                # Do not exempt arbitrary RuntimeFailure by its public code.
                await failed(agent, harness, obs, {'agent': agent, 'code': 'provider_failure',
                    'type': 'RuntimeFailure', 'reason': exc.code}, safe=False)
                return
            except TimeoutError as exc:
                if presentation_failed:
                    raise
                deadline = exc if isinstance(exc, _ModelDeadline) else None
                safe = deadline is not None and deadline.local_model and deadline.cancellation_complete
                if await failed(agent, harness, obs, {'agent': agent, 'code': 'model_timeout'},
                                safe=safe, deadline=deadline):
                    continue
                return
            except Exception as exc:
                if presentation_failed or isinstance(exc, RuntimeFailure):
                    raise
                error = {'agent': agent, 'code': 'provider_failure', 'type': type(exc).__name__}
                if isinstance(exc, ProviderError):
                    error['reason'] = exc.code
                if await failed(agent, harness, obs, error,
                                safe=(isinstance(exc, ProviderError) and exc.isolation_safe and
                                      exc.code not in ('http_401', 'http_403', 'http_407',
                                          'provider_closed', 'model_cleanup_failed') and
                                      not any(part in exc.code.lower() for part in
                                          ('archive', 'credential', 'auth', 'budget', 'transport',
                                           'runtime', 'process', 'uncertain', 'storage', 'workspace')))):
                    continue
                return
            if stop.is_set():
                return
            try:
                async with authority():
                    if not separated:
                        await view.acknowledge(obs)
                    if intent is not None:
                        commentary.publish(commentary_game, agent, obs['tick'], intent.text)
                    submissions[agent] += 1
                    await view.act(obs, action)  # ORIGINAL authority, no rebind/retry.
                    after_submission = status_requests
                if separated:
                    # Do not reuse pre-admission eligibility for a second
                    # capture. Wait for a poll STARTED after the action reply,
                    # rather than optimistically assuming installation/repair.
                    await next_status(cached_status, after_request=after_submission)
            except ActionRejected as exc:
                errors.append({'agent': agent, 'code': exc.code})
            # Runtime/transport/action uncertainty propagates globally unchanged.

    status_task = asyncio.create_task(refresh_status()) if separated else None
    lanes = [asyncio.create_task(lane(a, h)) for a, h in harnesses.items()]
    if coordinator is not None:
        coordinator.attach(finalizer, lanes=lanes + ([status_task] if status_task is not None else []))
    joined = asyncio.gather(*lanes)
    stopped = asyncio.create_task(stop.wait())
    primary = None
    try:
        async with asyncio.timeout(wall_timeout):
            watched = (joined, stopped, status_task) if status_task is not None else (joined, stopped)
            done, _ = await asyncio.wait(watched, return_when=asyncio.FIRST_COMPLETED)
            if status_task is not None and status_task in done:
                await status_task
            if joined in done:
                await joined
    except BaseException as exc:
        primary = exc
    finally:
        stopped.cancel()
        if status_task is not None:
            status_task.cancel()
        for job in lanes:
            if not job.done():
                job.cancel()

    async def finish():
        nonlocal primary
        settled = await asyncio.gather(stopped, *lanes,
            *([status_task] if status_task is not None else []), return_exceptions=True)
        # A simultaneous archive/runtime failure must not vanish when stop wins.
        for failure in settled[1:]:
            if isinstance(failure, BaseException) and not isinstance(failure, asyncio.CancelledError) and primary is None:
                primary = failure
        if not joined.done():
            joined.cancel()
        await asyncio.gather(joined, return_exceptions=True)
        if (primary is not None or stop.is_set()) and not finalizer.retired:
            failures = await finalizer.drain(arena, harnesses, project)
            if primary is None and failures:
                primary = failures[0]
    finishing = asyncio.create_task(finish())
    while not finishing.done():
        try:
            await asyncio.shield(finishing)
        except asyncio.CancelledError as exc:
            if primary is None:
                primary = exc
        except BaseException:
            break
    try:
        await finishing
    except BaseException as exc:
        cleanup_errors.append({'stage': 'finalize', 'type': type(exc).__name__})
        if primary is None:
            primary = exc
    summary = {'decisions': counts, 'errors': errors, 'cleanup_errors': cleanup_errors}
    if coordinator is not None and coordinator.temporal is not None:
        summary['temporal_delivery'] = coordinator.temporal.summary()
    if separated:
        wire_counts = getattr(arena, 'action_submission_counts', None)
        counted_status = cached_status if cached_status.get('episode') == finalizer.episode else {}
        summary['delivery'] = {'profile': 'routed_archive_v1',
            'durable': finalizer.archiver is not None, 'outer_action_attempts': submissions,
            'client_wire_actions': (copy.deepcopy(wire_counts) if isinstance(wire_counts, dict) and
                wire_counts.get('episode') == finalizer.episode else {'availability': 'unavailable_for_episode'}),
            'harness_decisions': counts.copy(), 'observations': observations,
            'status_requests': status_requests,
            'notice_reference_deliveries': finalizer.reference_deliveries,
            'engine_execution_counts': copy.deepcopy(counted_status.get('execution_counts', {})),
            'native_callback_counts': copy.deepcopy(counted_status.get('native_callback_counts', {})),
            'model': {a: dict(getattr(_strategy(h), 'delivery_metrics', {})) for a, h in harnesses.items()}}
    if peer_failure_policy == 'isolate_failed_lane':
        summary['isolated_agents'] = sorted(isolated)
    if primary is not None:
        primary.evaluation_summary = summary
        raise primary
    if finalizer.retired:
        raise RuntimeFailure('Evaluation episode was reset', code='evaluation_episode_reset', outcome_uncertain=False)
    final_status = await arena.status()
    if separated:
        if final_status.get('episode') != finalizer.episode:
            failure = RuntimeFailure('Evaluation final status changed episodes',
                code='evaluation_episode_reset', outcome_uncertain=False)
            failure.evaluation_summary = summary
            raise failure
        summary['delivery']['engine_execution_counts'] = copy.deepcopy(final_status.get('execution_counts', {}))
        summary['delivery']['native_callback_counts'] = copy.deepcopy(final_status.get('native_callback_counts', {}))
    if final_status.get('running'):
        # Defensive invariant: returned lane completion never means world finish.
        raise RuntimeError('Evaluation lanes ended while runtime is still running')
    return {'status': final_status, **summary}


async def run_parallel(jobs, *, concurrency=4):
    """jobs are async factories that own/close their Arena via async with."""
    if type(concurrency) is not int or not 1 <= concurrency <= 64:
        raise ValueError('concurrency must be 1..64')
    semaphore = asyncio.Semaphore(concurrency)

    async def run(job):
        async with semaphore:
            return await job()

    tasks = [asyncio.create_task(run(job)) for job in jobs]
    try:
        return await asyncio.gather(*tasks)
    except BaseException:
        for task in tasks:
            task.cancel()
        await asyncio.gather(*tasks, return_exceptions=True)
        raise


class DurableEvaluation:
    """Explicit durable ownership for standalone evaluate; no inferred paths.

    Bind before the first reset, and prepare fresh scopes before each later reset::

        from agentark_godot.evaluator import DurableEvaluation, evaluate
        async with DurableEvaluation(arena, workspaces=workspaces, scopes=first_scopes,
                                     evaluator_record_directory=private_records) as delivery:
            await arena.reset(config=task_config)
            first = await evaluate(arena, first_harnesses, delivery=delivery)
            delivery.prepare_attempt(scopes=second_scopes)
            await arena.reset(config=task_config)
            second = await evaluate(arena, second_harnesses, delivery=delivery)

    This reuses run_rollout's archiver/publisher and the same reset/finalization
    coordinator. It adds no model loop, inferred workspace, or implicit reset.
    evaluate without this context remains explicitly non-durable. Caller-owned
    SimpleHarness history/tool scopes may include permitted prior attempts.
    """
    def __init__(self, arena, *, workspaces, scopes, evaluator_record_directory):
        from pathlib import Path
        from .own_history import OwnHistoryStore
        if not isinstance(evaluator_record_directory, (str, Path)) or not str(evaluator_record_directory):
            raise ValueError('An explicit private evaluator record directory is required')
        self.arena = arena
        self.workspaces = dict(workspaces)
        self.scopes = dict(scopes)
        self.record_directory = Path(evaluator_record_directory)
        self._store = OwnHistoryStore(workspaces=self.workspaces, scopes=self.scopes,
                                      _defer_integrity=os.name == 'nt')
        self._workspace_lease = None
        self._coordinator = None
        self._state = 'new'
        self._attempt_index = 0
        self._evaluation_task = None
        self._last_closure = None
        self._record_evidence = None
        self._closure_active = False
        self._failure = None

    @property
    def state(self):
        return self._state

    async def __aenter__(self):
        from .finalization import _DeliveryCoordinator, _private_record_directory
        if self._state != 'new' or getattr(self.arena, '_delivery_coordinator', None) is not None:
            raise ValueError('Durable delivery needs a fresh, unbound Arena')
        if getattr(self.arena, 'hello', {}).get('strategy_delivery') != 'agentark.strategy_delivery/0.1':
            raise ValueError('Separated delivery capability is required')
        status = await self.arena.status()  # Confirm live state, not a stale cache.
        if type(status) is not dict or status.get('episode') != '' or status.get('running') is not False:
            raise ValueError('Bind durable delivery before the initial reset')
        if not isinstance(getattr(self.arena, 'task_manifest', None), dict):
            raise ValueError('Load a task before binding durable delivery')
        # The live-status await above allows another context to bind. Recheck
        # before creating a destination or attaching, with no intervening await.
        if self._state != 'new' or getattr(self.arena, '_delivery_coordinator', None) is not None:
            raise ValueError('Durable delivery needs a fresh, unbound Arena')
        with ExitStack() as opening:
            if os.name == 'nt':
                from .interrupted_evaluation import _WindowsEvaluationLease
                lease = opening.enter_context(_WindowsEvaluationLease(self.workspaces))
                self._store.verify_integrity()
            else:
                lease = None
            self.record_directory = _private_record_directory(self.record_directory)
            if lease is not None:
                lease.claim(self.scopes, self.arena, self.record_directory)
            self._coordinator = _DeliveryCoordinator(self.arena, store=self._store, audit_dir=self.record_directory)
            self._coordinator.owner = self
            self._prepare(self._store)
            self.arena._delivery_coordinator = self._coordinator
            self._workspace_lease = lease
            opening.pop_all()
        return self

    def _prepare(self, store):
        finalizer = _Finalization()
        finalizer.separated_delivery = True
        self._coordinator.prepare_attempt(store=store, finalizer=finalizer, audit_dir=self.record_directory)
        self._store = store
        self._attempt_index += 1
        self._last_closure = None
        self._record_evidence = None
        self._state = 'prepared'

    def _require_bound(self):
        if self._state in ('new', 'disposed', 'failed') or self.arena._delivery_coordinator is not self._coordinator:
            raise ValueError('Durable delivery context is not an active owner')

    def _require_prepared(self):
        self._require_bound()
        if self._state != 'prepared':
            raise ValueError('Prepare a new durable attempt before reset')

    def _reset_ready(self, result):
        self._require_prepared()
        if tuple(result.get('agents', ())) != self._store.agents:
            raise ValueError('Confirmed reset roster does not match durable scopes')
        if self._workspace_lease is not None:
            self._workspace_lease.confirm(self.scopes, result['episode'])
        self._state = 'reset-confirmed'

    def _reset_failed(self, exc):
        self._failure = exc
        self._state = 'failed'

    def prepare_attempt(self, *, scopes, workspaces=None):
        from .own_history import OwnHistoryStore
        self._require_bound()
        if self._state != 'closed':
            raise ValueError('Close the preceding attempt before preparing another')
        candidate_workspaces = self.workspaces if workspaces is None else dict(workspaces)
        candidate_scopes = dict(scopes)
        store = OwnHistoryStore(workspaces=candidate_workspaces, scopes=candidate_scopes)
        if any((candidate_scopes[a].run_id, candidate_scopes[a].attempt_id) ==
               (self.scopes[a].run_id, self.scopes[a].attempt_id)
               for a in candidate_scopes if a in self.scopes):
            raise ValueError('Use fresh per-role attempt scopes')
        if self._workspace_lease is not None:
            if any(workspace.root != self._workspace_lease.root
                   or workspace.run_id != self.workspaces[agent].run_id
                   for agent, workspace in candidate_workspaces.items()):
                raise ValueError('Windows evaluation cannot change its leased workspace or run')
            self._workspace_lease.claim(candidate_scopes, self.arena, self.record_directory,
                                        workspaces=candidate_workspaces)
        self._prepare(store)
        self.workspaces, self.scopes = dict(candidate_workspaces), candidate_scopes

    async def _evaluate(self, arena, harnesses, **options):
        from types import SimpleNamespace
        from .harness import SimpleHarness
        from .rollout import (_evaluate_with_artifacts, _RecordingHarness, AttemptContext,
                              ExperienceStore, HistoryPolicy)
        self._require_bound()
        if arena is not self.arena or self._state != 'reset-confirmed':
            raise ValueError('Evaluate exactly once against this context’s confirmed reset')
        self._state = 'validating'  # Reserve before the first await; no shared evaluation.
        self._evaluation_task = asyncio.current_task()
        try:
            status = await arena.status()
        except BaseException as exc:
            self._failure, self._state = exc, 'failed'
            self._evaluation_task = None
            raise
        finalizer = self._coordinator.finalizer
        try:
            self._require_bound()
            finalizer.bind(status)
            if tuple(status.get('agents', ())) != self._store.agents:
                raise RuntimeFailure('Live durable roster changed', code='evaluation_roster_changed', outcome_uncertain=False)
            validate_poll_interval(options['poll_interval'], mode=status.get('mode'), manifest=arena.task_manifest)
            validate_evaluation_limits(wall_timeout=options['wall_timeout'], model_timeout=options['model_timeout'],
                max_decisions_per_agent=options['max_decisions_per_agent'], peer_failure_policy=options['peer_failure_policy'],
                min_model_start_interval=options['min_model_start_interval'], mode=status.get('mode'))
            if (type(options['images']) is not bool or type(options['human_images']) is not bool or
                    type(options['archive_model_images']) is not bool or
                    (options['archive_model_images'] and not options['images']) or
                    (options['human_sink'] is not None and not callable(options['human_sink'])) or
                    (options['human_images'] and options['human_sink'] is None)):
                raise ValueError('Invalid explicit delivery presentation configuration')
            if (type(harnesses) is not dict or set(harnesses) != set(self._store.agents) or
                    len({id(h) for h in harnesses.values()}) != len(harnesses) or
                    any(getattr(h, '_evaluation_used', False) or not callable(getattr(h, 'act', None)) or
                        not callable(getattr(h, 'on_end', None)) for h in harnesses.values())):
                raise ValueError('Provide fresh, distinct harnesses for the exact durable roster')
            for agent, harness in harnesses.items():
                if isinstance(harness, SimpleHarness) and (harness._agent is not None or harness.messages):
                    raise ValueError('Provide a fresh SimpleHarness before durable evaluation')
                if isinstance(harness, SimpleHarness) and harness.workspace is not None and (
                        harness.workspace is not self.workspaces[agent] or harness.workspace_scope != self.scopes[agent]):
                    raise ValueError('Harness workspace differs from explicitly prepared durable scopes')
        except ValueError:
            self._state = 'reset-confirmed'  # Known local pre-effect validation only.
            self._evaluation_task = None
            raise
        except BaseException as exc:
            self._failure, self._state = exc, 'failed'
            self._evaluation_task = None
            raise
        contexts, wrapped = {}, {}
        experience = ExperienceStore(self._store.agents, HistoryPolicy(max_history_attempts=0))
        for agent, harness in harnesses.items():
            scope = self.scopes[agent]
            if isinstance(harness, SimpleHarness) and harness.workspace is None:
                harness.bind_workspace(self.workspaces[agent], scope)
            contexts[agent] = AttemptContext(scope.run_id, agent, self._attempt_index, scope.attempt_id,
                (), self.workspaces[agent], scope,
                tuple(getattr(harness, 'allowed_attempt_ids', (scope.attempt_id,))), None)
            wrapped[agent] = _RecordingHarness(harness, contexts[agent], experience)
        for key in ('images', 'human_sink', 'human_images', 'archive_model_images'):
            setattr(finalizer, key, options[key])
        self._state = 'evaluating'
        self._evaluation_task = asyncio.current_task()
        try:
            commentary = options.pop('commentary', None)
            result = await _evaluate_with_artifacts(arena, wrapped, contexts, SimpleNamespace(**options),
                **({'commentary': commentary} if commentary is not None else {}),
                presentation=SimpleNamespace(model_images=options['images'], human_images=options['human_images'],
                                             archive_model_images=options['archive_model_images']),
                human_sink=options['human_sink'], finalizer=finalizer)
            self._state = 'closing'
            result['own_event_archive']['closure'] = await self.close_attempt()
            if self._coordinator.temporal is not None:
                result['temporal_delivery'] = self._coordinator.temporal.summary()
            return result
        except BaseException as exc:
            self._failure = exc
            self._state = 'closing'
            # The shared evaluation helper already owns abort/model retirement
            # and archive drain. Preserve its primary error while retaining any
            # available exact stopped record/closure; never retry a mutation.
            closing = asyncio.create_task(self.close_attempt())
            while not closing.done():
                try:
                    await asyncio.shield(closing)
                except asyncio.CancelledError:
                    continue
                except BaseException:
                    break
            try:
                closure = closing.result()
                summary = copy.deepcopy(getattr(exc, 'evaluation_summary', {}))
                summary['own_event_archive'] = {'durable': True, 'closure': closure}
                exc.evaluation_summary = summary
            except BaseException as failure:
                self._state = 'failed'
                self._add_incomplete_record_evidence(exc)
                exc.add_note('Durable closure incomplete: ' + type(failure).__name__ +
                    (': ' + failure.code if getattr(failure, 'code', None) else ''))
            raise
        finally:
            self._evaluation_task = None

    async def close_attempt(self):
        """Persist/reconcile a stopped attempt; exact repeats create no files."""
        self._require_bound()
        if self._state not in ('closing', 'closed'):
            raise ValueError('Only a finished evaluation can close its durable attempt')
        if self._closure_active:
            raise ValueError('A durable closure is already in progress')
        self._closure_active = True
        self._state = 'closing'
        try:
            return await self._close_attempt()
        except BaseException as exc:
            self._add_incomplete_record_evidence(exc)
            raise
        finally:
            self._closure_active = False

    def _add_incomplete_record_evidence(self, exc):
        summary = copy.deepcopy(getattr(exc, 'evaluation_summary', {}))
        summary['delivery_closure_complete'] = False
        if self._record_evidence is not None:
            summary['evaluator_record'] = copy.deepcopy(self._record_evidence)
        exc.evaluation_summary = summary

    async def _close_attempt(self):
        import hashlib
        from .records import seal, verify
        from .finalization import _durable_record
        from .own_history import _settled_thread
        finalizer = self._coordinator.finalizer
        async with self._coordinator.authority(finalizer.episode):
            status = await self.arena.status()
            finalizer.bind(status)
            if status.get('running') or not (status.get('terminated') or status.get('truncated')):
                raise RuntimeFailure('Durable attempt is not stopped', code='terminal_not_stopped', outcome_uncertain=False)
            record = seal(await self.arena.journal())
            if record['journal'].get('episode') != finalizer.episode:
                raise RuntimeFailure('Terminal record changed episodes', code='terminal_episode_changed', outcome_uncertain=False)
            identity = hashlib.sha256(finalizer.episode.encode()).hexdigest()
            path = self.record_directory / ('episode-' + identity + '-' + record['sha256'] + '-record.json')
            try:
                verify(record)
            except ValueError as invalid:
                # Retain exact available fatal/incomplete evidence separately;
                # never confer a verified seal/closure on an incomplete journal.
                path = path.with_name(path.name.removesuffix('-record.json') + '-incomplete-record.json')
                try:
                    await _settled_thread(_durable_record, path, record)
                    self._record_evidence = {'path': str(path), 'sha256': record['sha256'],
                                             'verified': False, 'durable': True}
                except BaseException as failure:
                    invalid.add_note('Incomplete record retention failed: ' + type(failure).__name__)
                raise
            await _settled_thread(_durable_record, path, record)
            self._record_evidence = {'path': str(path), 'sha256': record['sha256'],
                                     'verified': True, 'durable': True}
            self._coordinator.confirm_record(record, path)
            receipt = await self._coordinator.close_terminal(record)
            receipt = {**receipt, 'evaluator_record': {'path': str(path), 'sha256': record['sha256']}}
            self._last_closure = copy.deepcopy(receipt)
        self._state = 'closed'
        return copy.deepcopy(receipt)

    async def __aexit__(self, exc_type, exc, traceback):
        if self._coordinator is None:
            self._state = 'disposed'
            return False
        caller = asyncio.current_task()
        async def finish():
            incomplete = self._state not in ('closed', 'prepared') or self._coordinator._resetting
            task = self._evaluation_task
            if task is not None and task is not caller and not task.done():
                task.cancel()
                await asyncio.gather(task, return_exceptions=True)
                incomplete = self._state != 'closed'
            try:
                await self._coordinator._retire()
            except BaseException as failure:
                incomplete = True
                if exc is not None:
                    exc.add_note('Durable delivery retirement failed: ' + type(failure).__name__)
            if incomplete:
                self.arena._dispose_journal_worker()
            if self.arena._delivery_coordinator is self._coordinator:
                self.arena._delivery_coordinator = None
            self._state = 'disposed'
            return incomplete
        cleanup = asyncio.create_task(finish())
        interrupted = None
        while not cleanup.done():
            try:
                await asyncio.shield(cleanup)
            except asyncio.CancelledError as failure:
                if interrupted is None:
                    interrupted = failure
        try:
            incomplete = cleanup.result()
        finally:
            if self._workspace_lease is not None:
                self._workspace_lease.close()
                self._workspace_lease = None
        if interrupted is not None:
            raise interrupted
        if incomplete and exc is None:
            raise RuntimeFailure('Durable context exited before complete attempt closure',
                code='durable_attempt_incomplete', outcome_uncertain=True)
        return False
