"""Private agent conversations with injectable models; no environment authority."""
from __future__ import annotations
from ..commentary import detach_intent
import asyncio
import copy
from contextvars import ContextVar
from dataclasses import asdict, dataclass, field, replace
import base64
import hashlib
import json
import math
import uuid
from typing import Protocol, Callable, Awaitable
from ..providers import BudgetExhausted, ProviderError
from ..lifecycle import public_lifecycle, SYNC_LIFECYCLE_SCHEMA, NATIVE_LIFECYCLE_SCHEMA
from ..runtime_json import contains_nul, NUL_ERROR_CODE, NUL_ERROR_MESSAGE, archive_model_value
from ..numeric_json import measure, parse_json, NumericCodecError


from ..harness import (SimpleHarness as LegacySimpleHarness, AgentInput, Model,
    _DELIVERY_HANDOFF, _append_tool_media, _preflight_tool_calls, _project_tool_media, archive_value)

EXPERIENCE_REFERENCE_NOTICE = (
    ' Prior attempts below are incomplete sampled references, not complete histories or summaries.'
    ' Each step archive is the exact receipt for its original input; input text is not preloaded.'
    ' A null sampled action does not imply no earlier action. Full original actions/source, inputs,'
    ' autonomous/terminal records and media remain available through list_files/read_file/view_image.'
    ' Use list_files(path="", offset=0, limit=100), follow next_offset, and select exact returned paths'
    ' by provenance.attempt_id; records/<record_id>/ narrows a sampled receipt. Rows include filename,'
    ' provenance and hashes. read_file pages with next_line/next_column.'
    ' Availability is not proof of reading or understanding; quotas/time may prevent exhaustive retrieval.'
)


class GenericHarness(LegacySimpleHarness):
    """Independent bounded memory/tools for one agent and one run.

    Models return {'action': {...}} or OpenAI-style tool_calls. Capacity-triggered
    context-policy summaries see only this agent's archived history and use the
    same explicit shared budget. The legacy compressor parameter is rejected.
    """
    def __init__(self, model: Model, *, max_history_chars=24000, max_tool_rounds=4,
                 compressor: Callable[[list[dict]], Awaitable[str]] | None = None,
                 workspace=None, workspace_scope=None, allowed_attempt_ids=None,
                 experience=(), notes_namespace=None, history_media=None,
                 context_policy=None, request_guard=None, experience_delivery="eager"):
        if type(max_history_chars) is not int or not 1 <= max_history_chars <= 1000000:
            raise ValueError('max_history_chars must be 1..1000000')
        if type(max_tool_rounds) is not int or not 0 <= max_tool_rounds <= 64:
            raise ValueError('max_tool_rounds must be 0..64')
        if compressor is not None:
            raise ValueError('Use generic context_policy; legacy compressor is not active')
        from ..temporal_history import HistoryMediaPolicy
        if history_media is not None and not isinstance(history_media, HistoryMediaPolicy):
            raise ValueError('history_media must be a HistoryMediaPolicy')
        if experience_delivery not in ("eager", "archive_refs") or type(experience_delivery) is not str:
            raise ValueError("experience_delivery must be eager or archive_refs")
        self.experience_delivery = experience_delivery
        self._experience_archive_admission = None
        self.context_policy = context_policy
        self.request_guard = request_guard
        self._candidate_held = False
        self.history_media = history_media
        self.model=model
        self.max_history_chars=max_history_chars
        self.max_tool_rounds=max_tool_rounds
        self.compressor=compressor
        self.messages=[]
        self.notes={}
        self._agent=None
        self._lock=asyncio.Lock()
        self.final_input=None
        self.workspace = None
        self.workspace_scope = None
        self._workspace_view = None
        self._decision_index = 0
        self._last_input_archive = None
        self._idle_observation_index = 0
        self._last_observation_archive = None
        self._model_await_active = False
        self._idle_archived_count = 0
        self.delivery_metrics = dict(harness_decisions=0, provider_calls=0,
            provider_completions=0, tool_rounds=0, compression_rounds=0, history_body_read_calls=0)
        self.experience = []
        self._rollout_attempt = None
        self._rollout_instructions = ''
        if (workspace is None) != (workspace_scope is None):
            raise ValueError('workspace and workspace_scope must be supplied together')
        if workspace is not None:
            self.bind_workspace(workspace, workspace_scope,
                                allowed_attempt_ids=allowed_attempt_ids,
                                experience=experience, notes_namespace=notes_namespace)
        elif experience:
            raise ValueError('Experience requires a durable workspace')

    def bind_rollout_attempt(self, attempt_index, max_attempts):
        """Pin public run semantics before any action or summary invocation."""
        from ..rollout import public_attempt_context, attempt_instructions
        if self._agent is not None or self.messages or getattr(self, '_evaluation_used', False):
            raise ValueError('Bind a fresh harness before evaluation')
        context = public_attempt_context(attempt_index, max_attempts)
        if self._rollout_attempt is not None and self._rollout_attempt != context:
            raise ValueError('A harness attempt cannot be rebound')
        self._rollout_attempt = context
        self._rollout_instructions = attempt_instructions(attempt_index, max_attempts)

    def bind_rollout_game(self, context):
        """Pin the public physical game and strategy-update contract before use.

        RecordingHarness first binds the logical attempt. Only that same binding
        may be upgraded to a grouped game; neither peer/seed data nor later game
        rebinding is accepted. Action and summary requests share these instructions.
        """
        from ..rollout import public_attempt_context, attempt_instructions
        if self._agent is not None or self.messages or getattr(self, '_evaluation_used', False):
            raise ValueError('Bind a fresh harness before evaluation')
        if type(context) is not dict:
            raise ValueError('A public grouped rollout context is required')
        attempt, total = context.get('current_attempt'), context.get('total_attempts')
        game, size, ordinal = (context.get(key) for key in
                               ('current_game', 'games_per_attempt', 'game_ordinal'))
        aggregation = context.get('attempt_score_aggregation')
        if (type(attempt) is not int or type(total) is not int or not 1 <= attempt <= total <= 1000 or
                type(size) is not int or not 2 <= size <= 1000 or total * size > 1000 or
                type(game) is not int or not 1 <= game <= size or
                type(ordinal) is not int or ordinal != (attempt - 1) * size + game or
                type(aggregation) is not str or aggregation not in ('mean', 'sum', 'min', 'max')):
            raise ValueError('Invalid public grouped rollout context')
        options = dict(game_index=game, games_per_attempt=size, game_ordinal=ordinal,
                       attempt_score_aggregation=aggregation)
        expected = public_attempt_context(attempt, total, **options)
        # JSON equality rejects boolean/integer aliases in otherwise equal dicts.
        if json.dumps(context, sort_keys=True, allow_nan=False) != json.dumps(expected, sort_keys=True, allow_nan=False):
            raise ValueError('Unexpected public grouped rollout fields')
        legacy = public_attempt_context(attempt, total)
        if self._rollout_attempt is not None and self._rollout_attempt not in (legacy, expected):
            raise ValueError('A harness game cannot be rebound')
        self._rollout_attempt = copy.deepcopy(expected)
        self._rollout_instructions = attempt_instructions(attempt, total, **options)

    def bind_workspace(self, workspace, scope, *, allowed_attempt_ids=None,
                       experience=(), notes_namespace=None, history_media=None):
        """Bind before first use; a fresh strategy never inherits action authority."""
        if self._agent is not None or self.messages or getattr(self, '_evaluation_used', False):
            raise ValueError('Bind a fresh harness before evaluation')
        if workspace.run_id != scope.run_id or workspace.agent_id != scope.agent_id:
            raise ValueError('Workspace scope does not match its owner')
        if self.workspace is not None and (self.workspace is not workspace or self.workspace_scope != scope):
            raise ValueError('A harness workspace cannot be rebound')
        if history_media is not None:
            from ..temporal_history import HistoryMediaPolicy
            if not isinstance(history_media, HistoryMediaPolicy) or (self.history_media is not None and self.history_media != history_media):
                raise ValueError('Incompatible history media policy binding')
            self.history_media = history_media
        self.workspace = workspace
        self.workspace_scope = scope
        self.allowed_attempt_ids = tuple(allowed_attempt_ids or (scope.attempt_id,))
        if scope.attempt_id not in self.allowed_attempt_ids:
            raise ValueError('Current attempt must be visible')
        self.experience = copy.deepcopy(list(experience))
        self.notes_namespace = notes_namespace

    def _archive(self, name, value, *, images=None):
        if self.workspace is None:
            return None
        scope = replace(self.workspace_scope, decision_id=f'decision-{self._decision_index:06d}')
        return archive_value(self.workspace, scope, name, value, images=images)

    def _archive_request(self, data):
        """Actual adapter bytes, not a second approximation of its envelope."""
        from ..providers import RequestCapacityError
        if type(data) is not bytes:
            raise TypeError('Prepared model body must be immutable bytes')
        if self.workspace is None:
            return None
        limits = self.workspace.limits
        if len(data) > min(limits.max_record_file_bytes, 16 * 1024 * 1024) or len(data) > min(limits.max_record_bytes, 32 * 1024 * 1024):
            raise RequestCapacityError(code='archive_request_capacity')
        from ..workspace import RecordSnapshot
        scope = replace(self.workspace_scope, decision_id=f'decision-{self._decision_index:06d}')
        return self.workspace.publish(RecordSnapshot('h-' + uuid.uuid4().hex,
            (('model-request.json', data),)), scope)

    def _candidate_check(self):
        if self._candidate_held:
            raise RuntimeError('candidate_held_after_failure')
        budget = getattr(self.model, 'budget', None)
        if budget is None or not budget.stop_on_uncertain or budget.uncertain:
            raise RuntimeError('one_non_uncertain_shared_budget_required')
        if asyncio.current_task() is not None and asyncio.current_task().cancelling():
            raise asyncio.CancelledError
        if self.request_guard is None:
            raise RuntimeError('trusted_request_guard_required')
        self.request_guard()
        if self._experience_archive_admission is not None:
            view, records, scope_identity = self._experience_archive_admission
            if (self.experience_delivery != 'archive_refs' or self._workspace_view is not view
                    or view.closed or view.workspace is not self.workspace
                    or scope_identity != json.dumps([asdict(self.workspace_scope), self.allowed_attempt_ids,
                        self.workspace.run_id, self.workspace.agent_id], sort_keys=True, allow_nan=False)
                    or any(json.dumps(view._records.get(key), sort_keys=True, allow_nan=False) != value
                           for key, value in records.items())):
                raise ProviderError('experience_archive_changed_after_admission')

    def _experience_presentation(self):
        """Opt-in references to the existing sampled originals, never a summary.

        Workspace.begin has already validated bounded metadata, hashes and owner
        scope. The SDK ExperienceStore binds each sampled input to its receipt;
        this check verifies that exact receipt resolves in the ACTUAL frozen view,
        not arbitrary caller input equality to archive bytes. It performs no file
        body reads, creates no view and consumes no model retrieval quota.
        """
        if self.experience_delivery == 'eager':
            return self.experience
        from ..workspace import WorkspaceView, _public_record
        view, scope = self._workspace_view, self.workspace_scope
        if (type(view) is not WorkspaceView or view.closed or view.workspace is not self.workspace
                or scope.run_id != self.workspace.run_id or scope.agent_id != self.workspace.agent_id):
            raise ProviderError('experience_archive_view_required')
        admitted = {}
        projected = []
        try:
            for attempt in self.experience:
                attempt_id = attempt['attempt_id']
                if (type(attempt) is not dict or type(attempt_id) is not str
                        or attempt_id == scope.attempt_id or attempt_id not in self.allowed_attempt_ids
                        or type(attempt['steps']) is not list):
                    raise ValueError('Invalid prior attempt')
                steps = []
                for step in attempt['steps']:
                    if type(step) is not dict or type(step['input']) is not dict:
                        raise ValueError('Invalid sampled input')
                    receipt = step['archive']
                    if type(receipt) is not dict or type(receipt.get('record_id')) is not str:
                        raise ValueError('Missing exact receipt')
                    record = view._records.get(receipt['record_id'])
                    if type(record) is not dict:
                        raise ValueError('Archive outside frozen view')
                    # JSON comparison rejects bool/int aliases and extra fields.
                    if (json.dumps(receipt, sort_keys=True, allow_nan=False)
                            != json.dumps(_public_record(record), sort_keys=True, allow_nan=False)):
                        raise ValueError('Receipt differs from frozen archive')
                    owner = record['scope']
                    if (owner['run_id'], owner['agent_id'], owner['attempt_id']) != (
                            scope.run_id, scope.agent_id, attempt_id):
                        raise ValueError('Foreign archive owner/attempt')
                    if not any(row['path'] in ('input.json', 'terminal-input.json',
                            'autonomous-feedback.json', 'autonomous-observation.json') for row in record['files']):
                        raise ValueError('Receipt is not an original input record')
                    admitted[receipt['record_id']] = json.dumps(record, sort_keys=True, allow_nan=False)
                    # Keep the already-present exact receipt once, with all other
                    # original fields/order. Only eager input content is removed.
                    steps.append({key: copy.deepcopy(value) for key, value in step.items() if key != 'input'})
                projected.append({key: steps if key == 'steps' else copy.deepcopy(value)
                                  for key, value in attempt.items()})
        except (KeyError, TypeError, ValueError, OverflowError, RecursionError) as exc:
            raise ProviderError('experience_archive_unresolvable') from exc
        self._experience_archive_admission = (view, admitted, json.dumps(
            [asdict(scope), self.allowed_attempt_ids, self.workspace.run_id, self.workspace.agent_id],
            sort_keys=True, allow_nan=False))
        return projected

    def _begin_workspace(self):
        if self._workspace_view is not None:
            self._workspace_view.close()
        if self.workspace is not None:
            self._workspace_view = self.workspace.begin(allowed_attempt_ids=self.allowed_attempt_ids,
                                                       notes_namespace=self.notes_namespace)
            if self._experience_archive_admission is not None:
                # A later decision has its own normal view. The retained prefix
                # must resolve there too; do not renew a view within a decision.
                _, records, scope_identity = self._experience_archive_admission
                self._experience_archive_admission = (self._workspace_view, records, scope_identity)

    async def act(self, item: AgentInput) -> dict:
        marker = _DELIVERY_HANDOFF.get()
        try:
            self._candidate_check()
            return await self._act(item, on_handoff=marker[1] if marker is not None and marker[0] is self else None)
        except BaseException:
            self._candidate_held = True
            if self._workspace_view is not None:
                self._workspace_view.close()
            raise

    async def act_with_delivery(self, item: AgentInput, on_handoff) -> dict:
        """Trusted evaluator hook, separate from the model-visible input.

        The synchronous marker runs once immediately before entering the first
        provider interface, after input/request durability and any compression.
        It performs no I/O and cannot falsely certify a pre-dispatch fsync as a
        presentation. Actual receipt persistence/ACK belongs to the evaluator.
        """
        token = _DELIVERY_HANDOFF.set((self, on_handoff))
        try:
            # Preserve subclass act overrides and their audit/custom behavior.
            return await self.act(item)
        finally:
            _DELIVERY_HANDOFF.reset(token)

    async def _act(self, item: AgentInput, *, on_handoff=None) -> dict:
        async with self._lock:
            self._candidate_check()
            if self._rollout_instructions and not item.prompt.startswith(self._rollout_instructions):
                item = replace(item, prompt=self._rollout_instructions + item.prompt)
            if self._agent is not None and self._agent != item.agent:
                raise ValueError('A harness cannot be shared across agents')
            if self.workspace is not None and item.agent != self.workspace.agent_id:
                raise ValueError('Input does not belong to this workspace')
            self._agent=item.agent
            self._decision_index += 1
            self.delivery_metrics['harness_decisions'] += 1
            self._late_model_response_discarded = False
            # Preserve raw input/media before stripping images, summarizing, or
            # making a model call, including calls which fail or are cancelled.
            self._last_input_archive = None
            self._last_input_archive = self._archive('input', asdict(item), images=item.images)
            self._begin_workspace()
            initial_request = not self.messages
            if initial_request:
                modes = item.action_modes or ['legacy']
                instruction = item.prompt + '\nReturn JSON {"action": {...}}. Allowed action modes: ' + json.dumps(modes) + '.'
                if 'legacy' in modes:
                    instruction += ' Legacy action fields match ' + json.dumps(item.action_schema) + '.'
                if 'func' in modes:
                    instruction += (' Invoke a published task function with action '
                        '{"mode":"func","name":"registered_name","arguments":{...}} matching its parameters. '
                        'task_api lists public functions, permitted phases and effects.')
                if 'code' in modes:
                    capabilities = item.code_capabilities or {}
                    # Explicit lifetime metadata is authoritative. Older inputs
                    # without the field retain both-form guidance; no task IDs.
                    raw_lifetimes = capabilities.get('lifetimes', ['once', 'persistent'])
                    lifetimes = ([kind for kind in ('once', 'persistent') if kind in raw_lifetimes]
                                 if isinstance(raw_lifetimes, list) else [])
                    instruction += ' Native code lifetimes for this task: ' + json.dumps(lifetimes) + '.'
                    if not lifetimes:
                        instruction += ' No native code lifetime is supported; do not submit a code action.'
                    else:
                        instruction += ' Source must directly extend RefCounted.'
                    if 'once' in lifetimes:
                        instruction += (' One-shot native code action envelope: {"mode":"code","lifetime":"once",'
                            '"operation":"execute","source":"full GDScript"}. Once requires execute(api, context).')
                    if 'persistent' in lifetimes:
                        instruction += (' Persistent native code action envelope: {"mode":"code","lifetime":"persistent",'
                            '"operation":"replace","source":"full GDScript"}; operation="clear" retires it. '
                            'Persistent requires tick(api, dt), with optional start(api, context), stop(api). '
                            'fixed_tick is unsupported; use tick. '
                            'Persistent callbacks read api.feedback(), an Array of own-generation result dictionaries '
                            'with integer seq, and call api.acknowledge_feedback(last_entry.seq) '
                            'to drain their separate bounded command-result inbox.')
                    instruction += (' For enabled native code, use api.observe(), '
                        'api.call_function(name, arguments) with the published task_api queries/commands, '
                        'and api.publish(name, content, mime). '
                        'Callbacks are synchronous host-managed: no await or unmanaged background callbacks. '
                        'Read code_capabilities and own diagnostics; trusted native code is not an OS sandbox.')
                if item.lifecycle.get('decision_gate') is True:
                    instruction += (' Task-managed decision eligibility is enabled. A committed command can start '
                        'autonomous world work after a function or once callback returns; no extra wait action '
                        'or model call is required while the task is busy. Follow the public task completion rules.')
                if public_lifecycle(item.lifecycle).get('schema') == SYNC_LIFECYCLE_SCHEMA:
                    instruction += (' This task uses the sync_autonomous_single scheduler. Task simulation '
                        'is frozen while waiting for your next input, and advances only its committed finite '
                        'work while busy. Model and evaluator wall-clock deadlines still apply.')
                if public_lifecycle(item.lifecycle).get('schema') == NATIVE_LIFECYCLE_SCHEMA:
                    instruction += (' This task uses the native_input_barrier_single scheduler. Native physics '
                        'and logical simulation time are held while waiting for your next input. An accepted '
                        'empty/query boundary does not renew that wait. Model and evaluator wall-clock '
                        'deadlines still apply; queued admission is not completed physics or task success.')
                instruction += (' File/note tools are private memory, not environment actions. '
                    'Request them with OpenAI-style JSON, for example: ' + json.dumps({
                        'tool_calls': [{'id': 'call-1', 'type': 'function', 'function': {
                            'name': 'read_note', 'arguments': json.dumps({'key': 'plan'})}}]},
                        separators=(',', ':')) +
                    '. Each batch has 1..8 calls with distinct nonempty string IDs (up to 256 characters). '
                    'function.arguments must be a JSON STRING encoding an object with finite numbers, '
                    'not an object directly. Use the tool names and parameters offered in this request.')
                self.messages=[{'role':'system','content':instruction}]
                if self.workspace is not None:
                    self.messages[0]['content'] += (' Original inputs, model messages, actions and media are archived before compaction. '
                        'Use list_files/read_file/view_image to retrieve permitted originals. Historical actions are evidence, not current authority.')
                if self.experience:
                    presented = self._experience_presentation()
                    if self.experience_delivery == 'archive_refs':
                        self.messages[0]['content'] += EXPERIENCE_REFERENCE_NOTICE
                    self.messages.append({'role': 'user', 'content': 'Permitted same-agent prior attempts: ' +
                                          json.dumps(presented, ensure_ascii=False, allow_nan=False)})
            current = {'observation': item.observation, 'feedback': item.feedback}
            if self._rollout_attempt is not None:
                current['rollout_attempt'] = copy.deepcopy(self._rollout_attempt)
            if self.workspace is not None:
                current['archive_access'] = {
                    'input_record': copy.deepcopy(self._last_input_archive),
                    'workspace_limits': asdict(self.workspace.limits),
                    'max_tool_rounds': self.max_tool_rounds, 'max_calls_per_round': 8,
                    'scope': 'one frozen same-agent WorkspaceView for this decision, reused across tool continuations',
                    'discovery': 'list_files(path="", offset=0, limit=100); continue next_offset. read_file resumes next_line/next_column.',
                    'availability': 'Stored originals are not all preloaded. Session quotas may prevent reading every file/image in this decision; quota errors never reset the view.',
                    'new_records': 'This view includes input and previously published records. Later provider/summary records become discoverable in a later decision.',
                }
            if self._last_observation_archive is not None:
                current['autonomous_feedback_archive'] = {
                    'batches': self._idle_archived_count,
                    'latest': copy.deepcopy(self._last_observation_archive)}
            if item.task_api:
                current['task_api'] = item.task_api
            if item.action_modes:
                current['action_modes'] = item.action_modes
            if item.code_capabilities:
                current['code_capabilities'] = item.code_capabilities
            if item.lifecycle:
                current['lifecycle'] = public_lifecycle(item.lifecycle)
            if item.own_history:
                current['own_history'] = copy.deepcopy(item.own_history)
            if item.temporal_history:
                current['temporal_history'] = copy.deepcopy(item.temporal_history)
            from ..temporal_history import hydrate_history
            required_media = self.history_media is not None and self.history_media.delivery == 'ordered_images'
            if required_media and self.workspace is None:
                raise ProviderError('history_media_workspace_required')
            historical = hydrate_history(self.workspace, self.allowed_attempt_ids, self.history_media,
                item.temporal_history, current_images=len(item.images)) if required_media else []
            text=json.dumps(current,ensure_ascii=False)
            parts=[*historical, {'type':'text','text':text}]
            for frame in item.images.values():
                parts.append({'type':'image_url','image_url':{'url':'data:'+frame['mime']+';base64,'+frame['data']}})
            # Current input and the newest unread tool batch stay protected.
            # Older completed batches may become archived historical summaries.
            protected_start = len(self.messages)
            self.messages.append({'role':'user','content':parts})
            summary_calls_used = 0
            offered_tools = self._offered_tools(item)
            for round_index in range(self.max_tool_rounds+1):
                self._candidate_check()
                if self.context_policy is None:
                    raise RuntimeError('generic_context_policy_required')
                budget_snapshot = {'role': 'user', 'content': json.dumps({
                    'kind': 'upcoming_response_budget', 'policy': 'visible_tool_rounds_v1',
                    'current_response': round_index + 1,
                    'max_model_responses': self.max_tool_rounds + 1,
                    'remaining_model_responses_including_this': self.max_tool_rounds + 1 - round_index,
                    'tool_rounds_used': round_index, 'max_tool_rounds': self.max_tool_rounds,
                    'remaining_tool_rounds': self.max_tool_rounds - round_index,
                    'max_calls_per_tool_round': 8,
                    'final_action_required': round_index == self.max_tool_rounds,
                    'instruction': ('Return the final action now; no host-tool round remains.'
                        if round_index == self.max_tool_rounds else
                        'Reserve a model response for the final action. Host file/note tools do not advance the environment.'),
                    'shared_request_budget': 'Action and summary requests share a separate finite caller-owned budget; these decision counts do not guarantee request admission.',
                }, ensure_ascii=False, separators=(',', ':'))}
                self.messages, protected_start = await self.context_policy.prepare(
                    self.messages, protected_start=protected_start,
                    tools=offered_tools, model=self.model, archive=self._archive,
                    archive_request=self._archive_request, guard=self._candidate_check,
                    request_suffix=(budget_snapshot,), summary_calls_used=summary_calls_used,
                    summary_instructions=self._rollout_instructions)
                summary_calls_used += (self.context_policy.last_audit or {}).get("summary_calls", 0)
                self._candidate_check()
                request = {'messages': copy.deepcopy(self.messages) + [budget_snapshot], 'tools': copy.deepcopy(offered_tools)}
                prepare = getattr(self.model, 'prepare_request', None)
                prepared = None
                if callable(prepare):
                    prepared = prepare(request['messages'], request['tools'], required_media=required_media)
                    self.context_policy.validate_actual_body(prepared.serialized_body)
                    if self.history_media is not None and (prepared.byte_length > self.history_media.max_request_bytes or
                            prepared.media_count > self.history_media.max_total_images):
                        from ..temporal_history import _capacity
                        raise _capacity()
                    self._archive_request(prepared.serialized_body)
                elif required_media:
                    from ..providers import RequestCapacityError
                    raise RequestCapacityError(code='history_media_adapter_required')
                else:
                    self._archive('model-request', request)
                archived_completion = getattr(self.model, 'complete_archived', None)
                self._model_archive_failed = False
                def archive_original(original):
                    self._model_await_active = False
                    try:
                        archivable, _ = archive_model_value(original)
                        return self._archive('model-original', archivable)
                    except Exception:
                        self._model_archive_failed = True
                        raise ProviderError('archive_write_failed') from None
                    finally:
                        self._model_await_active = True
                self._model_await_active = True
                try:
                    self._candidate_check()
                    self.delivery_metrics['provider_calls'] += 1
                    if round_index == 0 and on_handoff is not None:
                        # No await between marking and entering the interface.
                        on_handoff(self._last_input_archive)
                    self._candidate_check()
                    if prepared is not None:
                        response = await self.model.complete_prepared(prepared,
                            archive_callback=archive_original if self.workspace is not None else None)
                    elif self.workspace is not None and callable(archived_completion):
                        response = await archived_completion(request['messages'], request['tools'],
                            archive_original)
                    else:
                        response = await self.model.complete(request['messages'], request['tools'])
                    self.delivery_metrics['provider_completions'] += 1
                except TimeoutError:
                    raise ProviderError('archive_write_failed' if self._model_archive_failed else 'provider_timeout',
                                        isolation_safe=not self._model_archive_failed) from None
                finally:
                    self._model_await_active = False
                if self._model_archive_failed:
                    raise ProviderError('archive_write_failed')
                # An adapter may swallow cancellation and return a late response.
                # Keep its original output, but never parse it into an action or
                # run another tool/model round after this decision was retired.
                if asyncio.current_task().cancelling():
                    self._late_model_response_discarded = True
                    archivable, _ = archive_model_value(response)
                    self._archive('model-response-discarded', archivable)
                    raise asyncio.CancelledError
                # Normalized interface output is separate from model-original,
                # which capable adapters publish before decoding can fail.
                archivable, archive_error = archive_model_value(response)
                self._archive('model-response', archivable)
                self._candidate_check()
                from ..errors import ActionParseError
                if archive_error is not None:
                    raise ActionParseError(archive_error.code,
                        'Unserializable input; backend not invoked and no wire action was created.')
                if not isinstance(response,dict):
                    raise ActionParseError('invalid_model_output', 'Model output must be an object')
                if 'action' in response:
                    if not isinstance(response['action'],dict):
                        raise ActionParseError('invalid_model_action', 'Action must be an object')
                    action = detach_intent(response['action'])
                    self._archive('action', action)
                    try:
                        measure(action, root_depth=1)
                    except NumericCodecError as exc:
                        raise ActionParseError(exc.code, NUL_ERROR_MESSAGE if contains_nul(action) else
                            'Input is not representable; backend not invoked and no wire action was created.') from exc
                    self.messages.append({'role':'assistant','content':json.dumps(response, ensure_ascii=False)})
                    self._candidate_check()
                    return action
                calls=response.get('tool_calls')
                if not isinstance(calls,list) or not 1<=len(calls)<=8:
                    raise ActionParseError('invalid_tool_calls', 'Expected an action or bounded tool calls')
                # The last model call is action-only. Reject BEFORE retaining a
                # tool message or mutating any notes, including when the cap is 0.
                if round_index == self.max_tool_rounds:
                    raise BudgetExhausted('tool_round_budget_exhausted')
                prepared = _preflight_tool_calls(calls)
                self.delivery_metrics['tool_rounds'] += 1
                tool_batch_start = len(self.messages)
                self.messages.append({'role':'assistant','content':None,'tool_calls':copy.deepcopy(calls)})
                retrieved_images = []
                retrieved_frames = []
                for call_id, name, args in prepared:
                    self._candidate_check()
                    result = self._tool(name,args)
                    metadata = _project_tool_media(name, result, retrieved_images, retrieved_frames)
                    self._archive('tool-result', {'tool_call_id': call_id,
                        'name': name, 'arguments': args, 'result': metadata if name == 'view_frames' else result})
                    self.messages.append({'role':'tool','tool_call_id':call_id,
                                          'content':json.dumps(metadata, ensure_ascii=False, separators=(',', ':'))})
                _append_tool_media(self.messages, retrieved_images, retrieved_frames)
                self._archive('tool-results', self.messages[tool_batch_start:])
                self._candidate_check()
            raise BudgetExhausted('tool_round_budget_exhausted')

    async def on_failure(self, event: dict):
        """Retain an owned retired-decision failure, with no model invocation."""
        if event.get('agent') != self._agent:
            raise ValueError('Failure does not belong to this harness')
        self._archive('evaluator-failure', {key: copy.deepcopy(value) for key, value in event.items()
                                          if key not in ('episode', 'decision')})

    async def on_observation(self, item: AgentInput) -> bool:
        """Archive an explicitly requested passive media/input sample.

        Keep only a latest-record pointer/count in working memory; the full
        observation, feedback and media are immutable disk originals. A false
        return does not establish eligible-decision presentation or permit a
        notification ACK. Routine own events use the independent archiver.
        """
        async with self._lock:
            if (self._agent is not None and self._agent != item.agent) or (
                    self.workspace is not None and self.workspace.agent_id != item.agent):
                raise ValueError('A harness cannot be shared across agents')
            if self.workspace is None or (not item.feedback and not item.images):
                return False
            if item.terminated or item.truncated:
                raise ValueError('Terminal observations must use on_end')
            self._agent = item.agent
            self._idle_observation_index += 1
            self._last_observation_archive = None
            scope = replace(self.workspace_scope, decision_id=(
                f'decision-{self._decision_index:06d}-autonomous-{self._idle_observation_index:06d}'))
            archived = archive_value(self.workspace, scope,
                'autonomous-feedback' if item.feedback else 'autonomous-observation', asdict(item), images=item.images)
            self._last_observation_archive = archived
            self._idle_archived_count += 1
            return True

    async def on_end(self,item: AgentInput):
        async with self._lock:
            if (self._agent is not None and self._agent != item.agent) or (
                    self.workspace is not None and self.workspace.agent_id != item.agent):
                raise ValueError('A harness cannot be shared across agents')
            self._agent = item.agent
            self._last_input_archive = None
            self._last_input_archive = self._archive('terminal-input', asdict(item), images=item.images)
            self.final_input=copy.deepcopy(item)


# Preserve the public name, but real HTTP inference now requires an explicit budget.
