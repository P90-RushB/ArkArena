# SPDX-License-Identifier: Apache-2.0
"""Opt-in structured/native harness; the evaluator alone submits game actions.

The legacy SimpleHarness loop, HTTP adapters and native mailbox 0.1 are not
called here. One explicitly supplied live coordinator owns every model request.
"""
from __future__ import annotations

import asyncio
import base64
import copy
from dataclasses import asdict, replace
import json
from pathlib import Path
import uuid

from .harness import SimpleHarness, AgentInput, TOOLS, FILE_TOOLS, _preflight_tool_calls
from .errors import ActionParseError
from .providers import BudgetExhausted, ProviderError, RequestCapacityError
from .numeric_json import measure as measure_json, NumericCodecError
from .lifecycle import SYNC_LIFECYCLE_SCHEMA
from .context.types import (CapacityError, ContextError, ContextInput, CurrentInput,
    EventIdentity, HistoryState, ImagePart, Message, Scope, SelectedSource, SourceEvent,
    TextPart, ToolSpec, canonical, digest)
from .context.normalization import normalize_history
from .context.structured_history import (ExperienceSelection, StructuredContext,
    StructuredContextProducer, load_failed_fixture, FAILED_FIXTURE_SHA256)
from .context.native_config import NativeContextProfile, REPLAY_PROFILE_NAMES
from .context.native_clock import validated_timeout
from .context.native_rendering import (NativePurposeCompiler, NativeRawFit,
    NativeWorkingSet, ClosedHostToolExchange)
from .context.purpose_rendering import PinUse, PinUseBindings
from .context.native_execution.cache import CachePolicy
from .context.native_execution.types import NativeExecutionError, SourceRef
from .model_protocol import parse_native_response
from .commentary import detach_intent


class _NoLegacyModel:
    async def complete(self, messages, tools):
        raise RuntimeError('ContextHarness must never enter the legacy model loop')


def action_contract(item: AgentInput, *, code_lifetime=None) -> str:
    """Build from typed public fields, never split or infer instructions in prose."""
    modes = item.action_modes or ['legacy']
    text = 'Return JSON {"action": {...}}. Allowed action modes: ' + json.dumps(modes) + '.'
    if 'legacy' in modes:
        text += ' Legacy action fields match ' + json.dumps(item.action_schema) + '.'
    if 'func' in modes:
        text += (' Invoke a published task function with action '
            '{"mode":"func","name":"registered_name","arguments":{...}} matching its parameters. '
            'task_api lists public functions, permitted phases and effects.')
    if 'code' in modes:
        capabilities = item.code_capabilities or {}
        raw = capabilities.get('lifetimes', ['once', 'persistent'])
        lifetimes = [value for value in ('once', 'persistent') if value in raw] if isinstance(raw, list) else []
        if code_lifetime is not None:
            lifetimes = [value for value in lifetimes if value == code_lifetime]
            text += (' Trusted experiment frontend restriction: submit only lifetime=' +
                     json.dumps(code_lifetime) + '; broader raw task capabilities do not override this restriction.')
        text += ' Native code lifetimes for this task: ' + json.dumps(lifetimes) + '.'
        if not lifetimes:
            text += ' No native code lifetime is supported; do not submit a code action.'
        else:
            text += ' Source must directly extend RefCounted.'
        if 'once' in lifetimes:
            text += (' One-shot native code action envelope: {"mode":"code","lifetime":"once",'
                '"operation":"execute","source":"full GDScript"}. Once requires execute(api, context).')
        if 'persistent' in lifetimes:
            text += (' Persistent native code action envelope: {"mode":"code","lifetime":"persistent",'
                '"operation":"replace","source":"full GDScript"}; operation="clear" retires it. '
                'Persistent requires tick(api, dt), with optional start(api, context), stop(api). '
                'fixed_tick is unsupported; use tick. Persistent callbacks read api.feedback(), an Array '
                'of own-generation result dictionaries with integer seq, and call '
                'api.acknowledge_feedback(last_entry.seq) to drain their separate bounded command-result inbox.')
        text += (' For enabled native code, use api.observe(), api.call_function(name, arguments) '
            'with the published task_api queries/commands, and api.publish(name, content, mime). '
            'Callbacks are synchronous host-managed: no await or unmanaged background callbacks. '
            'Read code_capabilities and own diagnostics; trusted native code is not an OS sandbox. '
            'Full native GDScript is supported, not a reduced policy language.')
    if item.lifecycle.get('decision_gate') is True:
        text += (' Task-managed decision eligibility is enabled. A committed command can start autonomous '
            'world work after a function or once callback returns; no extra wait action or model call is '
            'required while the task is busy. Follow the public task completion rules.')
    if item.lifecycle.get('schema') == SYNC_LIFECYCLE_SCHEMA:
        text += (' The task simulation is frozen while waiting for input and advances its committed '
            'finite work while busy. Model and evaluator wall-clock deadlines still apply.')
    text += (' File/note tools are private memory, not environment actions. Request them with '
        'OpenAI-style JSON {"tool_calls":[{"id":"call-1","type":"function","function":'
        '{"name":"read_note","arguments":"{\\"key\\":\\"plan\\"}"}}]}. '
        'Each batch has 1..8 calls with distinct nonempty string IDs (up to 256 UTF-8 bytes); '
        'IDs must be unique throughout this decision. function.arguments must be a JSON STRING '
        'encoding an object with finite numbers. Use only offered tools/parameters. '
        'Original inputs, actions and media are archived; retrieve only permitted originals. '
        'Historical actions are evidence, not current authority.')
    return text


def _selector(event):
    if any(message.tool_calls or message.role == 'tool' for message in event.messages):
        return 'exchange'
    return 'media' if any(type(part) is ImagePart for message in event.messages
                          for part in message.parts) else 'text'


def _state(template, events):
    events = tuple(events)
    return HistoryState(template.scope, template.target_attempt_id,
        tuple(SelectedSource(event.identity, event.sha256, _selector(event)) for event in events),
        events, template.selector_version)


def _source_ref(event):
    return SourceRef(digest(canonical(event.identity.record())), event.sha256)


def validate_public_action(action, public, *, code_lifetime=None):
    """Public envelope checks only; no task code, gameplay validation or execution."""
    modes = public.get('action_modes') or ['legacy']
    mode = action.get('mode', 'legacy')
    if type(mode) is not str or mode not in modes:
        raise ActionParseError('action_mode_not_allowed', 'Action mode is not in the current public contract.')
    if mode == 'func':
        name, arguments = action.get('name'), action.get('arguments')
        functions = {item.get('name') for item in public.get('task_api', []) if type(item) is dict}
        if type(name) is not str or not name or type(arguments) is not dict or name not in functions:
            raise ActionParseError('invalid_function_envelope', 'Use a currently published function and object arguments.')
    elif mode == 'code':
        capabilities = public.get('code_capabilities') or {}
        lifetime, operation = action.get('lifetime'), action.get('operation')
        if code_lifetime is not None and lifetime != code_lifetime:
            raise ActionParseError('frontend_lifetime_not_allowed', 'Code lifetime differs from the trusted experiment frontend.')
        lifetimes = capabilities.get('lifetimes', ['once', 'persistent'])
        if (type(lifetimes) is not list or lifetime not in lifetimes or
                lifetime == 'once' and operation != 'execute' or
                lifetime == 'persistent' and operation not in ('replace', 'clear') or
                lifetime not in ('once', 'persistent')):
            raise ActionParseError('invalid_code_lifecycle', 'Code lifetime/operation is not publicly supported.')
        if operation != 'clear':
            source = action.get('source')
            maximum = capabilities.get('max_source_bytes', 131072)
            if (type(maximum) is not int or maximum <= 0 or type(source) is not str or
                    not source or len(source.encode('utf-8')) > maximum):
                raise ActionParseError('invalid_code_source', 'Full GDScript source must fit its public byte limit.')
    return action


class ContextHarness(SimpleHarness):
    """Fresh per attempt, shared run ledger/cache explicitly injected.

    Model tools see only the inherited own-role WorkspaceView. Private native
    audit/cache roots must be separate from that workspace and human exports.
    """
    def __init__(self, coordinator, compiler, transport, *, task_id, case_id,
                 profile: NativeContextProfile, history_selection=None,
                 workspace=None, workspace_scope=None, allowed_attempt_ids=None,
                 experience=(), notes_namespace=None, history_media=None, code_lifetime=None):
        if type(compiler) is not NativePurposeCompiler or type(profile) is not NativeContextProfile:
            raise ContextError('explicit native compiler and named profile required')
        if profile.execution_reservation is not None:
            from .context.native_config import enforce_execution_reservation
            enforce_execution_reservation(profile=profile, coordinator=coordinator, transport=transport)
        native = compiler.native_policy
        if (native.profile_name != profile.name or native.evidence_tier != profile.evidence_tier or
                native.effective_profile_declaration != profile.disclosure or
                compiler.policy != profile.context_policy()):
            raise ContextError('compiler differs from the declared native profile')
        budget = coordinator.snapshot()
        if (budget['max_calls'] != profile.run_max_calls or
                budget['per_lane_max_calls'] != profile.per_lane_max_calls or
                budget['max_output_tokens_per_call'] < profile.action_output_reserve):
            raise ContextError('shared native admission owner differs from the declared profile')
        if (coordinator.clock_policy != profile.clock_policy or
                coordinator.completion_timeout > profile.completion_timeout or
                not profile.clock_policy.is_strict and
                coordinator.completion_timeout != profile.completion_timeout):
            raise ContextError('native clock owner differs from the declared profile')
        self.coordinator, self.compiler, self.transport = coordinator, compiler, transport
        if code_lifetime is not None and (type(code_lifetime) is not str or code_lifetime not in ('once', 'persistent')):
            raise ContextError('invalid trusted code frontend lifetime')
        self.code_lifetime = code_lifetime
        self.profile, self.task_id, self.case_id = profile, task_id, case_id
        self.history_selection = history_selection
        self._delta_events = []
        self._pending_feedback = {}
        self._active_session = None
        self.last_context_trace = None
        super().__init__(_NoLegacyModel(), max_tool_rounds=profile.max_tool_rounds,
            workspace=workspace, workspace_scope=workspace_scope,
            allowed_attempt_ids=allowed_attempt_ids, experience=experience,
            notes_namespace=notes_namespace, history_media=history_media)

    def bind_workspace(self, workspace, scope, **kwargs):
        # Public workspace paths only; no private FileWorkspace internals.
        private = self.coordinator.ledger.binding.workspace
        visible_root, audit_root = Path(workspace.root).resolve(), Path(private.root).resolve()
        if (visible_root == audit_root or visible_root in audit_root.parents or
                audit_root in visible_root.parents):
            raise ContextError('model workspace must not expose the private native journal')
        return super().bind_workspace(workspace, scope, **kwargs)

    def bind_history_selection(self, selection):
        if self._agent is not None or self._decision_index:
            raise ContextError('bind selected history before first invocation')
        if type(selection) is not ExperienceSelection:
            raise ContextError('typed selected history sidecar required')
        if self.history_selection is not None and self.history_selection != selection:
            raise ContextError('selected history sidecar cannot be rebound')
        self.history_selection = selection

    def new_decision_invocation(self, timeout):
        if self.profile.execution_reservation is not None:
            from .context.native_config import enforce_execution_reservation
            enforce_execution_reservation(profile=self.profile, coordinator=self.coordinator, transport=self.transport)
        # Preserve legacy outer-budget shortening, but validate the raw input
        # before min/coercion so bool/nonfinite cannot become a valid lease.
        timeout = validated_timeout(timeout, ceiling=self.profile.decision_timeout,
                                    clip_to_ceiling=True)
        return self.coordinator.new_invocation(timeout,
            scope=self._context_scope(), attempt_id=self.workspace_scope.attempt_id)

    async def act_with_invocation(self, item, invocation, *, on_handoff=None):
        return await self._act(item, invocation=invocation, on_handoff=on_handoff)

    def _context_scope(self):
        if self.workspace is None or self.workspace_scope is None:
            raise ContextError('native ContextHarness requires a durable own-role workspace')
        return Scope(self.workspace.run_id, self.workspace.agent_id, self.task_id, self.case_id)

    def _tools(self):
        return tuple(ToolSpec(tool['function']['name'], tool['function']['description'],
            canonical(tool['function']['parameters']).decode('utf-8')) for tool in TOOLS + FILE_TOOLS)

    def _route(self):
        request_id, incarnation = uuid.uuid4().hex, uuid.uuid4().hex
        return dict(request_id=request_id, incarnation=incarnation,
            public_agent_alias=self.workspace.agent_id,
            request_directory=str(self.transport.request_directory(request_id)))

    def _retain_feedback(self, item, archive):
        if archive is None:
            raise ContextError('required feedback needs a trusted archived occurrence')
        for index, value in enumerate(item.feedback):
            # Equal feedback from two observations is two occurrences. Content
            # equality is not a trustworthy lifecycle/acknowledgement identity.
            self._pending_feedback[(archive['record_id'], index)] = copy.deepcopy(value)

    def _protected_feedback(self, item, scope):
        current_archive = self._last_input_archive['record_id']
        return tuple(SourceEvent(EventIdentity(scope, self.workspace_scope.attempt_id,
            f'feedback-{record_id}-{index:06d}', 'required_feedback', index),
            (Message('user', (TextPart('Required own feedback not yet confirmed delivered:\n' +
                                      canonical(value).decode('utf-8')),)),))
            for (record_id, index), value in self._pending_feedback.items() if record_id != current_archive)

    def _produce(self, item):
        from .temporal_history import read_selected_temporal_history
        scope = self._context_scope()
        if type(self.history_selection) is not ExperienceSelection:
            raise ContextError('native history must be selected exactly once before normalization')
        temporal = None
        if self.history_media is not None:
            temporal = read_selected_temporal_history(self.workspace, self.allowed_attempt_ids,
                self.history_media, item.temporal_history, current_images=len(item.images))
        structured = StructuredContextProducer(scope).produce(history=tuple(self.experience),
            selection=self.history_selection, current=item,
            current_record_id=self._last_input_archive['record_id'],
            target_attempt_id=self.workspace_scope.attempt_id,
            allowed_attempt_ids=self.allowed_attempt_ids, temporal=temporal,
            action_contract=action_contract(item, code_lifetime=self.code_lifetime), current_sequence=self._decision_index,
            additional_current_events=self._protected_feedback(item, scope))
        if self._delta_events:
            existing = {event.identity: event for event in structured.raw_history.events}
            additions = []
            for event in self._delta_events:
                prior = existing.get(event.identity)
                if prior is not None and prior.sha256 != event.sha256:
                    raise ContextError('conflicting same-attempt context delta')
                if prior is None:
                    existing[event.identity] = event
                    additions.append(event)
            raw = _state(structured.raw_history, (*structured.raw_history.events, *additions))
            records = tuple((record.identity, json.loads(record.original_json))
                            for record in structured.normalization.records)
            normalized = normalize_history(raw, records)
            structured = replace(structured, raw_history=raw, history=normalized.history,
                                  normalization=normalized)
        return structured

    def _cache_policy(self, scope, structured):
        return CachePolicy(scope, digest(canonical(self.compiler.native_policy.record())),
            digest(canonical({'profile': self.profile.record(),
                'context_policy': self.compiler.policy.record(),
                'current_task_contract': structured.task_contract.sha256,
                'current_action_contract': structured.action_contract.sha256,
                'history_policy': self.history_selection.policy_sha256 if self.history_selection else None,
                'history_media': asdict(self.history_media) if self.history_media is not None else None})),
            evidence_tier=self.profile.evidence_tier)

    def _cached_projection(self, structured, cache_policy):
        raw = structured.raw_history
        sources = tuple(_source_ref(event) for event in raw.events)
        entries = self.coordinator.cache.select(cache_policy, sources, carry=self.profile.carry,
                                               require_contiguous=True)
        order = {source.source_id: index for index, source in enumerate(sources)}
        # Do not move a mixed note across a newly inserted uncovered event. The
        # cache API admits ordered subsets; this projection conservatively uses
        # contiguous ones so model-visible chronological ordering stays exact.
        starts = {entry.sources[0].source_id: entry for entry in entries}
        covered = {source.source_id for entry in entries for source in entry.sources}
        events, closure = [], {}
        for event, source in zip(raw.events, sources):
            entry = starts.get(source.source_id)
            if entry is not None:
                identity = replace(event.identity, record_id='cached-' + entry.candidate_id,
                                   event_kind='model_notes')
                note = SourceEvent(identity, (Message('user', (TextPart(entry.text),)),), 'model_notes')
                events.append(note)
                closure[identity] = entry.sources
            elif source.source_id not in covered:
                events.append(event)
                closure[event.identity] = (source,)
        projected_raw = _state(raw, events)
        included = {event.identity for event in events}
        records = tuple((record.identity, json.loads(record.original_json))
                        for record in structured.normalization.records if record.identity in included)
        bundle = normalize_history(projected_raw, records)
        context = ContextInput(bundle.history, structured.current,
            (structured.task_contract, structured.action_contract), self._tools())
        return context, bundle, sources, closure, entries

    async def _call(self, session, prepared, started_at, *, on_handoff=None,
                    feedback_occurrences=()):
        self._model_await_active = True
        self._model_archive_failed = False
        self.delivery_metrics['provider_calls'] += 1
        try:
            call = await session.execute(prepared, self.transport, started_at=started_at,
                on_handoff=on_handoff)
            self.delivery_metrics['provider_completions'] += 1
            if prepared.purpose in ('action', 'action_tool_followup'):
                # Receipt validity is independent of later action JSON validity.
                for occurrence in feedback_occurrences:
                    self._pending_feedback.pop(occurrence, None)
        finally:
            self._model_await_active = False
        session.check_call(call)
        try:
            parsed = parse_native_response(call.raw, prepared.purpose,
                summary_bounds=self.compiler.policy.summary_output,
                allowed_tools=tuple(tool.name for tool in prepared.envelope.tools))
        except (ContextError, ValueError) as error:
            await self.coordinator.ledger.append('response_validation', call.request_id,
                {'valid': False, 'purpose': prepared.purpose, 'code': 'purpose_output_invalid'},
                check=lambda: session.check_call(call), **session.context(), links=(call.completion_record,))
            if prepared.purpose.startswith('summary_'):
                raise ProviderError('native_summary_output_invalid', isolation_safe=True) from error
            raise ActionParseError('invalid_native_action_response',
                'The completed native action response did not match its declared output contract.') from error
        await self.coordinator.ledger.append('response_validation', call.request_id,
            {'valid': True, 'purpose': prepared.purpose, 'kind': parsed.kind},
            check=lambda: session.check_call(call), **session.context(), links=(call.completion_record,))
        session.check_call(call)
        return call, parsed

    async def _summarize(self, session, plan, source_closure, selected_sources,
                         cache_policy, bundle, inherited_entries, started_at):
        session.preflight_graph(plan.summary_calls)
        tasks = [asyncio.create_task(self._call(session, leaf.request, started_at)) for leaf in plan.leaves]
        try:
            completed = await asyncio.gather(*tasks)
        except BaseException:
            session.retire('summary_sibling_failed')
            for task in tasks:
                if not task.done():
                    task.cancel()
            await asyncio.gather(*tasks, return_exceptions=True)
            raise
        self.delivery_metrics['compression_rounds'] += len(completed)
        notes = tuple(parsed.summary for _, parsed in completed)
        candidates = []
        # A fragment cannot independently claim coverage of its complete source.
        # Reusable children are only whole-event leaves; all others remain
        # durable call artifacts and are covered by the complete root lineage.
        membership = {}
        for index, leaf in enumerate(plan.leaves):
            for identity in {ref.identity for atom in leaf.atoms for ref in atom.references}:
                membership.setdefault(identity, set()).add(index)
        source_order = {source.source_id: index for index, source in enumerate(selected_sources)}
        for index, (leaf, (call, parsed)) in enumerate(zip(plan.leaves, completed)):
            identities = {ref.identity for atom in leaf.atoms for ref in atom.references}
            if any(membership[identity] != {index} for identity in identities):
                continue
            covered = {source.source_id: source for identity in identities for source in source_closure[identity]}
            sources = tuple(sorted(covered.values(), key=lambda source: source_order[source.source_id]))
            children = tuple(entry for entry in inherited_entries
                if {source.source_id for source in entry.sources} <= set(covered))
            candidates.append(session.make_summary_candidate(call, parsed.summary, sources,
                cache_policy, digest(canonical([source.record() for source in selected_sources])),
                bundle.fingerprint, children=children))
        all_calls = tuple(call for call, _ in completed)
        if plan.merge_required:
            start = session.request_started()
            merge = session._materialize_owned_merge(self.compiler, plan, notes)
            root_call, root_parsed = await self._call(session, merge, start)
            self.delivery_metrics['compression_rounds'] += 1
            note = root_parsed.summary
            root = session.make_summary_candidate(root_call, note, selected_sources, cache_policy,
                digest(canonical([source.record() for source in selected_sources])), bundle.fingerprint,
                children=(*candidates, *inherited_entries), lineage=all_calls)
            candidates.append(root)
        else:
            note = notes[0]
            if not candidates:
                candidates.append(session.make_summary_candidate(all_calls[0], note,
                    selected_sources, cache_policy,
                    digest(canonical([source.record() for source in selected_sources])),
                    bundle.fingerprint, children=inherited_entries, lineage=all_calls))
        action_start = session.request_started()
        action = session._finalize_owned_action(self.compiler, plan, note)
        # The compiler remeasures actual notes before this independent data
        # transaction. A later known action-format failure cannot undo it.
        replacement = self.compiler.replacement_history_bytes(note)
        await session.commit_context(tuple(candidates), selected_sources, action_fits=True,
            action_request=action,
            replaced_history_bytes=plan.raw_history_bytes, replacement_history_bytes=replacement)
        return action, action_start, note

    async def _tool_batch(self, session, parsed, working_set, seen):
        calls = parsed.as_completion()['tool_calls']
        prepared = _preflight_tool_calls(calls)
        ids = {call_id for call_id, _, _ in prepared}
        if ids & seen:
            raise ActionParseError('duplicate_tool_call_id', 'Tool IDs must be unique throughout a decision.')
        # Parsing the complete batch, numeric bounds and duplicate IDs precedes
        # every durable intent and side effect; no half-parsed batch can execute.
        seen.update(ids)
        results, archives = [], []
        for typed_call, (call_id, name, args) in zip(parsed.tool_calls, prepared, strict=True):
            await session.audit_tool('intent', call_id, name, typed_call.arguments_json)
            try:
                session.check_fresh()
                result = self._tool(name, args)
            except BaseException:
                await session.audit_tool('result', call_id, name, typed_call.arguments_json,
                    result={'error': 'host_tool_effect_unknown'}, uncertain=True)
                raise
            try:
                record = self._archive('host-tool-result', {'call_id': call_id, 'name': name,
                    'arguments_json': typed_call.arguments_json, 'result': result})
                await session.audit_tool('result', call_id, name, typed_call.arguments_json,
                    result=result, result_ref=record)
            except BaseException:
                # The effect may already exist even if its archive/result fsync
                # did not confirm. Never execute or retry another batch/lane.
                self.coordinator.ledger.block('host_tool_audit_uncertain')
                session.retire('host_tool_audit_uncertain')
                raise
            session.check_fresh()
            archives.append(record['record_id'])
            if isinstance(result, dict) and result.get('type') == 'image' and 'data' in result:
                metadata = dict(result)
                original = base64.b64decode(metadata.pop('data'), validate=True)
                parts = (TextPart(canonical(metadata).decode('utf-8')),
                         ImagePart(original, metadata['mime_type']))
            else:
                parts = (TextPart(canonical(result).decode('utf-8')),)
            results.append(Message('tool', parts, tool_call_id=call_id))
        exchange = ClosedHostToolExchange(session.invocation.decision_id,
            Message('assistant', (), parsed.tool_calls), tuple(results), tuple(archives))
        self.delivery_metrics['tool_rounds'] += 1
        return NativeWorkingSet(working_set.current,
            (*working_set.closed_host_exchanges, exchange), session.invocation.decision_id)

    async def _run_context(self, structured, invocation, *, on_handoff=None, public_action=None):
        session = self.coordinator.begin_decision(structured.current.scope,
            structured.current.attempt_id, invocation)
        self._active_session = session
        policy = self._cache_policy(structured.current.scope, structured)
        context, bundle, sources, closure, inherited = self._cached_projection(structured, policy)
        working = NativeWorkingSet(context.current, decision_id=invocation.decision_id)
        bindings = PinUseBindings((PinUse(structured.task_contract.name, structured.task_contract.sha256,
            'task_rules_evidence'), PinUse(structured.action_contract.name, structured.action_contract.sha256,
            'action_output_contract')))
        current_start = invocation.started
        seen_tools = set()
        feedback_occurrences = tuple(self._pending_feedback)
        final_note = None
        committed_plan = None
        try:
            for round_index in range(self.max_tool_rounds + 1):
                session.check_fresh()
                purpose = 'action' if round_index == 0 else 'action_tool_followup'
                if committed_plan is not None:
                    # Preserve current + exact closed exchanges directly; never
                    # compact a protected host-tool prefix to make it fit.
                    plan = committed_plan
                    request = session._finalize_owned_action(self.compiler, plan, final_note,
                        purpose=purpose, working_set=working, **self._route())
                else:
                    if self.profile.execution_reservation is not None:
                        plan = session._compile_owned_history(self.compiler, context,
                            source_closure=closure, selected_sources=sources, inherited_entries=inherited,
                            cache_policy=policy, working_set=working, bindings=bindings,
                            normalization=bundle, purpose=purpose, **self._route())
                    else:
                        plan = self.compiler.compile(context, working_set=working, bindings=bindings,
                            normalization=bundle, purpose=purpose, **self._route())
                    if type(plan) is NativeRawFit:
                        session.preflight_graph(0)
                        request = plan.request
                    else:
                        request, current_start, final_note = await self._summarize(session, plan,
                            closure, sources, policy, bundle, inherited, current_start)
                        committed_plan = plan
                marker = ((lambda: on_handoff(self._last_input_archive))
                          if round_index == 0 and on_handoff is not None else None)
                call, parsed = await self._call(session, request, current_start, on_handoff=marker,
                    feedback_occurrences=feedback_occurrences)
                if parsed.kind == 'action':
                    session.check_call(call)
                    action = detach_intent(parsed.action)
                    if public_action is not None:
                        validate_public_action(action, public_action, code_lifetime=self.code_lifetime)
                    try:
                        measure_json(action, root_depth=1)
                    except NumericCodecError as error:
                        raise ActionParseError(error.code, 'Action is not representable by the runtime.') from error
                    self._archive('action', action)
                    session.check_call(call)
                    delta = self._record_delta(structured, working, action)
                    trace = {'profile': self.profile.name,
                        'profile_fingerprint': self.profile.fingerprint,
                        'origin': self.coordinator.origin,
                        'configured_evidence_tier': self.profile.evidence_tier,
                        'evidence_tier': (self.profile.evidence_tier if self.coordinator.origin == 'native_subagent'
                                          else 'synthetic_native_test'),
                        'cache_entries_used': len(inherited),
                        'context_committed': committed_plan is not None,
                        'logical_requests': self.coordinator.snapshot()['attempts'],
                        'usage': None, 'semantic_review_status': 'unreviewed',
                        'platform_retained_tier_passed': False}
                    await session.settle_decision('completed', action_sha256=digest(canonical(action)))
                    session.check_return()
                    prior_count = len(self._delta_events)
                    self._delta_events.extend(delta)
                    self.last_context_trace = trace
                    try:
                        session.check_return()
                    except BaseException:
                        del self._delta_events[prior_count:]
                        self.last_context_trace = None
                        raise
                    return action
                if round_index == self.max_tool_rounds:
                    raise BudgetExhausted('tool_round_budget_exhausted')
                # At least the known continuation must be admissible before
                # starting a host effect; another lane can still win the atomic
                # later admission, so this is not a reservation or free call.
                session.preflight_graph(0)
                current_start = session.request_started()
                working = await self._tool_batch(session, parsed, working, seen_tools)
            raise BudgetExhausted('tool_round_budget_exhausted')
        except BaseException as error:
            if isinstance(error, ActionParseError):
                # This is a known completed output failure, not unknown transport
                # or a partial host effect. Retain this decision's exact current
                # and fully closed exchanges for a later evaluator error repair.
                self._delta_events.extend(self._record_delta(structured, working,
                    error={'code': error.code, 'phase': error.phase, 'message': error.message}))
            if isinstance(error, asyncio.CancelledError):
                self._late_model_response_discarded = True
                session.retire('cancelled')
            try:
                if not session.finished:
                    await session.settle_decision('cancelled' if isinstance(error, asyncio.CancelledError)
                        else 'failed', failure_code=getattr(error, 'code', type(error).__name__))
            except BaseException:
                # An uncertain final audit is global, never lane-local success.
                self.coordinator.ledger.block('decision_settlement_uncertain')
            raise
        finally:
            self._active_session = None

    def _record_delta(self, structured, working, action=None, *, error=None):
        delta = list(structured.current.events)
        for index, exchange in enumerate(working.closed_host_exchanges):
            delta.append(SourceEvent(EventIdentity(structured.current.scope,
                structured.current.attempt_id, f'closed-{self._decision_index:012d}-{index:04d}',
                'closed_host_exchange', self._decision_index), exchange.messages))
        if action is not None:
            delta.append(SourceEvent(EventIdentity(structured.current.scope,
                structured.current.attempt_id, f'action-{self._decision_index:012d}',
                'selected_action', self._decision_index),
                (Message('assistant', (TextPart(canonical({'action': action}).decode('utf-8')),)),)))
        if error is not None:
            delta.append(SourceEvent(EventIdentity(structured.current.scope,
                structured.current.attempt_id, f'action-error-{self._decision_index:012d}',
                'known_action_format_error', self._decision_index),
                (Message('user', (TextPart(canonical({'known_action_format_error': error}).decode('utf-8')),)),)))
        return tuple(delta)

    async def _act(self, item: AgentInput, *, on_handoff=None, invocation=None):
        if self.profile.execution_reservation is not None:
            from .context.native_config import enforce_execution_reservation
            enforce_execution_reservation(profile=self.profile, coordinator=self.coordinator, transport=self.transport)
        elif not self.profile.clock_policy.is_strict:
            raise ContextError('functional clock profile is immutable-replay-only; no gameplay entry')
        invocation = invocation or self.new_decision_invocation(self.profile.decision_timeout)
        async with self._lock:
            if (type(item) is not AgentInput or item.agent != self._context_scope().agent_id or
                    self._agent is not None and self._agent != item.agent):
                raise ContextError('native input owner mismatch')
            self._agent = item.agent
            self._decision_index += 1
            self.delivery_metrics['harness_decisions'] += 1
            self._late_model_response_discarded = False
            self._last_input_archive = None
            self._last_input_archive = self._archive('input', asdict(item), images=item.images)
            self._begin_workspace()
            self._retain_feedback(item, self._last_input_archive)
            try:
                structured = self._produce(item)
                return await self._run_context(structured, invocation, on_handoff=on_handoff,
                    public_action={'action_modes': item.action_modes, 'task_api': item.task_api,
                                   'code_capabilities': item.code_capabilities})
            except CapacityError as error:
                raise RequestCapacityError(code=error.code) from error
            except NativeExecutionError as error:
                raise ProviderError(error.code, isolation_safe=False) from error

    async def replay_failed_fixture(self, path, *, invocation=None):
        """Immutable 90+1 replay through the same compiler/coordinator/action loop.

        This method has no Arena, view, reset, report_error or submit argument.
        The returned action is data only; source code is never executed.
        """
        from .workspace import RecordSnapshot
        if self.profile.name not in REPLAY_PROFILE_NAMES:
            raise ContextError('immutable replay requires an explicit no-game replay profile')
        invocation = invocation or self.new_decision_invocation(self.profile.decision_timeout)
        async with self._lock:
            scope = self._context_scope()
            structured = load_failed_fixture(path, scope=scope)
            if self.workspace_scope.attempt_id != structured.current.attempt_id:
                raise ContextError('replay workspace attempt differs from immutable fixture')
            raw = Path(path).read_bytes()
            if digest(raw) != FAILED_FIXTURE_SHA256:
                raise ContextError('immutable fixture changed while reading')
            self._agent = scope.agent_id
            self._decision_index += 1
            self.delivery_metrics['harness_decisions'] += 1
            self.history_selection = structured.selection
            self._last_input_archive = self.workspace.publish(RecordSnapshot('fixture-' + uuid.uuid4().hex,
                (('original-request.json', raw),)), self.workspace_scope)
            self._begin_workspace()
            # This exact JSON part is fixed by the fixture's positional mapping
            # and original byte SHA; no generic caption/prose ownership parser.
            public = json.loads(structured.current.events[0].messages[0].parts[0].text)
            action = await self._run_context(structured, invocation, public_action=public)
            if digest(Path(path).read_bytes()) != FAILED_FIXTURE_SHA256:
                raise ContextError('immutable fixture changed during replay')
            if self.coordinator.now() >= invocation.deadline or asyncio.current_task().cancelling():
                raise ProviderError('decision_deadline', isolation_safe=True)
            return action

    async def on_observation(self, item):
        result = await super().on_observation(item)
        if result:
            self._retain_feedback(item, self._last_observation_archive)
        return result
