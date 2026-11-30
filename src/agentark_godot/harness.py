"""Private agent conversations with injectable models; no environment authority."""
from __future__ import annotations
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
from .providers import BudgetExhausted, ProviderError
from .lifecycle import public_lifecycle, SYNC_LIFECYCLE_SCHEMA, NATIVE_LIFECYCLE_SCHEMA
from .runtime_json import contains_nul, NUL_ERROR_CODE, NUL_ERROR_MESSAGE, archive_model_value
from .numeric_json import measure, parse_json, NumericCodecError
from .commentary import detach_intent


_DELIVERY_HANDOFF = ContextVar('agentark_delivery_handoff', default=None)

# Public, task-independent contract of the supported native host. Keep the same
# wording available to ordinary requests and narrowly scoped authored repairs.
NATIVE_STOP_CONTRACT = (
    'stop(api) is optional local-state cleanup only. All task capabilities are '
    'already revoked before stop is invoked. Do not call task functions, observe, '
    'publish, read feedback, or acknowledge feedback inside stop. A revoked '
    'call_function attempt during stop is a fatal cleanup error. Omit stop or use '
    'a no-op body when no local cleanup is needed. This does not grant access '
    'outside synchronous host-managed callbacks.'
)


class Model(Protocol):
    async def complete(self, messages: list[dict], tools: list[dict]) -> dict: ...


@dataclass(frozen=True)
class AgentInput:
    agent: str
    prompt: str
    action_schema: dict
    observation: dict
    images: dict
    feedback: list[dict]
    terminated: bool
    truncated: bool
    reason: str
    task_api: list[dict] = field(default_factory=list)
    action_modes: list[str] = field(default_factory=list)
    code_capabilities: dict = field(default_factory=dict)
    lifecycle: dict = field(default_factory=dict)
    own_history: dict = field(default_factory=dict)
    temporal_history: dict = field(default_factory=dict)


def _public_code_capabilities(value):
    if not isinstance(value, dict):
        return {}
    result = {}
    for key in ('native_gdscript_trusted', 'os_sandbox'):
        if type(value.get(key)) is bool:
            result[key] = value[key]
    for key in ('structured_diagnostics', 'reason', 'callback_contract'):
        if isinstance(value.get(key), str) and len(value[key]) <= 256:
            result[key] = value[key]
    for key in ('max_source_bytes', 'max_generations_per_worker'):
        if type(value.get(key)) is int and 0 <= value[key] <= 10000000:
            result[key] = value[key]
    if 'lifetimes' in value:
        # Preserve explicit invalid/empty metadata as unsupported, rather than
        # dropping the field and activating legacy missing-metadata guidance.
        result['lifetimes'] = ([x for x in ('once', 'persistent') if x in value['lifetimes']]
                               if isinstance(value['lifetimes'], list) else [])
    abi = value.get('abi')
    if isinstance(abi, dict):
        public_abi = {}
        for key in ('base', 'api_parameter', 'observation_parameter', 'dt_parameter',
                    'once_required', 'persistent_required', 'constructors', 'return_values'):
            if isinstance(abi.get(key), str) and len(abi[key]) <= 512:
                public_abi[key] = abi[key]
        optional = abi.get('persistent_optional')
        if isinstance(optional, list) and len(optional) <= 8 and all(isinstance(x, str) and len(x) <= 256 for x in optional):
            public_abi['persistent_optional'] = list(optional)
        if ('stop(api)' in public_abi.get('persistent_optional', []) and
                value.get('callback_contract') == 'synchronous_host_managed'):
            public_abi['stop_api_access'] = 'revoked_before_callback; local_state_cleanup_only'
        if public_abi:
            result['abi'] = public_abi
    return result


def _project_feedback(entry, agent):
    owner = entry.get('owner', {})
    if isinstance(owner, dict) and owner.get('agent', agent) != agent:
        return None
    allowed = ('action_id', 'status', 'effective_tick', 'reason', 'schema', 'phase', 'code',
               'message', 'line', 'column', 'source_path', 'fact_scope', 'recoverable', 'cleanup_confirmed',
               'decision_consumed', 'wire_action_attempt_created', 'backend_invoked',
               'outer_decision_consumed', 'local_call_admitted', 'boundary_committed',
               'task_opportunity_consumed', 'world_advanced', 'applied', 'user_code_may_have_run',
               'call_index', 'name', 'result', 'cleanup_required',
               'failed_callback_commands_applied', 'native_side_effects_unknown')
    projected = {key: copy.deepcopy(entry[key]) for key in allowed if key in entry}
    if isinstance(owner, dict) and owner:
        projected['owner'] = {key: copy.deepcopy(owner[key]) for key in
            ('agent', 'action_id', 'source_hash', 'generation', 'attempt', 'submitted_tick') if key in owner}
    if type(entry.get('repair_decision')) is bool:
        projected['repair_decision'] = entry['repair_decision']
    return projected


def project_input(observation: dict, *, prompt: str, schema: dict, own_history=None,
                  notice_references=None, temporal_history=None) -> AgentInput:
    """The ONE allowlisted evaluator-to-harness projection. Never takes journal/config.

    Task.observe is trusted to filter role secrets; renderer consumes only its
    returned snapshot. Fresh action authority, seed, config and engine logs are not passed.
    Own settled-action correlation IDs remain intentionally visible in feedback.
    """
    if temporal_history:
        from .temporal import validate_temporal_history
        validate_temporal_history(temporal_history)
    feedback = []
    for entry in observation.get('feedback', []):
        if entry.get('schema') == 'agentark.notice_history_reference/0.1':
            resolved = (notice_references or {}).get(entry.get('notice_seq'))
            if type(resolved) is not dict or resolved.get('status') != 'committed':
                raise ValueError('Owned notice history must be durably resolved before projection')
            feedback.append(copy.deepcopy(resolved))
            if 'diagnostic' in resolved:
                diagnostic = _project_feedback(resolved['diagnostic'], observation['agent'])
                if diagnostic is None:
                    raise ValueError('Owned notice diagnostic has a foreign owner')
                feedback[-1]['diagnostic'] = diagnostic
            elif entry.get('diagnostic'):
                raise ValueError('Owned notice diagnostic was not authenticated by its resolver')
            if 'diagnostic_fields_omitted' in resolved:
                feedback[-1]['diagnostic_fields_omitted'] = copy.deepcopy(resolved['diagnostic_fields_omitted'])
            continue
        projected = _project_feedback(entry, observation['agent'])
        if projected is not None:
            feedback.append(projected)
    return AgentInput(agent=observation['agent'],prompt=prompt,action_schema=copy.deepcopy(schema),
                      observation=copy.deepcopy(observation['observation']),
                      images=copy.deepcopy(observation.get('images',{})),feedback=feedback,
                      terminated=observation['terminated'],truncated=observation['truncated'],
                      reason=observation['reason'], task_api=copy.deepcopy(observation.get('task_api', [])),
                      action_modes=[mode for mode in ('legacy', 'func', 'code')
                                    if mode in observation.get('action_modes', [])],
                      code_capabilities=_public_code_capabilities(observation.get('code_capabilities', {})),
                      lifecycle=public_lifecycle(observation.get('lifecycle', {})),
                      # Supplied only by the trusted committed-history adapter,
                      # never copied from an untrusted observation envelope.
                      own_history=copy.deepcopy(own_history or {}),
                      temporal_history=copy.deepcopy(temporal_history or {}))


TOOLS = [{'type':'function','function':{'name':'write_note','description':'Store a private note for this run.',
          'parameters':{'type':'object','properties':{'key':{'type':'string'},'value':{'type':'string'}},'required':['key','value'],'additionalProperties':False}}},
         {'type':'function','function':{'name':'read_note','description':'Read your own note.',
          'parameters':{'type':'object','properties':{'key':{'type':'string'}},'required':['key'],'additionalProperties':False}}}]


def _file_tool(name, description, properties, required=()):
    return {'type': 'function', 'function': {'name': name, 'description': description,
            'parameters': {'type': 'object', 'properties': properties,
                           'required': list(required), 'additionalProperties': False}}}


FILE_TOOLS = [
    _file_tool('list_files', 'List your permitted immutable records and durable notes.',
               {'path': {'type': 'string'}, 'offset': {'type': 'integer', 'minimum': 0}, 'limit': {'type': 'integer', 'minimum': 1, 'maximum': 100}}),
    _file_tool('read_file', 'Read UTF-8; start_line is 1-based, max_lines 1..200, start_column 0-based. Resume with returned next_line/next_column.',
               {'path': {'type': 'string'}, 'start_line': {'type': 'integer', 'minimum': 1},
                'max_lines': {'type': 'integer', 'minimum': 1, 'maximum': 200}, 'start_column': {'type': 'integer', 'minimum': 0}}, ('path',)),
    _file_tool('view_image', 'Retrieve original image pixels from your permitted archive.',
               {'path': {'type': 'string'}}, ('path',)),
]


ARCHIVED_FRAMES_TOOL = _file_tool(
    'view_frames',
    'Preview authorized archived camera frames by inclusive simulation tick range. '
    'Use the index path from temporal_history.sections or list_files. '
    'A contact sheet shows sampled motion; use frames to inspect original pixels.',
    {'index_path': {'type': 'string'},
     'start_tick': {'type': 'integer', 'minimum': 0},
     'end_tick': {'type': 'integer', 'minimum': 0},
     'samples': {'type': 'integer', 'minimum': 1, 'maximum': 12},
     'format': {'type': 'string', 'enum': ['contact_sheet', 'frames']}},
    ('index_path',),
)


def _project_tool_media(name, result, retrieved_images, retrieved_frames):
    if not isinstance(result, dict):
        return result
    if name == 'view_frames' and 'images' in result:
        metadata = {**result, 'images': []}
        for image in result['images']:
            descriptor = dict(image)
            encoded = descriptor.pop('data')
            metadata['images'].append(descriptor)
            retrieved_frames.append({'type': 'image_url', 'image_url': {
                'url': 'data:' + descriptor['mime_type'] + ';base64,' + encoded}})
        return metadata
    if result.get('type') == 'image' and 'data' in result:
        metadata = dict(result)
        encoded = metadata.pop('data')
        retrieved_images.append({'type': 'image_url', 'image_url': {
            'url': 'data:' + metadata['mime_type'] + ';base64,' + encoded}})
        return metadata
    return result


def _append_tool_media(messages, retrieved_images, retrieved_frames):
    if retrieved_images:
        messages.append({'role': 'user', 'content': [
            {'type': 'text', 'text': 'Original own-role archive images requested by view_image.'}, *retrieved_images]})
    if retrieved_frames:
        messages.append({'role': 'user', 'content': [
            {'type': 'text', 'text': 'Own-role archived frame images requested by view_frames, in tool-result order.'},
            *retrieved_frames]})


def _preflight_tool_calls(calls):
    """Validate the whole batch before tools or conversational state can change.

    This checks the generic call envelope, not individual tools' argument schemas.
    Unknown tools and semantic argument errors still produce ordinary tool results.
    """
    from .errors import ActionParseError
    def finite_number(text):
        value = float(text)
        if not math.isfinite(value):
            raise ValueError('Arguments must contain only finite numbers')
        return value

    prepared = []
    ids = set()
    for call in calls:
        try:
            if not isinstance(call, dict):
                raise ValueError('Call must be an object')
            call_id = call.get('id')
            if (not isinstance(call_id, str) or not 1 <= len(call_id) <= 256
                    or call_id in ids or call.get('type', 'function') != 'function'):
                raise ValueError('Invalid tool call identity or type')
            function = call.get('function')
            if (not isinstance(function, dict) or not isinstance(function.get('name'), str)
                    or not isinstance(function.get('arguments'), str)):
                raise ValueError('Invalid function envelope')
            args = parse_json(function['arguments'])
            if not isinstance(args, dict):
                raise ValueError('Arguments must decode to an object')
        except (ValueError, TypeError, RecursionError) as exc:
            raise ActionParseError('invalid_tool_call', 'Malformed tool call') from exc
        ids.add(call_id)
        prepared.append((call_id, function['name'], args))
    return prepared


def archive_value(workspace, scope, name, value, *, images=None):
    """Publish exact own-role JSON and original media before any working mutation.

    This helper accepts only already projected values, never Arena or its journal.
    A failed archive is an error, not permission to silently compact originals.
    """
    from .workspace import RecordSnapshot
    files = [(name + '.json', json.dumps(value, ensure_ascii=False, allow_nan=False,
                                       indent=2).encode('utf-8'))]
    media = []
    for index, (image_name, frame) in enumerate((images or {}).items()):
        suffix = {'image/png': 'png', 'image/jpeg': 'jpg', 'image/webp': 'webp', 'image/gif': 'gif'}.get(frame['mime'], 'bin')
        path = f'images/{index:04d}.{suffix}'
        decoded = base64.b64decode(frame['data'], validate=True)
        files.append((path, decoded))
        media.append({'name': image_name, 'path': path, 'mime': frame['mime'],
                      'bytes': len(decoded), 'sha256': hashlib.sha256(decoded).hexdigest()})
    if media:
        files.append(('images/index.json', json.dumps(media, ensure_ascii=False, indent=2).encode('utf-8')))
    if name == 'action' and isinstance(value, dict) and value.get('mode') == 'code' and isinstance(value.get('source'), str):
        files.append(('source.gd', value['source'].encode('utf-8')))
    return workspace.publish(RecordSnapshot('h-' + uuid.uuid4().hex, tuple(files)), scope)


class SimpleHarness:
    """Independent bounded memory/tools for one agent and one run.

    Models return {'action': {...}} or OpenAI-style tool_calls. The optional
    compressor sees ONLY this agent's old messages and must return a plain string.
    No automatic extra model calls: supplied compressor invocation is explicit.
    """
    def __init__(self, model: Model, *, max_history_chars=24000, max_tool_rounds=4,
                 compressor: Callable[[list[dict]], Awaitable[str]] | None = None,
                 workspace=None, workspace_scope=None, allowed_attempt_ids=None,
                 experience=(), notes_namespace=None, history_media=None):
        if type(max_history_chars) is not int or not 1 <= max_history_chars <= 1000000:
            raise ValueError('max_history_chars must be 1..1000000')
        if type(max_tool_rounds) is not int or not 0 <= max_tool_rounds <= 64:
            raise ValueError('max_tool_rounds must be 0..64')
        if compressor is not None and not callable(compressor):
            raise ValueError('compressor must be callable')
        from .temporal_history import HistoryMediaPolicy
        if history_media is not None and not isinstance(history_media, HistoryMediaPolicy):
            raise ValueError('history_media must be a HistoryMediaPolicy')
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
        if getattr(self.model, 'completion_provenance_mode', None) == 'per_completion':
            self.delivery_metrics.update(new_model_inference=None,
                provider_kind=getattr(self.model,'provider_kind','mixed_provider'),
                reused_authored_completions=0,new_inference_completions=0)
        elif getattr(self.model, 'new_model_inference', None) is False:
            self.delivery_metrics.update(new_model_inference=False,
                provider_kind=getattr(self.model,'provider_kind','saved_completion'),
                reused_authored_completions=0)
        self.experience = []
        if (workspace is None) != (workspace_scope is None):
            raise ValueError('workspace and workspace_scope must be supplied together')
        if workspace is not None:
            self.bind_workspace(workspace, workspace_scope,
                                allowed_attempt_ids=allowed_attempt_ids,
                                experience=experience, notes_namespace=notes_namespace)
        elif experience:
            raise ValueError('Experience requires a durable workspace')

    def bind_workspace(self, workspace, scope, *, allowed_attempt_ids=None,
                       experience=(), notes_namespace=None, history_media=None):
        """Bind before first use; a fresh strategy never inherits action authority."""
        if self._agent is not None or self.messages or getattr(self, '_evaluation_used', False):
            raise ValueError('Bind a fresh harness before evaluation')
        if workspace.run_id != scope.run_id or workspace.agent_id != scope.agent_id:
            raise ValueError('Workspace scope does not match its owner')
        validate_binding = getattr(self.model, 'validate_workspace_binding', None)
        if callable(validate_binding):
            validate_binding(scope)
        if self.workspace is not None and (self.workspace is not workspace or self.workspace_scope != scope):
            raise ValueError('A harness workspace cannot be rebound')
        if history_media is not None:
            from .temporal_history import HistoryMediaPolicy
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
        from .providers import RequestCapacityError
        if type(data) is not bytes:
            raise TypeError('Prepared model body must be immutable bytes')
        if self.workspace is None:
            return None
        limits = self.workspace.limits
        if len(data) > min(limits.max_record_file_bytes, 16 * 1024 * 1024) or len(data) > min(limits.max_record_bytes, 32 * 1024 * 1024):
            raise RequestCapacityError(code='archive_request_capacity')
        from .workspace import RecordSnapshot
        scope = replace(self.workspace_scope, decision_id=f'decision-{self._decision_index:06d}')
        return self.workspace.publish(RecordSnapshot('h-' + uuid.uuid4().hex,
            (('model-request.json', data),)), scope)

    def _begin_workspace(self):
        if self.workspace is not None:
            self._workspace_view = self.workspace.begin(allowed_attempt_ids=self.allowed_attempt_ids,
                                                       notes_namespace=self.notes_namespace)

    def _offered_tools(self, item):
        from .temporal_history import INDEXED_FILES_SCHEMA
        policy = self.history_media
        self._frame_tool_available = bool(
            self.workspace is not None and policy is not None
            and policy.schema == INDEXED_FILES_SCHEMA and policy.delivery == 'files'
            and item.temporal_history and item.temporal_history.get('sections'))
        if self.workspace is None:
            return TOOLS
        tools = TOOLS + FILE_TOOLS
        return tools + [ARCHIVED_FRAMES_TOOL] if self._frame_tool_available else tools

    def _workspace_tool(self, name, args):
        from .workspace import WorkspaceError
        view = self._workspace_view
        if view is None:
            return {'error': 'workspace_not_started'}
        try:
            if name == 'write_note' and set(args) == {'key', 'value'}:
                return view.write_note(args['key'], args['value'])
            if name == 'read_note' and set(args) == {'key'}:
                if not isinstance(args['key'], str):
                    return {'error': 'invalid_key'}
                return view.read_file('notes/' + args['key'])
            if name == 'view_frames':
                if not getattr(self, '_frame_tool_available', False):
                    return {'error': 'unknown_tool'}
                if 'index_path' not in args or set(args) - {'index_path', 'start_tick', 'end_tick', 'samples', 'format'}:
                    return {'error': 'invalid_arguments'}
                return view.view_frames(**args)
            allowed = {'list_files': {'path', 'offset', 'limit'},
                       'read_file': {'path', 'start_line', 'max_lines', 'start_column'},
                       'view_image': {'path'}}
            if name not in allowed or set(args) - allowed[name]:
                return {'error': 'unknown_tool'}
            if name != 'list_files' and 'path' not in args:
                return {'error': 'invalid_arguments'}
            result = getattr(view, name)(**args)
            if (name == 'read_file' and isinstance(result, dict) and
                    result.get('provenance', {}).get('source') == 'own_history' and
                    '/events/' in result.get('path', '')):
                # A successful quota-bound body PAGE read, not proof that a
                # whole body was read or understood. Reference handoff is counted
                # independently by the evaluator.
                self.delivery_metrics['history_body_read_calls'] += 1
            return result
        except WorkspaceError as exc:
            return {'error': exc.code}
        except (TypeError, ValueError):
            return {'error': 'invalid_arguments'}

    def _tool(self,name,args):
        if not isinstance(args,dict):
            return {'error':'invalid_arguments'}
        if self.workspace is not None:
            return self._workspace_tool(name, args)
        key=args.get('key')
        if not isinstance(key,str) or not key or len(key)>100:
            return {'error':'invalid_key'}
        if name=='write_note' and set(args)=={'key','value'}:
            value=args['value']
            if not isinstance(value,str) or len(value)>4000 or (key not in self.notes and len(self.notes)>=32):
                return {'error':'note_limit'}
            self.notes[key]=value
            return {'stored':key}
        if name=='read_note' and set(args)=={'key'}:
            return {'value':self.notes.get(key)}
        return {'error':'unknown_tool'}

    async def act(self, item: AgentInput) -> dict:
        marker = _DELIVERY_HANDOFF.get()
        return await self._act(item, on_handoff=marker[1] if marker is not None and marker[0] is self else None)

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
                        'Read code_capabilities and own diagnostics; trusted native code is not an OS sandbox. ' + NATIVE_STOP_CONTRACT)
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
                    self.messages.append({'role': 'user', 'content': 'Permitted same-agent prior attempts: ' +
                                          json.dumps(self.experience, ensure_ascii=False, allow_nan=False)})
            current = {'observation': item.observation, 'feedback': item.feedback}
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
            from .temporal_history import hydrate_history
            required_media = self.history_media is not None and self.history_media.delivery == 'ordered_images'
            if required_media and self.workspace is None:
                raise ProviderError('history_media_workspace_required')
            historical = hydrate_history(self.workspace, self.allowed_attempt_ids, self.history_media,
                item.temporal_history, current_images=len(item.images)) if required_media else []
            text=json.dumps(current,ensure_ascii=False)
            parts=[*historical, {'type':'text','text':text}]
            for frame in item.images.values():
                parts.append({'type':'image_url','image_url':{'url':'data:'+frame['mime']+';base64,'+frame['data']}})
            # Prior images are removed before retaining history to bound memory.
            for msg in self.messages:
                if isinstance(msg.get('content'),list):
                    msg['content']=[p for p in msg['content'] if p.get('type')=='text']
            if not initial_request and len(self.messages)>1 and len(json.dumps(self.messages))>self.max_history_chars:
                old=self.messages[1:]
                if self.compressor:
                    self.delivery_metrics['compression_rounds'] += 1
                summary=await self.compressor(copy.deepcopy(old)) if self.compressor else 'Earlier interaction omitted; your private notes remain available.'
                if not isinstance(summary,str):
                    raise ValueError('Compressor must return text')
                self.messages=[self.messages[0],{'role':'user','content':'Prior context summary: '+summary[:self.max_history_chars//2]}]
            self.messages.append({'role':'user','content':parts})
            offered_tools = self._offered_tools(item)
            for round_index in range(self.max_tool_rounds+1):
                request = {'messages': copy.deepcopy(self.messages), 'tools': copy.deepcopy(offered_tools)}
                prepare = getattr(self.model, 'prepare_request', None)
                prepared = None
                if callable(prepare):
                    prepared = prepare(request['messages'], request['tools'], required_media=required_media)
                    if self.history_media is not None and (prepared.byte_length > self.history_media.max_request_bytes or
                            prepared.media_count > self.history_media.max_total_images):
                        from .temporal_history import _capacity
                        raise _capacity()
                    self._archive_request(prepared.serialized_body)
                elif required_media:
                    from .providers import RequestCapacityError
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
                    self.delivery_metrics['provider_calls'] += 1
                    if round_index == 0 and on_handoff is not None:
                        # No await between marking and entering the interface.
                        on_handoff(self._last_input_archive)
                    if prepared is not None:
                        response = await self.model.complete_prepared(prepared,
                            archive_callback=archive_original if self.workspace is not None else None)
                    elif self.workspace is not None and callable(archived_completion):
                        response = await archived_completion(request['messages'], request['tools'],
                            archive_original)
                    else:
                        response = await self.model.complete(request['messages'], request['tools'])
                    self.delivery_metrics['provider_completions'] += 1
                    if getattr(self.model,'completion_provenance_mode',None)=='per_completion':
                        provenance=getattr(self.model,'last_completion_provenance',None)
                        if (type(provenance) is not dict or
                                type(provenance.get('new_model_inference')) is not bool):
                            raise ProviderError('completion_provenance_missing')
                        key=('new_inference_completions' if provenance['new_model_inference']
                             else 'reused_authored_completions')
                        self.delivery_metrics[key] += 1
                    elif self.delivery_metrics.get('new_model_inference') is False:
                        self.delivery_metrics['reused_authored_completions'] += 1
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
                from .errors import ActionParseError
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
                    restore=getattr(self.model,'take_restored_context',None)
                    restored=restore(request['messages'],request['tools']) if callable(restore) else None
                    if restored is not None:
                        if (type(restored) is not dict or type(restored.get('messages')) is not list or
                                not isinstance(restored.get('notice'),str)):
                            raise ProviderError('invalid_restored_model_context')
                        try:
                            self._archive('restored-model-context',restored)
                            self.messages=copy.deepcopy(restored['messages'])
                            self.model.finish_restored_context(restored)
                        except BaseException:
                            reject=getattr(self.model,'reject_restored_context',None)
                            if callable(reject):reject()
                            raise
                    self.messages.append({'role':'assistant','content':json.dumps(response, ensure_ascii=False)})
                    if restored is not None:
                        self.messages.append({'role':'user','content':restored['notice']})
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
                self.messages.append({'role':'assistant','content':None,'tool_calls':copy.deepcopy(calls)})
                retrieved_images = []
                retrieved_frames = []
                for call_id, name, args in prepared:
                    result = _project_tool_media(name, self._tool(name,args), retrieved_images, retrieved_frames)
                    self.messages.append({'role':'tool','tool_call_id':call_id,
                                          'content':json.dumps(result, ensure_ascii=False, separators=(',', ':'))})
                _append_tool_media(self.messages, retrieved_images, retrieved_frames)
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
from .providers import BudgetedChatModel as ChatCompletionsModel


class CallableHarness:
    def __init__(self, policy):
        self.policy=policy
        self.final_input=None

    async def act(self, item):
        result=self.policy(item)
        return await result if hasattr(result,'__await__') else result

    async def on_end(self,item):
        self.final_input=item
