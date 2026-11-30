"""Optional SDK/CLI transports. No imports, credentials or model calls at import time.

Both reuse the existing one-use request and shared-budget contract. SDK-prepared
bytes describe semantic arguments, NOT the SDK's eventual HTTP serialization.
"""
from __future__ import annotations

import asyncio
import base64
import copy
import inspect
import json
import os
from pathlib import Path
import re
import shutil
import signal
from contextlib import nullcontext
from contextvars import ContextVar
import tempfile
import uuid

from .errors import ActionParseError
from .providers import (BudgetedChatModel, RequestBudget, ProviderError,
    PreparedModelRequest, _json, _usage_tokens, _endpoint,
    MAX_REQUEST_BYTES, serialize_model_request)


class _AdaptedChatModel(BudgetedChatModel):
    """Shared admission, redacted failure, archive-before-parse and no reissue."""
    async def complete_prepared(self, prepared, archive_callback=None):
        if self._closed:
            raise ProviderError('provider_closed')
        if archive_callback is not None and not callable(archive_callback):
            raise ValueError('archive_callback must be callable')
        if (type(prepared) is not PreparedModelRequest or
            prepared._owner is not self._preflight_owner or
            self._prepared_requests.get(prepared._token) is not prepared):
            raise ProviderError('invalid_prepared_request')
        # Resolve optional dependencies before charging a known-unsent call.
        self._precheck()
        del self._prepared_requests[prepared._token]
        number = await self.budget.reserve(agent=self.agent)
        usage = None
        try:
            async with asyncio.timeout(self.timeout):
                data = await self._exchange(_json(prepared.serialized_body))
                if hasattr(data, 'model_dump'):
                    data = data.model_dump(mode='json', exclude_none=True)
                # Bound the detached normalized response, not SDK allocations/network.
                blob = serialize_model_request(data, max_bytes=self.max_response_bytes)
                data = _json(blob, max_bytes=self.max_response_bytes)
                if not isinstance(data, dict):
                    raise ProviderError('invalid_response')
                candidate = data.get('usage')
                if candidate is not None:
                    _usage_tokens(candidate)
                usage = candidate
                choices = data.get('choices')
                if archive_callback is not None and isinstance(choices, list) and len(choices) == 1 and isinstance(choices[0], dict):
                    message = choices[0].get('message')
                    if isinstance(message, dict):
                        original = {'message': {k: copy.deepcopy(message[k]) for k in
                            ('role', 'content', 'tool_calls', 'refusal') if k in message},
                            'finish_reason': copy.deepcopy(choices[0].get('finish_reason'))}
                        if 'native_trace' in data:
                            original['native_trace'] = copy.deepcopy(data['native_trace'])
                        try:
                            written = archive_callback(original)
                            if inspect.isawaitable(written):
                                await written
                        except asyncio.CancelledError:
                            raise
                        except Exception:
                            raise ProviderError('archive_write_failed') from None
                result = self._parse(data, prepared._allowed_tools)
            await self.budget.settle(number, status='completed', usage=usage)
            return result
        except asyncio.CancelledError:
            await self.budget.settle(number, status='cancelled', usage=usage, uncertain=True, code='cancelled')
            raise
        except Exception as exc:
            code = exc.code if isinstance(exc, (ProviderError, ActionParseError)) else (
                'provider_timeout' if isinstance(exc, TimeoutError) else 'transport_failure')
            await self.budget.settle(number, status='failed', usage=usage,
                                     uncertain=usage is None, code=code)
            if isinstance(exc, ActionParseError):
                raise
            raise ProviderError(code, isolation_safe=code in (
                'provider_timeout', 'invalid_response', 'invalid_response_json',
                'incomplete_completion', 'refused_completion')) from None

    def _precheck(self):
        pass


class LiteLLMModel(_AdaptedChatModel):
    """Explicit provider-qualified LiteLLM Chat SDK adapter (not Router).

    No fallback or automatic retry requested. SDK telemetry/callback/global
    settings belong to the installing application: use a clean process for
    untrusted integrations. max_response_bytes is a post-SDK bound, not a wire
    allocation bound. Existing BudgetedChatModel remains the bounded HTTP option.
    """
    def __init__(self, *, model, budget, api_key=None, base_url=None,
                 timeout=60, agent=None, completion=None, max_response_bytes=2*1024*1024,
                 output_token_parameter='max_completion_tokens', reasoning_effort=None):
        if (not isinstance(model, str) or '/' not in model or
            any(not p for p in model.split('/')) or any(c.isspace() for c in model)):
            raise ValueError('LiteLLM model must be provider-qualified')
        if api_key is not None and not isinstance(api_key, str):
            raise ValueError('Invalid provider credential')
        if reasoning_effort is not None and reasoning_effort not in ('none', 'minimal', 'low', 'medium', 'high', 'xhigh', 'max', 'ultra'):
            raise ValueError('Invalid reasoning effort')
        if completion is not None and not callable(completion):
            raise ValueError('completion must be callable')
        super().__init__(base_url=base_url or 'https://adapter.invalid', model=model,
            api_key=api_key or 'adapter-no-key', budget=budget, timeout=timeout,
            agent=agent, max_response_bytes=max_response_bytes,
            output_token_parameter=output_token_parameter)
        self._api_key = api_key
        self.base_url = base_url
        self.reasoning_effort = reasoning_effort
        self._completion = completion
        self.transport_metadata = {'transport': 'litellm_chat_sdk',
            'request_archive': 'semantic SDK arguments; not exact HTTP bytes',
            'response_bound': 'post SDK materialization', 'automatic_reissue': False}

    def _precheck(self):
        if self._completion is None:
            try:
                from litellm import acompletion
            except ImportError:
                raise ProviderError('litellm_not_installed') from None
            self._completion = acompletion

    def prepare_request(self, messages, tools, *, required_media=False):
        prepared = super().prepare_request(messages, tools, required_media=required_media)
        payload = _json(prepared.serialized_body)
        payload.update(stream=False, num_retries=0, max_retries=0, timeout=self.timeout,
                       drop_params=False)
        if self.base_url is not None:
            payload['api_base'] = self.base_url
        if self.reasoning_effort is not None:
            payload['reasoning_effort'] = self.reasoning_effort
        body = serialize_model_request(payload, max_bytes=MAX_REQUEST_BYTES,
                                       required_media=required_media)
        del self._prepared_requests[prepared._token]
        result = PreparedModelRequest(body, prepared.media_count, required_media,
                    self._preflight_owner, _allowed_tools=prepared._allowed_tools)
        self._prepared_requests[result._token] = result
        return result

    async def _exchange(self, payload):
        # The credential is intentionally injected only after durable preflight.
        if self._api_key is not None:
            payload['api_key'] = self._api_key
        response = self._completion(**payload)
        if not inspect.isawaitable(response):
            raise ProviderError('invalid_sdk_async_callable')
        return await response


# One fresh CLI process per model call; host tools are JSON requests, never CLI
# tools. Feature disable flags are defence in depth, not an OS security boundary.
_CODEX_DISABLED = ('shell_tool', 'unified_exec', 'apps', 'browser_use',
    'computer_use', 'multi_agent', 'plugins', 'image_generation', 'goals', 'in_app_browser',
    'skill_mcp_dependency_install', 'tool_suggest')
_CODEX_ENV = ('PATH', 'HOME', 'USER', 'LOGNAME', 'LANG', 'LC_ALL', 'TMPDIR',
    'SYSTEMROOT', 'WINDIR', 'CODEX_HOME', 'SSL_CERT_FILE', 'SSL_CERT_DIR')


class CodexCLIModel(_AdaptedChatModel):
    """Opt-in subscription CLI transport with explicit session lifecycle.

    Requires an already authenticated Codex CLI supporting --ephemeral and
    --ignore-user-config. Does not read/copy credentials. No hard output-token
    cap is available: request-count budget bounds CLI turns, not internal model
    requests/retries/billing. Not a source-blind/hostile-process sandbox.
    """
    def __init__(self, *, model, budget, executable='codex', timeout=60,
                 reasoning_effort='medium', agent=None, runner=None, native_tools=False, thread_mode=None,
                 max_response_bytes=2*1024*1024):
        if not isinstance(executable, str) or not executable or any(ord(c) < 32 for c in executable):
            raise ValueError('Invalid Codex executable')
        if reasoning_effort not in ('none', 'minimal', 'low', 'medium', 'high', 'xhigh', 'max', 'ultra'):
            raise ValueError('Invalid reasoning effort')
        if runner is not None and not callable(runner):
            raise ValueError('runner must be callable')
        super().__init__(base_url='https://adapter.invalid', model=model,
            api_key='not-used', budget=budget, timeout=timeout, agent=agent,
            max_response_bytes=max_response_bytes)
        if type(native_tools) is not bool:
            raise ValueError('native_tools must be boolean')
        self.thread_mode = ('per_agent' if native_tools else 'per_turn') if thread_mode is None else thread_mode
        if self.thread_mode not in ('per_agent', 'per_turn') or (not native_tools and self.thread_mode != 'per_turn'):
            raise ValueError('Persistent threads require native CodexAgent')
        self._native_sessions = {}
        self.native_tools = native_tools
        self._native_directories = {}
        self.native_scope = ContextVar("codex_native_scope", default=None)
        self.executable, self.reasoning_effort = executable, reasoning_effort
        self._runner = runner
        self.transport_metadata = {'transport': 'codex_cli_json',
            'session': self.thread_mode,
            'native_context': 'CLI session resume' if self.thread_mode == 'per_agent' else 'outer conversation only',
            'native_codex_tools': native_tools, 'os_sandbox': False,
            'output_token_cap_supported': False,
            'budget_unit': 'CLI turns, not internal requests or guaranteed billing',
            'automatic_reissue': False}

    def _precheck(self):
        if self._runner is None and shutil.which(self.executable) is None:
            raise ProviderError('codex_not_installed')

    def _session(self):
        scope = self.native_scope.get()
        if scope is None:
            raise ProviderError('codex_missing_harness_scope')
        return self._native_sessions.setdefault(scope, {
            'scope': uuid.uuid4().hex, 'thread_id': None, 'turn': 0,
            'messages': [], 'poisoned': False})

    @staticmethod
    def _without_budget(messages):
        if messages and messages[-1].get('role') == 'user':
            try:
                value = json.loads(messages[-1].get('content', ''))
            except (TypeError, ValueError):
                value = None
            if isinstance(value, dict) and value.get('kind') == 'upcoming_response_budget':
                return messages[:-1]
        return messages

    async def complete_prepared(self, prepared, archive_callback=None):
        if self.thread_mode != 'per_agent':
            return await super().complete_prepared(prepared, archive_callback)
        if (type(prepared) is not PreparedModelRequest or prepared._owner is not self._preflight_owner or
                self._prepared_requests.get(prepared._token) is not prepared):
            raise ProviderError('invalid_prepared_request')
        state = self._session()
        payload = _json(prepared.serialized_body)
        if (state['poisoned'] or payload.get('thread_scope') != state['scope'] or
                payload.get('thread_turn') != state['turn']):
            raise ProviderError('codex_session_stale_or_poisoned')
        # Once dispatched, an uncertain or unparsable turn cannot be replayed.
        self._precheck()
        state['poisoned'] = True
        result = await super().complete_prepared(prepared, archive_callback)
        if state['thread_id'] is None:
            raise ProviderError('codex_missing_thread_id')
        assistant = ({'role':'assistant','content':json.dumps(result, ensure_ascii=False)}
            if 'action' in result else {'role':'assistant','content':None,'tool_calls':copy.deepcopy(result['tool_calls'])})
        state['messages'] += copy.deepcopy(self._without_budget(payload['messages'])) + [assistant]
        state['turn'] += 1
        state['poisoned'] = False
        return result

    def prepare_request(self, messages, tools, *, required_media=False):
        # Strict inline media validation even for optional images: never silently
        # drop a URL or pretend base64 text is a model-visible image.
        state = self._session() if self.thread_mode == 'per_agent' else None
        if state is not None:
            prefix = state['messages']
            if state['poisoned'] or messages[:len(prefix)] != prefix:
                raise ProviderError('codex_non_append_only_history')
            messages = messages[len(prefix):]
        prepared = super().prepare_request(messages, tools, required_media=True)
        payload = _json(prepared.serialized_body)
        payload.pop(self.output_token_parameter)
        payload.update(transport='codex_cli_json', reasoning_effort=self.reasoning_effort,
                       output_token_cap_supported=False, native_tools=self.native_tools, thread_mode=self.thread_mode)
        if state is not None:
            payload.update(thread_scope=state['scope'], thread_turn=state['turn'], thread_id=state['thread_id'])
        body = serialize_model_request(payload, max_bytes=MAX_REQUEST_BYTES,
                                       required_media=required_media)
        del self._prepared_requests[prepared._token]
        result = PreparedModelRequest(body, prepared.media_count, required_media,
            self._preflight_owner, _allowed_tools=prepared._allowed_tools)
        self._prepared_requests[result._token] = result
        return result

    async def _exchange(self, payload):
        if self._runner is not None:
            # Injection is for trusted offline contract tests; same limits/parser.
            return await self._runner(copy.deepcopy(payload))
        scope = self.native_scope.get()
        if self.native_tools and scope is None:
            raise ProviderError('codex_missing_harness_scope')
        if self.native_tools and scope not in self._native_directories:
            self._native_directories[scope] = tempfile.TemporaryDirectory(prefix='agentark-codex-agent-')
        directory = (nullcontext(self._native_directories[scope].name) if self.native_tools else
                     tempfile.TemporaryDirectory(prefix='agentark-codex-'))
        with directory as root:
            root = Path(root)
            images = []
            messages = copy.deepcopy(payload['messages'])
            for message_index, message in enumerate(messages):
                content = message.get('content')
                if not isinstance(content, list):
                    continue
                for index, part in enumerate(content):
                    if part.get('type') != 'image_url':
                        continue
                    url = part['image_url']['url']
                    mime, encoded = url.split(';base64,', 1)
                    # Exclusive random files: never follow a model-created symlink.
                    with tempfile.NamedTemporaryFile(dir=root, prefix='input-image-',
                            suffix='.' + mime.split('/')[-1], delete=False) as file:
                        file.write(base64.b64decode(encoded, validate=True))
                        image = Path(file.name)
                    images.append(image)
                    content[index] = {'type': 'text', 'text':
                        f'[Attached image {len(images)-1}; original message {message_index}, part {index}]'}
            if self.native_tools:
                instruction = (
                    'You are one evaluation agent with your own private working directory. '
                    'Use Codex native terminal/file tools to plan, calculate, write strategies and notes '
                    'only in this directory. Never inspect other directories, secrets, task source or peers. '
                    'The supplied input is your ONLY game knowledge. Do not execute game commands yourself; '
                    'return the action for the evaluator to submit. Your notes and files persist across turns. ')
                # Only already-projected role input, never manifest authority or global records.
                with tempfile.NamedTemporaryFile(dir=root, prefix='current-input-',
                        suffix='.json', mode='w', encoding='utf-8', delete=False) as file:
                    json.dump({'messages': messages, 'host_tools': payload.get('tools', [])},
                              file, ensure_ascii=False, allow_nan=False)
                    instruction += ' Current projected input file: ' + Path(file.name).name + '. '
            else:
                instruction = ('You are one evaluation agent. Use ONLY the supplied role-private conversation. '
                    'Do not execute tools, shell, browse, inspect files, or access other agents. ')
            prompt = (instruction +
                'Return exactly one JSON object: {"action":{...}} OR {"tool_calls":[...]} '
                'using only the declared host tools. Host tools are executed externally, '
                'not by Codex. Tool-call arguments must be a JSON string. No Markdown.\n' +
                json.dumps({'messages': messages, 'host_tools': payload.get('tools', [])},
                           ensure_ascii=False, allow_nan=False))
            command = [self.executable, 'exec', '--sandbox',
                ('workspace-write' if self.native_tools else 'read-only'), '--color', 'never', '-C', str(root)]
            if payload.get('thread_id'):
                command += ['resume']
            command += ['--ignore-user-config', '--skip-git-repo-check', '--json', '-m', self.model,
                '-c', 'approval_policy="never"', '-c', 'web_search="disabled"',
                '-c', 'sandbox_workspace_write.network_access=false',
                '-c', 'model_reasoning_effort=' + json.dumps(self.reasoning_effort)]
            if self.thread_mode == 'per_turn':
                command += ['--ephemeral']
            for feature in _CODEX_DISABLED:
                if not self.native_tools or feature not in ('shell_tool', 'unified_exec'):
                    command += ['--disable', feature]
            for image in images:
                command += ['--image', str(image)]
            if payload.get('thread_id'):
                command += [payload['thread_id']]
            command += ['-']
            env = {key: os.environ[key] for key in _CODEX_ENV if key in os.environ}
            # No inherited arbitrary provider/API keys or caller task variables.
            process = await asyncio.create_subprocess_exec(*command, cwd=root, env=env,
                start_new_session=(os.name == 'posix'),
                stdin=asyncio.subprocess.PIPE, stdout=asyncio.subprocess.PIPE,
                stderr=asyncio.subprocess.PIPE)
            async def drain(stream, limit):
                data = bytearray()
                while True:
                    chunk = await stream.read(65536)
                    if not chunk:
                        return bytes(data)
                    data.extend(chunk)
                    if len(data) > limit:
                        raise ProviderError('codex_output_too_large')
            async def feed():
                process.stdin.write(prompt.encode('utf-8'))
                await process.stdin.drain()
                process.stdin.close()
            tasks = [asyncio.create_task(feed()),
                     asyncio.create_task(drain(process.stdout, self.max_response_bytes)),
                     asyncio.create_task(drain(process.stderr, 65536))]
            try:
                _, stdout, _ = await asyncio.gather(*tasks)
                returncode = await process.wait()
                if returncode:
                    raise ProviderError('codex_process_failed')
                result = self._events(stdout, native_tools=self.native_tools)
                if self.thread_mode == 'per_agent':
                    thread_id = result.pop('thread_id', None)
                    try:
                        if str(uuid.UUID(thread_id)) != thread_id:
                            raise ValueError('noncanonical session id')
                    except (ValueError, TypeError, AttributeError):
                        raise ProviderError('codex_missing_thread_id') from None
                    if payload.get('thread_id') and thread_id != payload['thread_id']:
                        raise ProviderError('codex_thread_mismatch')
                    self._session()['thread_id'] = thread_id
                return result
            finally:
                # A finished leader may leave descendants holding pipes open.
                try:
                    if os.name == 'posix':
                        os.killpg(process.pid, signal.SIGKILL)
                    elif process.returncode is None:
                        process.kill()
                except ProcessLookupError:
                    pass
                await process.wait()
                for task in tasks:
                    if not task.done():
                        task.cancel()
                await asyncio.gather(*tasks, return_exceptions=True)

    async def close(self):
        await super().close()
        for directory in self._native_directories.values():
            directory.cleanup()
        self._native_directories.clear()
        self._native_sessions.clear()

    @staticmethod
    def _events(stdout, *, native_tools=False):
        final = None
        usage = None
        completed = False
        trace = []
        thread_id = None
        for line in stdout.splitlines():
            if not line.strip():
                continue
            try:
                event = _json(line)
            except ValueError:
                raise ProviderError('codex_invalid_event') from None
            if not isinstance(event, dict):
                raise ProviderError('codex_invalid_event')
            kind = event.get('type')
            if kind == 'thread.started':
                if thread_id is not None:
                    raise ProviderError('codex_multiple_threads')
                thread_id = event.get('thread_id')
                if native_tools:
                    trace.append(event)
            if kind in ('error', 'turn.failed'):
                raise ProviderError('codex_turn_failed')
            if kind in ('item.started', 'item.updated', 'item.completed'):
                item = event.get('item')
                if not isinstance(item, dict) or item.get('type') not in (
                    ('reasoning', 'agent_message', 'command_execution', 'file_change', 'todo_list')
                    if native_tools else ('reasoning', 'agent_message')):
                    raise ProviderError('codex_unexpected_tool_event')
                if native_tools:
                    trace.append(event)
                if kind == 'item.completed' and item.get('type') == 'agent_message':
                    final = item.get('text')
            elif kind == 'turn.completed':
                if completed:
                    raise ProviderError('codex_multiple_turns')
                completed = True
                raw = event.get('usage')
                if isinstance(raw, dict):
                    tokens = [raw.get('input_tokens'), raw.get('output_tokens')]
                    if all(type(x) is int and x >= 0 for x in tokens):
                        usage = {'total_tokens': sum(tokens)}
            elif kind not in ('thread.started', 'turn.started'):
                raise ProviderError('codex_unknown_event')
        if not completed or not isinstance(final, str):
            raise ProviderError('codex_incomplete_turn')
        try:
            parsed = _json(final)
        except ValueError:
            parsed = None  # Normal parser charges and archives invalid outputs.
        if isinstance(parsed, dict) and set(parsed) == {'tool_calls'}:
            message, finish = parsed, 'tool_calls'
        else:
            message, finish = {'content': final}, 'stop'
        result = {'choices': [{'message': message, 'finish_reason': finish}]}
        if usage is not None:
            result['usage'] = usage
        if thread_id is not None:
            result['thread_id'] = thread_id
        if native_tools:
            result['native_trace'] = trace
        return result


def validate_binding(binding, *, budget, timeout=60, agent=None, max_history_chars=24000):
    """Validate without dependencies, environment reads, subprocesses or network."""
    if not isinstance(binding, dict):
        raise ValueError('Invalid agent binding')
    provider = binding.get('provider')
    common = {'provider', 'model', 'harness', 'harness_options'}
    if provider == 'chat_completions':
        allowed = common | {'base_url', 'api_key_env', 'output_token_parameter'}
    elif provider == 'litellm':
        allowed = common | {'base_url', 'api_key_env', 'output_token_parameter', 'reasoning_effort'}
    elif provider == 'codex_cli':
        allowed = common | {'executable', 'reasoning_effort', 'thread_mode'}
    else:
        raise ValueError('Unsupported provider')
    if set(binding) - allowed:
        raise ValueError('Invalid provider binding fields')
    harness = binding.get('harness', 'codex_agent' if provider == 'codex_cli' else 'simple')
    if harness not in ('simple', 'simple_agent', 'codex_agent'):
        raise ValueError('Unsupported harness')
    if harness == 'codex_agent' and provider != 'codex_cli':
        raise ValueError('codex_agent requires codex_cli')
    if provider != 'codex_cli':
        key = binding.get('api_key_env')
        if not isinstance(key, str) or not re.fullmatch(r'[A-Za-z_][A-Za-z0-9_]{0,127}', key):
            raise ValueError('Invalid key environment name')
    model = make_model(binding, budget=budget, timeout=timeout, agent=agent, validation_only=True)
    make_agent(binding, model, max_history_chars=max_history_chars)
    return binding


def binding_is_external(binding):
    # SDK/CLI routing cannot be proven local from a nominal base_url; opt-in always.
    return binding['provider'] != 'chat_completions' or not _endpoint(binding['base_url'])[1]


def make_model(binding, *, budget, timeout=60, agent=None, validation_only=False):
    provider = binding['provider']
    if provider == 'codex_cli':
        return CodexCLIModel(model=binding.get('model'), budget=budget,
            timeout=timeout, agent=agent, executable=binding.get('executable', 'codex'),
            reasoning_effort=binding.get('reasoning_effort', 'medium'),
            native_tools=binding.get('harness', 'codex_agent') == 'codex_agent',
            thread_mode=binding.get('thread_mode'))
    key = 'validation-only' if validation_only else os.environ.get(binding['api_key_env'])
    if not key:
        raise ValueError('A configured provider key environment variable is missing')
    common = dict(model=binding.get('model'), budget=budget, api_key=key,
                  timeout=timeout, agent=agent,
                  output_token_parameter=binding.get('output_token_parameter', 'max_completion_tokens'))
    if provider == 'litellm':
        return LiteLLMModel(base_url=binding.get('base_url'),
                           reasoning_effort=binding.get('reasoning_effort'), **common)
    if provider == 'chat_completions':
        return BudgetedChatModel(base_url=binding.get('base_url'), **common)
    raise ValueError('Unsupported provider')


def make_agent(binding, model, **kwargs):
    from .harness import SimpleHarness
    from .agents import SimpleAgent, CodexAgent
    kind = binding.get('harness', 'codex_agent' if binding['provider'] == 'codex_cli' else 'simple')
    options = binding.get('harness_options', {})
    if type(options) is not dict or set(options) - {'context_capacity', 'summary_capacity', 'max_summary_calls', 'max_summary_chars'}:
        raise ValueError('Invalid harness_options')
    if kind == 'simple' and options:
        raise ValueError('harness_options requires simple_agent or codex_agent')
    if kind == 'codex_agent' and model.thread_mode == 'per_agent' and set(options) - {'context_capacity'}:
        raise ValueError('Persistent Codex manages its own context; only context_capacity applies to new deltas')
    options = copy.deepcopy(options)
    from .generic_harness.context_policy import Capacity
    for key in ('context_capacity', 'summary_capacity'):
        if key in options:
            if type(options[key]) is not dict:
                raise ValueError('Invalid harness capacity')
            try:
                options[key].setdefault('output_reserve_tokens', model.budget.max_output_tokens_per_call)
                options[key] = Capacity(**options[key])
            except TypeError:
                raise ValueError('Invalid harness capacity fields') from None
    cls = {'simple': SimpleHarness, 'simple_agent': SimpleAgent, 'codex_agent': CodexAgent}[kind]
    return cls(model, **options, **kwargs)
