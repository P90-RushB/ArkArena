"""Budgeted, fail-closed providers. Importing/constructing does not call a model."""
from __future__ import annotations

import asyncio
import base64
import binascii
import copy
import inspect
from .errors import ActionParseError
from .numeric_json import measure, parse_json
from dataclasses import dataclass, field
import json
import math
import re
import weakref
from urllib.parse import urlsplit


MAX_REQUEST_BYTES = 16 * 1024 * 1024
MAX_JSON_DEPTH = 64
MAX_JSON_NODES = 100000
MAX_USAGE_TOKENS = 2**63 - 1
LOOPBACK_HOSTS = frozenset(('127.0.0.1', 'localhost', '::1'))
FUNCTION_NAME = re.compile(r'[A-Za-z0-9_-]{1,64}\Z')


class ProviderError(Exception):
    """A stable diagnostic code, never a provider body or credential."""
    def __init__(self, code: str, *, isolation_safe: bool = False):
        # Opt-in assertion by a trusted adapter: failed before any environment
        # action, local to this model, and not storage/credentials/transport.
        if type(isolation_safe) is not bool:
            raise ValueError("isolation_safe must be boolean")
        self.isolation_safe = isolation_safe
        self.code = code
        super().__init__(code)


class BudgetExhausted(ProviderError):
    """Admission refused before HTTP; distinct from an attempted provider failure."""


class RequestCapacityError(ProviderError):
    """Exact serialization failed before publication/admission, never uncertain."""
    known_unsent = True

    def __init__(self, *, required_media=False, code=None):
        if code is not None and (not isinstance(code, str) or
                                 not re.fullmatch(r'[a-z][a-z0-9_]{0,63}', code)):
            raise ValueError('invalid capacity error code')
        super().__init__(code or ('history_media_capacity' if required_media else 'request_too_large'),
                         isolation_safe=True)


@dataclass(frozen=True, slots=True, weakref_slot=True)
class PreparedModelRequest:
    """Opaque single-use request; archive/send these exact credential-free bytes.

    Preparing neither admits a completion nor publishes a mailbox request. The
    owning adapter checks the private identity before sending; callers must not
    construct or replace prepared requests. Bodies contain no HTTP credentials.
    """
    serialized_body: bytes = field(repr=False)
    media_count: int
    required_media: bool
    _owner: object = field(repr=False, compare=False)
    _allowed_tools: frozenset = field(default_factory=frozenset, repr=False)
    _request_id: str | None = field(default=None, repr=False)
    _call: int | None = field(default=None, repr=False)
    _token: object = field(default_factory=object, repr=False, compare=False)

    @property
    def byte_length(self):
        return len(self.serialized_body)


def serialize_model_request(payload, *, max_bytes, required_media=False,
                            ensure_ascii=True, indent=None):
    """The actual bounded JSON encoder, shared by preflight and publication.

    There is deliberately no compact estimate followed by a different encoder.
    Incremental encoding avoids allocating an oversized indented/base64 body.
    """
    size = 0
    chunks = []
    for text in json.JSONEncoder(ensure_ascii=ensure_ascii, allow_nan=False,
                                 indent=indent).iterencode(payload):
        chunk = text.encode('utf-8')
        size += len(chunk)
        if size > max_bytes:
            raise RequestCapacityError(required_media=required_media)
        chunks.append(chunk)
    return b''.join(chunks)


def request_media_count(messages, *, required_media=False):
    """Count original typed image parts; required-media never permits URLs/files.

    Transport acceptance is not a claim about an actor's image/context capacity.
    Policy selection/raw-PNG budgets belong to the trusted history adapter.
    """
    if type(required_media) is not bool:
        raise ProviderError('invalid_request')
    count = 0
    for message in messages:
        if not isinstance(message, dict):
            if required_media:
                raise ProviderError('invalid_request_media')
            continue
        if not isinstance(message.get('content'), list):
            if required_media and not isinstance(message.get('content'), (str, type(None))):
                raise ProviderError('invalid_request_media')
            continue
        for part in message['content']:
            if not isinstance(part, dict):
                if required_media:
                    raise ProviderError('invalid_request_media')
                continue
            if part.get('type') != 'image_url':
                if required_media and (part.get('type') != 'text' or
                                       not isinstance(part.get('text'), str)):
                    raise ProviderError('required_media_unsupported')
                continue
            count += 1
            if not required_media:
                continue
            image = part.get('image_url')
            url = image.get('url') if isinstance(image, dict) else None
            if not isinstance(url, str) or not re.fullmatch(
                    r'data:image/(?:png|jpeg|webp|gif);base64,[A-Za-z0-9+/]*={0,2}', url):
                raise ProviderError('required_media_unsupported')
            try:
                encoded = url.split(',', 1)[1]
                raw = base64.b64decode(encoded, validate=True)
                if not raw or base64.b64encode(raw).decode('ascii') != encoded:
                    raise ValueError('invalid image')
            except (ValueError, binascii.Error):
                raise ProviderError('invalid_request_media') from None
    return count


def _json(text, *, max_bytes=MAX_REQUEST_BYTES, numeric_max_bytes=MAX_REQUEST_BYTES):
    """Strict bounded JSON: UTF-8, unique keys, finite numbers and shallow trees.

    Check depth before invoking the recursive stdlib decoder. Also reject float
    overflow (e.g. 1e999), which parse_constant alone does not catch.
    """
    if not isinstance(text, (str, bytes, bytearray)):
        raise ValueError('invalid JSON input')
    try:
        if isinstance(text, str):
            if len(text) > max_bytes or len(text.encode('utf-8')) > max_bytes:
                raise ValueError('JSON too large')
        else:
            if len(text) > max_bytes:
                raise ValueError('JSON too large')
            text = bytes(text).decode('utf-8')
    except UnicodeError:
        raise ValueError('invalid JSON encoding') from None
    depth = 0
    quoted = escaped = False
    for char in text:
        if quoted:
            if escaped:
                escaped = False
            elif char == '\\':
                escaped = True
            elif char == '"':
                quoted = False
        elif char == '"':
            quoted = True
        elif char in '[{':
            depth += 1
            if depth > MAX_JSON_DEPTH:
                raise ValueError('JSON too deep')
        elif char in ']}':
            depth -= 1

    # The raw cap above remains the provider's own text limit. Exact-domain
    # preflight uses the independent generic frame bound, not a new smaller
    # encoded cap inferred from a textual tool/HTTP allowance. Never tag-decode
    # model source strings or user-authored JSON here.
    value = parse_json(text, reject_duplicates=True, max_bytes=numeric_max_bytes)
    pending = [value]
    count = 0
    while pending:
        item = pending.pop()
        count += 1
        if count > MAX_JSON_NODES:
            raise ValueError('JSON too many values')
        if isinstance(item, dict):
            pending.extend(item.values())
            # Unpaired escaped surrogates are legal to json.loads, not UTF-8.
            pending.extend(item.keys())
        elif isinstance(item, list):
            pending.extend(item)
        elif isinstance(item, float) and not math.isfinite(item):
            raise ValueError('nonfinite JSON')
        elif isinstance(item, str):
            try:
                item.encode('utf-8')
            except UnicodeError:
                raise ValueError('invalid JSON string') from None
    return value


def _endpoint(base_url):
    """Validate before any credentials, output directory or runtime are touched."""
    if not isinstance(base_url, str) or not 1 <= len(base_url) <= 4096:
        raise ValueError('Invalid provider endpoint')
    if any(ord(c) <= 32 or ord(c) >= 127 for c in base_url) or any(c in base_url for c in '\\?#'):
        raise ValueError('Endpoint must not contain whitespace/query/fragment')
    try:
        parts = urlsplit(base_url)
        port = parts.port
        host = parts.hostname
    except ValueError:
        raise ValueError('Invalid provider endpoint') from None
    if parts.username is not None or parts.password is not None:
        raise ValueError('Endpoint must not contain credentials')
    if not host or '%' in host or (port is not None and not 1 <= port <= 65535):
        raise ValueError('Invalid provider host/port')
    if parts.scheme != 'https' and not (parts.scheme == 'http' and host in LOOPBACK_HOSTS):
        raise ValueError('Use HTTPS, except local test server')
    return base_url.rstrip('/') + '/chat/completions', host in LOOPBACK_HOSTS


def _usage_tokens(usage):
    if not isinstance(usage, dict):
        raise ProviderError('invalid_usage')
    tokens = usage.get('total_tokens')
    if type(tokens) is not int or not 0 <= tokens <= MAX_USAGE_TOKENS:
        raise ProviderError('invalid_usage')
    return tokens


@dataclass
class RequestBudget:
    """Hard request-count bound; output cap is a parameter sent to the provider.

    Reported usage is only an admission stop, NOT a billing cap: input tokens,
    unknown usage and concurrent requests can exceed it. Every reservation counts,
    including transport failure/cancellation. Never refund or retry uncertain work.
    Successful responses without usage have known output but unknown cost; when a
    reported-token stop is configured they also block further admissions.
    """
    max_calls: int
    max_output_tokens_per_call: int = 1024
    max_reported_total_tokens: int | None = None
    stop_on_uncertain: bool = True
    attempts: int = field(default=0, init=False)
    completed: int = field(default=0, init=False)
    reported_total_tokens: int = field(default=0, init=False)
    uncertain: bool = field(default=False, init=False)
    receipts: list[dict] = field(default_factory=list, init=False)
    _lock: asyncio.Lock = field(default_factory=asyncio.Lock, init=False, repr=False)

    def __post_init__(self):
        if type(self.max_calls) is not int or not 1 <= self.max_calls <= 100000:
            raise ValueError('max_calls must be 1..100000')
        if type(self.max_output_tokens_per_call) is not int or not 1 <= self.max_output_tokens_per_call <= 32768:
            raise ValueError('invalid output token cap')
        if self.max_reported_total_tokens is not None and (type(self.max_reported_total_tokens) is not int or not 1 <= self.max_reported_total_tokens <= MAX_USAGE_TOKENS):
            raise ValueError('invalid reported token stop')
        if type(self.stop_on_uncertain) is not bool:
            raise ValueError('invalid uncertain-outcome policy')

    async def reserve(self, *, agent=None):
        async with self._lock:
            if self.stop_on_uncertain and self.uncertain:
                raise BudgetExhausted('uncertain_prior_request')
            if self.attempts >= self.max_calls:
                raise BudgetExhausted('call_budget_exhausted')
            if self.max_reported_total_tokens is not None and self.reported_total_tokens >= self.max_reported_total_tokens:
                raise BudgetExhausted('reported_token_stop_reached')
            self.attempts += 1
            self.receipts.append({'request': self.attempts, 'agent': agent, 'status': 'in_flight',
                                  'reported_total_tokens': None, 'uncertain': True, 'usage_unknown': True})
            return self.attempts

    async def settle(self, number, *, status, usage=None, uncertain=False, code=None):
        # Deliberately no suspension point: cancellation cannot strand an admitted
        # request between updating counters and recording its final receipt. All
        # operations belong to the owning asyncio event loop, not OS threads.
        if type(number) is not int or not 1 <= number <= self.attempts:
            raise ValueError('unknown request reservation')
        receipt = self.receipts[number - 1]
        if receipt['status'] != 'in_flight':
            raise RuntimeError('request already settled')
        if status not in ('completed', 'failed', 'cancelled'):
            raise ValueError('invalid settlement status')
        tokens = None if usage is None else _usage_tokens(usage)
        effective_uncertain = (uncertain or status == 'cancelled' or
                               (status == 'failed' and tokens is None) or
                               (self.max_reported_total_tokens is not None and tokens is None))
        self.reported_total_tokens += tokens or 0
        self.completed += status == 'completed'
        self.uncertain |= effective_uncertain
        receipt.update(status=status, reported_total_tokens=tokens, uncertain=effective_uncertain,
                       usage_unknown=tokens is None)
        if code is not None:
            receipt['code'] = code

    def snapshot(self):
        return {'max_calls': self.max_calls, 'max_output_tokens_per_call': self.max_output_tokens_per_call,
                'max_reported_total_tokens': self.max_reported_total_tokens,
                'stop_on_uncertain': self.stop_on_uncertain, 'attempts': self.attempts,
                'completed': self.completed, 'in_flight': sum(r['status'] == 'in_flight' for r in self.receipts),
                'reported_total_tokens': self.reported_total_tokens, 'uncertain': self.uncertain,
                'receipts': [dict(r) for r in self.receipts],
                'token_limit_semantics': 'reported usage stop, not guaranteed billing cap'}


class BudgetedChatModel:
    """OpenAI-compatible Chat Completions, bounded HTTP and no retry/redirect.

    Model/API endpoint and key are caller-provided. Real calls require explicit
    caller budget and consent; credentials/prompts are never stored in receipts.
    Injected clients are caller-owned and must not add transport-level retries.
    """
    def __init__(self, *, base_url: str, model: str, api_key: str, budget: RequestBudget,
                 timeout: float = 60, output_token_parameter='max_completion_tokens',
                 client=None, max_response_bytes=2*1024*1024, agent=None):
        self.endpoint, self._loopback = _endpoint(base_url)
        if not isinstance(model, str) or not 1 <= len(model) <= 256 or any(ord(c) < 32 for c in model):
            raise ValueError('Invalid provider model')
        if not isinstance(api_key, str) or not 1 <= len(api_key) <= 16384 or any(not 32 < ord(c) < 127 for c in api_key):
            raise ValueError('Invalid provider credential')
        if not isinstance(budget, RequestBudget):
            raise ValueError('An explicit request budget is required')
        if output_token_parameter not in ('max_tokens', 'max_completion_tokens'):
            raise ValueError('Unsupported output token parameter')
        if type(timeout) not in (int, float) or not 0 < timeout <= 600 or type(max_response_bytes) is not int or not 1024 <= max_response_bytes <= MAX_REQUEST_BYTES:
            raise ValueError('Invalid provider bounds')
        if agent is not None and (not isinstance(agent, str) or not re.fullmatch(r'[A-Za-z0-9_-]{1,64}', agent)):
            raise ValueError('Invalid provider agent label')
        self.model = model
        self._api_key = api_key
        self.budget = budget
        self.timeout = timeout
        self.output_token_parameter = output_token_parameter
        self.agent = agent
        self._client = client
        self._owned = client is None
        self._closed = False
        self.max_response_bytes = max_response_bytes
        self._preflight_owner = object()
        self._prepared_requests = weakref.WeakValueDictionary()

    async def close(self):
        self._closed = True
        if self._owned and self._client is not None:
            client, self._client = self._client, None
            await client.aclose()

    async def complete(self, messages, tools):
        return await self.complete_prepared(self.prepare_request(messages, tools))

    async def complete_archived(self, messages, tools, archive_callback):
        """Archive the original model message before decoding, never HTTP secrets.

        The callback is per-call, not mutable shared observer state. Its failure
        stops this call; no action is returned and no request is retried.
        """
        if not callable(archive_callback):
            raise ValueError('archive_callback must be callable')
        return await self.complete_prepared(self.prepare_request(messages, tools),
                                            archive_callback=archive_callback)

    def prepare_request(self, messages, tools, *, required_media=False):
        """Freeze/validate the exact HTTP body before archive or budget admission."""
        if self._closed:
            raise ProviderError('provider_closed')
        if not isinstance(messages, list) or not isinstance(tools, list) or len(tools) > 64:
            raise ProviderError('invalid_request')
        allowed = set()
        for tool in tools:
            if not isinstance(tool, dict) or tool.get('type') != 'function' or not isinstance(tool.get('function'), dict):
                raise ProviderError('invalid_request_tools')
            name = tool['function'].get('name')
            if not isinstance(name, str) or not FUNCTION_NAME.fullmatch(name) or name in allowed:
                raise ProviderError('invalid_request_tools')
            allowed.add(name)
        payload = {'model': self.model, 'messages': messages, self.output_token_parameter: self.budget.max_output_tokens_per_call}
        if tools:
            payload['tools'] = tools
        try:
            # Validate the numeric domain without confusing the numeric wire
            # wrapper's overhead with this adapter's actual HTTP byte limit.
            measure(payload, max_bytes=8 * MAX_REQUEST_BYTES)
            body = serialize_model_request(payload, max_bytes=MAX_REQUEST_BYTES,
                                           required_media=required_media)
            # The numeric codec's tagged internal representation can be larger
            # than this ordinary JSON body. Its type/depth validation remains;
            # only the actual HTTP encoder owns the 16MiB admission ceiling.
            _json(body, numeric_max_bytes=8 * MAX_REQUEST_BYTES)
            media_count = request_media_count(messages, required_media=required_media)
        except (ValueError, TypeError, RecursionError, UnicodeError):
            raise ProviderError('invalid_request') from None
        prepared = PreparedModelRequest(body, media_count, required_media, self._preflight_owner,
                                        _allowed_tools=frozenset(allowed))
        self._prepared_requests[prepared._token] = prepared
        return prepared

    async def complete_prepared(self, prepared, archive_callback=None):
        """Consume a preflight once; the validated body is the HTTP content verbatim."""
        import httpx
        if self._closed:
            raise ProviderError('provider_closed')
        if archive_callback is not None and not callable(archive_callback):
            raise ValueError('archive_callback must be callable')
        if (type(prepared) is not PreparedModelRequest or
                prepared._owner is not self._preflight_owner or
                self._prepared_requests.get(prepared._token) is not prepared):
            raise ProviderError('invalid_prepared_request')
        # No await between the one-use check and claim, including for two
        # concurrent consumers of the same prepared request.
        del self._prepared_requests[prepared._token]
        body = prepared.serialized_body
        allowed = prepared._allowed_tools
        number = await self.budget.reserve(agent=self.agent)
        reported_usage = None
        try:
            # A wall deadline, not just httpx's per-chunk read timeout.
            async with asyncio.timeout(self.timeout):
                if self._client is None:
                    self._client = httpx.AsyncClient(timeout=self.timeout, follow_redirects=False, trust_env=not self._loopback)
                async with self._client.stream('POST', self.endpoint, content=body,
                        headers={'Authorization': 'Bearer ' + self._api_key, 'Content-Type': 'application/json',
                                 'Accept-Encoding': 'identity'}, timeout=self.timeout, follow_redirects=False) as response:
                    if response.status_code != 200:
                        raise ProviderError(f'http_{response.status_code}')
                    # Reject compression rather than decompress an unbounded bomb.
                    if response.headers.get('content-encoding', 'identity').lower() not in ('', 'identity'):
                        raise ProviderError('unsupported_content_encoding')
                    length = response.headers.get('content-length')
                    if length is not None:
                        if not length.isascii() or not length.isdecimal() or len(length) > 20:
                            raise ProviderError('invalid_response_headers')
                        if int(length) > self.max_response_bytes:
                            raise ProviderError('response_too_large')
                    chunks = []
                    size = 0
                    async for chunk in response.aiter_raw(chunk_size=min(65536, self.max_response_bytes + 1)):
                        size += len(chunk)
                        if size > self.max_response_bytes:
                            raise ProviderError('response_too_large')
                        chunks.append(chunk)
                    try:
                        data = _json(b''.join(chunks), max_bytes=self.max_response_bytes)
                    except ValueError:
                        raise ProviderError('invalid_response_json') from None
            if not isinstance(data, dict):
                raise ProviderError('invalid_response')
            if archive_callback is not None:
                choices = data.get('choices')
                if isinstance(choices, list) and len(choices) == 1 and isinstance(choices[0], dict):
                    choice = choices[0]
                    message = choice.get('message')
                    if isinstance(message, dict):
                        original = {'message': {k: copy.deepcopy(message[k]) for k in
                            ('role', 'content', 'tool_calls', 'refusal') if k in message},
                            'finish_reason': copy.deepcopy(choice.get('finish_reason'))}
                        try:
                            written = archive_callback(original)
                            if inspect.isawaitable(written):
                                await written
                        except asyncio.CancelledError:
                            raise
                        except Exception:
                            # Response was received; keep validated usage if present,
                            # but never turn a storage failure into a gameplay action.
                            usage_candidate = data.get('usage')
                            if usage_candidate is not None:
                                _usage_tokens(usage_candidate)
                                reported_usage = usage_candidate
                            raise ProviderError('archive_write_failed') from None
            usage = data.get('usage')
            if usage is not None:
                _usage_tokens(usage)
            reported_usage = usage
            result = self._parse(data, allowed)
            await self.budget.settle(number, status='completed', usage=usage)
            return result
        except ActionParseError as exc:
            await self.budget.settle(number, status='failed', usage=reported_usage,
                                     uncertain=reported_usage is None, code=exc.code)
            raise
        except asyncio.CancelledError:
            await self.budget.settle(number, status='cancelled', usage=reported_usage, uncertain=True, code='cancelled')
            raise
        except Exception as exc:
            code = exc.code if isinstance(exc, ProviderError) else 'provider_timeout' if isinstance(exc, (TimeoutError, httpx.TimeoutException)) else 'transport_failure'
            await self.budget.settle(number, status='failed', usage=reported_usage,
                                     uncertain=reported_usage is None, code=code)
            local_codes = {'provider_timeout', 'refused_completion', 'incomplete_completion',
                           'invalid_choices', 'invalid_response', 'invalid_response_json',
                           'invalid_tool_calls', 'response_too_large', 'unsupported_content_encoding',
                           'invalid_response_headers', 'http_408', 'http_429', 'http_500',
                           'http_502', 'http_503', 'http_504'}
            raise ProviderError(code, isolation_safe=code in local_codes) from None

    @staticmethod
    def _parse(data, allowed):
        choices = data.get('choices')
        if not isinstance(choices, list) or len(choices) != 1:
            raise ProviderError('invalid_choices')
        choice = choices[0]
        if not isinstance(choice, dict) or choice.get('finish_reason') not in ('stop', 'tool_calls'):
            raise ProviderError('incomplete_completion')
        message = choice.get('message')
        if not isinstance(message, dict) or message.get('refusal'):
            raise ProviderError('refused_completion')
        calls = message.get('tool_calls')
        if calls is not None and not isinstance(calls, list):
            raise ProviderError('invalid_tool_calls')
        if calls:
            if choice['finish_reason'] != 'tool_calls' or len(calls) > 8:
                raise ProviderError('invalid_tool_calls')
            normalized = []
            ids = set()
            for call in calls:
                if not isinstance(call, dict) or call.get('type') != 'function' or not isinstance(call.get('id'), str) or not 1 <= len(call['id']) <= 256 or call['id'] in ids:
                    raise ProviderError('invalid_tool_call')
                ids.add(call['id'])
                fn = call.get('function')
                if not isinstance(fn, dict) or not isinstance(fn.get('name'), str) or not isinstance(fn.get('arguments'), str):
                    raise ProviderError('invalid_tool_function')
                if fn['name'] not in allowed:
                    raise ActionParseError('unknown_tool', 'Use a tool declared in this request.')
                try:
                    args = _json(fn['arguments'], max_bytes=65536)
                except ValueError:
                    raise ActionParseError('invalid_tool_arguments') from None
                if not isinstance(args, dict):
                    raise ActionParseError('invalid_tool_arguments')
                normalized.append({'id': call['id'], 'type': 'function',
                                   'function': {'name': fn['name'], 'arguments': json.dumps(args, allow_nan=False)}})
            return {'tool_calls': normalized}
        if choice['finish_reason'] != 'stop' or not isinstance(message.get('content'), str):
            raise ProviderError('missing_action')
        try:
            result = _json(message['content'])
        except ValueError:
            raise ActionParseError('invalid_action_json') from None
        if not isinstance(result, dict) or set(result) != {'action'} or not isinstance(result['action'], dict):
            raise ActionParseError('invalid_action_envelope')
        return result
