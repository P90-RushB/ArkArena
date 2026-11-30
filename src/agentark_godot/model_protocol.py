# SPDX-License-Identifier: Apache-2.0
"""Strict purpose sum types for native context protocol 0.2 (not HTTP/v0.1).

Bounds are local acceptance limits, never native generation-token guarantees.
Raw bytes must be archived by the admission owner before calling the parser.
"""
from __future__ import annotations
from dataclasses import dataclass
from .numeric_json import parse_json
from .context.types import CapacityError, ContextError, ToolCall, utf8, immutable_tuple
from .context.budget import SummaryBounds

PURPOSES = ('summary_leaf', 'summary_merge', 'action', 'action_tool_followup')
PARSER_VERSION = 'native-purpose-response/0.2'
MAX_ACTION_REPLY_BYTES = 8_388_608
MAX_SUMMARY_REPLY_BYTES = 65_536
MAX_SOURCE_BYTES = 131_072


def strict_json(raw: bytes, *, max_bytes: int, max_depth: int, max_nodes: int):
    if type(raw) is not bytes:
        raise ContextError('response must be immutable original bytes')
    if len(raw) > max_bytes:
        raise CapacityError('response_bytes', f'observed_bytes={len(raw)} limit={max_bytes}')
    # Scan nesting before any recursive decoder. Braces inside strings do not
    # count. The shared numeric parser then validates lexical/numeric bounds.
    depth = nodes = 0
    quoted = escaped = scalar = False
    for char in raw:
        if quoted:
            if escaped:
                escaped = False
            elif char == 92:
                escaped = True
            elif char == 34:
                quoted = False
        elif char == 34:
            quoted = True; scalar = False; nodes += 1
        elif char in (91, 123):
            scalar = False; nodes += 1; depth += 1
            if depth > max_depth + 1:
                raise CapacityError('response_depth', 'JSON nesting exceeds purpose limit')
        elif char in (93, 125):
            scalar = False; depth -= 1
        elif char in (9,10,13,32,44,58):
            scalar = False
        elif not scalar:
            scalar = True; nodes += 1
        if nodes > max_nodes:
            raise CapacityError('response_nodes','logical JSON nodes exceed purpose limit')
    try:
        # Numeric tagged serialization can be larger than ordinary JSON. This
        # separate domain-validation budget must not accidentally reduce the
        # published raw action/source bounds (e.g. escaped maximum GDScript).
        value = parse_json(raw, max_bytes=min(160 * 1024 * 1024, max_bytes * 8),
                           max_nodes=min(10_485_760,3*max_nodes), reject_duplicates=True)
    except (ValueError, TypeError, RecursionError) as error:
        raise ContextError('invalid strict native JSON') from error
    pending=[(value,0)]
    while pending:
        item,logical_depth=pending.pop()
        if logical_depth>max_depth:
            raise CapacityError('response_depth','logical JSON depth exceeds purpose limit')
        if type(item) is dict:pending.extend((child,logical_depth+1) for child in item.values())
        elif type(item) is list:pending.extend((child,logical_depth+1) for child in item)
    return value


@dataclass(frozen=True, slots=True)
class NativeParsedResponse:
    kind: str
    summary: str | None = None
    action_json: bytes | None = None
    tool_calls: tuple[ToolCall, ...] = ()

    def __post_init__(self):
        if type(self.kind) is not str:raise ContextError('exact parsed kind string required')
        immutable_tuple(self.tool_calls,ToolCall,'parsed tool calls',maximum=8)
        if self.kind=='summary':
            if type(self.summary) is not str or not self.summary.strip() or len(utf8(self.summary))>MAX_SUMMARY_REPLY_BYTES or self.action_json is not None or self.tool_calls:
                raise ContextError('invalid parsed summary sum type')
        elif self.kind=='action':
            if self.summary is not None or self.tool_calls or type(self.action_json) is not bytes or type(strict_json(
                    self.action_json,max_bytes=MAX_ACTION_REPLY_BYTES,max_depth=64,max_nodes=1_048_576)) is not dict:
                raise ContextError('invalid parsed action sum type')
        elif self.kind=='tool_calls':
            if self.summary is not None or self.action_json is not None or not self.tool_calls or len({c.call_id for c in self.tool_calls})!=len(self.tool_calls):
                raise ContextError('invalid parsed tool-call sum type')
        else:raise ContextError('unknown parsed native response kind')

    @property
    def action(self):
        return None if self.action_json is None else strict_json(
            self.action_json, max_bytes=MAX_ACTION_REPLY_BYTES, max_depth=64, max_nodes=1_048_576)

    def as_completion(self) -> dict:
        if self.kind == 'summary':
            return {'summary': self.summary}
        if self.kind == 'action':
            return {'action': self.action}
        return {'tool_calls': [{'id': call.call_id, 'type': 'function',
                 'function': {'name': call.name, 'arguments': call.arguments_json}}
                for call in self.tool_calls]}


def response_contract(purpose: str, summary_bounds: SummaryBounds = SummaryBounds()) -> dict:
    if purpose not in PURPOSES:
        raise ContextError('unknown native purpose')
    if purpose.startswith('summary_'):
        return {'kind': 'summary_only', 'keys': ['summary'], 'max_raw_bytes': 65536,
                'max_json_depth': 8, 'max_json_nodes': 64,
                'max_summary_characters': summary_bounds.max_chars,
                'max_summary_utf8_bytes': summary_bounds.max_utf8_bytes}
    return {'kind': 'action_or_tool_calls', 'alternatives': [['action'], ['tool_calls']],
            'max_raw_bytes': 8388608, 'max_json_depth': 64, 'max_json_nodes': 1048576,
            'max_tool_calls': 8, 'max_tool_arguments_bytes': 65536,
            'max_native_gdscript_source_bytes': MAX_SOURCE_BYTES}


def parse_native_response(raw: bytes, purpose: str, *,
                          summary_bounds: SummaryBounds = SummaryBounds(),
                          allowed_tools: tuple[str, ...] = ()) -> NativeParsedResponse:
    contract = response_contract(purpose)
    value = strict_json(raw, max_bytes=contract['max_raw_bytes'],
                        max_depth=contract['max_json_depth'], max_nodes=contract['max_json_nodes'])
    if type(value) is not dict:
        raise ContextError('native response must be one JSON object')
    if purpose.startswith('summary_'):
        if set(value) != {'summary'} or type(value['summary']) is not str:
            raise ContextError('summary response cannot contain action/tools/extra keys')
        text = value['summary']
        if not text.strip():
            raise CapacityError('empty_summary', 'summary is empty')
        if len(text) > summary_bounds.max_chars or len(utf8(text)) > summary_bounds.max_utf8_bytes:
            raise CapacityError('summary_output_bounds', 'summary exceeds declared note bounds')
        return NativeParsedResponse('summary', summary=text)
    if set(value) == {'action'} and type(value['action']) is dict:
        # Task-specific action validity remains the public task/evaluator's job.
        # Preserve func/code/legacy values, including full 131072-byte GDScript.
        from .context.types import canonical
        return NativeParsedResponse('action', action_json=canonical(value['action']))
    if set(value) != {'tool_calls'} or type(value['tool_calls']) is not list or not 1 <= len(value['tool_calls']) <= 8:
        raise ContextError('expected exactly one action or a nonempty bounded tool batch')
    result = []
    seen = set()
    for call in value['tool_calls']:
        if (type(call) is not dict or set(call) != {'id', 'type', 'function'} or
                call['type'] != 'function' or type(call['id']) is not str or
                not 1 <= len(utf8(call['id'])) <= 256 or call['id'] in seen):
            raise ContextError('invalid or duplicate native tool call')
        fn = call['function']
        if (type(fn) is not dict or set(fn) != {'name', 'arguments'} or
                type(fn['name']) is not str or fn['name'] not in allowed_tools or
                type(fn['arguments']) is not str):
            raise ContextError('undeclared or malformed native tool function')
        args = strict_json(utf8(fn['arguments']), max_bytes=65536, max_depth=64, max_nodes=1_048_576)
        if type(args) is not dict:
            raise ContextError('native tool arguments must encode an object')
        seen.add(call['id'])
        result.append(ToolCall(call['id'], fn['name'], fn['arguments']))
    return NativeParsedResponse('tool_calls', tool_calls=tuple(result))
