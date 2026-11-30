# SPDX-License-Identifier: Apache-2.0
# Limited adaptation of AgentArk SimpleAgent types (Apache-2.0), itself adapted
# with permission from ArkArena's stdlib core. See third_party/agentark_simple_context.
"""Immutable evidence, never environment leases, commands, or delivery receipts.

All identities and selection manifests must come from a trusted producer. There
is deliberately no parser which infers authority from natural-language history.
This module accepts portable visible content only, not opaque native replay state.
"""
from __future__ import annotations

from dataclasses import dataclass, field
import hashlib
import json
import re
from typing import Literal


class ContextError(ValueError):
    """Invalid evidence or an explicitly bounded local planning failure."""


class CapacityError(ContextError):
    def __init__(self, code: str, detail: str):
        self.code = code
        self.detail = detail
        super().__init__(f"{code}: {detail}")


def utf8(value: str) -> bytes:
    if type(value) is not str:
        raise ContextError("text must be a string")
    try:
        return value.encode("utf-8")
    except UnicodeError as error:
        raise ContextError("text contains invalid Unicode scalar values") from error


def identifier(value: str) -> None:
    if not value or len(utf8(value)) > 256:
        raise ContextError("identity fields must contain 1..256 UTF-8 bytes")


def natural(value: int, name: str, *, maximum: int = 2**63 - 1) -> None:
    if type(value) is not int or not 0 <= value <= maximum:
        raise ContextError(f"{name} must be a bounded nonnegative integer")


def immutable_tuple(value: tuple, types: type | tuple[type, ...], name: str,
                    *, maximum: int = 32768, nonempty: bool = False) -> None:
    if (type(value) is not tuple or len(value) > maximum or (nonempty and not value)
            or any(type(item) not in (types if type(types) is tuple else (types,)) for item in value)):
        raise ContextError(f"invalid immutable {name}")


def canonical(value: object) -> bytes:
    return json.dumps(value, ensure_ascii=False, allow_nan=False,
                      sort_keys=True, separators=(",", ":")).encode("utf-8")


def digest(value: bytes) -> str:
    return hashlib.sha256(value).hexdigest()


def check_digest(value: str) -> None:
    if type(value) is not str or not re.fullmatch("[0-9a-f]{64}", value):
        raise ContextError("expected a lowercase SHA-256 digest")


@dataclass(frozen=True, slots=True)
class Scope:
    run_id: str
    agent_id: str
    task_id: str
    case_id: str

    def __post_init__(self) -> None:
        for value in (self.run_id, self.agent_id, self.task_id, self.case_id):
            identifier(value)

    def record(self) -> dict:
        return {name: getattr(self, name) for name in self.__dataclass_fields__}


@dataclass(frozen=True, slots=True)
class EventIdentity:
    scope: Scope
    attempt_id: str
    record_id: str
    event_kind: str
    sequence: int
    capture_tick: int | None = None
    channel: str = "visible"

    def __post_init__(self) -> None:
        if type(self.scope) is not Scope:
            raise ContextError("event requires a typed scope")
        for value in (self.attempt_id, self.record_id, self.event_kind, self.channel):
            identifier(value)
        natural(self.sequence, "event sequence")
        if self.capture_tick is not None:
            natural(self.capture_tick, "capture tick")

    def record(self) -> dict:
        return {"scope": self.scope.record(), "attempt_id": self.attempt_id,
                "record_id": self.record_id, "event_kind": self.event_kind,
                "sequence": self.sequence, "capture_tick": self.capture_tick,
                "channel": self.channel}


@dataclass(frozen=True, slots=True)
class TextPart:
    text: str
    # An explicit trusted annotation, not a language-derived identity.
    caption_for_next_image: bool = False

    def __post_init__(self) -> None:
        if len(utf8(self.text)) > 16 * 1024 * 1024 or type(self.caption_for_next_image) is not bool:
            raise ContextError("invalid or oversized text part")


@dataclass(frozen=True, slots=True)
class ImagePart:
    data: bytes
    mime_type: str = "image/png"

    def __post_init__(self) -> None:
        if type(self.data) is not bytes or not self.data or len(self.data) > 32 * 1024 * 1024:
            raise ContextError("image requires nonempty immutable bytes, at most 32 MiB")
        if self.mime_type not in ("image/png", "image/jpeg", "image/webp", "image/gif"):
            raise ContextError("unsupported image MIME type")


@dataclass(frozen=True, slots=True)
class ToolCall:
    call_id: str
    name: str
    arguments_json: str

    def __post_init__(self) -> None:
        identifier(self.call_id)
        identifier(self.name)
        # Preserve exact argument bytes; do not normalize JSON or execute it.
        if len(utf8(self.arguments_json)) > 128 * 1024:
            raise ContextError("tool arguments exceed bound")

    def record(self) -> dict:
        return {"call_id": self.call_id, "name": self.name, "arguments_json": self.arguments_json}


@dataclass(frozen=True, slots=True)
class Message:
    role: Literal["system", "developer", "user", "assistant", "tool"]
    parts: tuple[TextPart | ImagePart, ...]
    tool_calls: tuple[ToolCall, ...] = ()
    tool_call_id: str | None = None

    def __post_init__(self) -> None:
        if self.role not in ("system", "developer", "user", "assistant", "tool"):
            raise ContextError("invalid message role")
        immutable_tuple(self.parts, (TextPart, ImagePart), "message parts")
        immutable_tuple(self.tool_calls, ToolCall, "tool calls", maximum=32)
        if not self.parts and not self.tool_calls:
            raise ContextError("empty message")
        if self.tool_calls and (self.role != "assistant" or
                len({call.call_id for call in self.tool_calls}) != len(self.tool_calls)):
            raise ContextError("only assistant messages may contain unique tool calls")
        if self.role == "tool":
            identifier(self.tool_call_id)
        elif self.tool_call_id is not None:
            raise ContextError("only tool messages may name a tool result")
        for index, part in enumerate(self.parts):
            if type(part) is TextPart and part.caption_for_next_image and (
                    index + 1 == len(self.parts) or type(self.parts[index + 1]) is not ImagePart):
                raise ContextError("explicit caption must immediately precede its image")


def part_record(part: TextPart | ImagePart) -> dict:
    if type(part) is TextPart:
        encoded = utf8(part.text)
        return {"type": "text", "sha256": digest(encoded), "utf8_bytes": len(encoded),
                "characters": len(part.text), "caption": part.caption_for_next_image}
    return {"type": "image", "sha256": digest(part.data), "bytes": len(part.data), "mime": part.mime_type}


def message_record(message: Message) -> dict:
    return {"role": message.role, "parts": [part_record(p) for p in message.parts],
            "tool_calls": [{"call_id": call.call_id, "name": call.name,
                            "arguments_sha256": digest(utf8(call.arguments_json)),
                            "arguments_bytes": len(utf8(call.arguments_json))} for call in message.tool_calls],
            "tool_call_id": message.tool_call_id}


@dataclass(frozen=True, slots=True)
class SourceEvent:
    identity: EventIdentity
    messages: tuple[Message, ...]
    evidence_kind: Literal["raw", "model_notes"] = "raw"
    _sha256: str = field(init=False, repr=False, compare=False)

    def __post_init__(self) -> None:
        if type(self.identity) is not EventIdentity or self.evidence_kind not in ("raw", "model_notes"):
            raise ContextError("invalid source identity or evidence kind")
        immutable_tuple(self.messages, Message, "event messages", nonempty=True)
        # Absolute per-event bounds before hashing/serializing descriptor trees.
        # Configurable, potentially smaller aggregate bounds apply on import/plan.
        if len(self.messages) > 16384:
            raise ContextError("event message count exceeds absolute bound")
        part_count = source_bytes = 0
        for message in self.messages:
            part_count += len(message.parts) + len(message.tool_calls)
            if part_count > 32768:
                raise ContextError("event part count exceeds absolute bound")
            for part in message.parts:
                source_bytes += len(utf8(part.text)) if type(part) is TextPart else len(part.data)
                if source_bytes > 256 * 1024 * 1024:
                    raise ContextError("event payload exceeds absolute bound")
            for call in message.tool_calls:
                source_bytes += len(utf8(call.call_id)) + len(utf8(call.name)) + len(utf8(call.arguments_json))
                if source_bytes > 256 * 1024 * 1024:
                    raise ContextError("event payload exceeds absolute bound")
        object.__setattr__(self, "_sha256", digest(canonical({"identity": self.identity.record(),
            "kind": self.evidence_kind, "messages": [message_record(m) for m in self.messages]})))

    @property
    def sha256(self) -> str:
        return self._sha256


def validate_closed_tools(event: SourceEvent) -> None:
    """Reject open, duplicate, orphan, and interleaved historical exchanges."""
    pending: set[str] = set()
    seen: set[str] = set()
    for message in event.messages:
        if message.role == "tool":
            if message.tool_call_id not in pending:
                raise ContextError("orphan or duplicate historical tool result")
            pending.remove(message.tool_call_id)
        else:
            if pending:
                raise ContextError("historical tool batch is not contiguous and closed")
            for call in message.tool_calls:
                if call.call_id in seen:
                    raise ContextError("duplicate historical tool call ID")
                seen.add(call.call_id)
                pending.add(call.call_id)
    if pending:
        raise ContextError("open historical tool batch")


@dataclass(frozen=True, slots=True)
class SelectedSource:
    identity: EventIdentity
    sha256: str
    selector: Literal["text", "media", "exchange"]

    def __post_init__(self) -> None:
        if type(self.identity) is not EventIdentity or self.selector not in ("text", "media", "exchange"):
            raise ContextError("invalid selected source")
        check_digest(self.sha256)


@dataclass(frozen=True, slots=True)
class SelectionManifest:
    scope: Scope
    target_attempt_id: str
    allowed_attempt_ids: tuple[str, ...]
    selected: tuple[SelectedSource, ...]
    selector_version: str

    def __post_init__(self) -> None:
        if type(self.scope) is not Scope:
            raise ContextError("invalid selection scope")
        identifier(self.target_attempt_id)
        identifier(self.selector_version)
        immutable_tuple(self.allowed_attempt_ids, str, "allowed attempts", maximum=4096)
        immutable_tuple(self.selected, SelectedSource, "selected sources", maximum=4096)
        for attempt in self.allowed_attempt_ids:
            identifier(attempt)
        if len(set(self.allowed_attempt_ids)) != len(self.allowed_attempt_ids):
            raise ContextError("duplicate allowed attempt")
        for selected in self.selected:
            if selected.identity.scope != self.scope or selected.identity.attempt_id not in self.allowed_attempt_ids:
                raise ContextError("selected source is outside allowed own scope")


@dataclass(frozen=True, slots=True)
class HistoryState:
    """In-memory value only: neither durable import nor activated memory."""
    scope: Scope
    target_attempt_id: str
    selected: tuple[SelectedSource, ...]
    events: tuple[SourceEvent, ...]
    selector_version: str = "direct-trusted-v1"

    def __post_init__(self) -> None:
        if type(self.scope) is not Scope:
            raise ContextError("invalid history scope")
        identifier(self.target_attempt_id)
        identifier(self.selector_version)
        immutable_tuple(self.selected, SelectedSource, "history selection", maximum=4096)
        immutable_tuple(self.events, SourceEvent, "history events", maximum=4096)
        if len(self.selected) != len(self.events):
            raise ContextError("history selection does not exactly cover events")
        seen = set()
        for selected, event in zip(self.selected, self.events):
            if (event.identity.scope != self.scope or event.identity in seen or
                    selected.identity != event.identity or selected.sha256 != event.sha256):
                raise ContextError("history source order, identity, or digest mismatch")
            validate_closed_tools(event)
            has_images = any(type(part) is ImagePart for message in event.messages for part in message.parts)
            has_tools = any(message.tool_calls or message.tool_call_id is not None for message in event.messages)
            if ((selected.selector == "text" and (has_images or has_tools)) or
                    (selected.selector == "media" and (not has_images or has_tools)) or
                    (selected.selector == "exchange" and not has_tools)):
                raise ContextError("selector does not match the selected event's content")
            seen.add(event.identity)

    @property
    def cursor(self) -> str:
        return digest(canonical({"schema": "context-history/1", "scope": self.scope.record(),
            "attempt": self.target_attempt_id, "selector_version": self.selector_version, "sources": [
                {"id": s.identity.record(), "sha256": s.sha256, "selector": s.selector}
                for s in self.selected]}))


@dataclass(frozen=True, slots=True)
class CurrentInput:
    """Portable current/feedback only; active native/tool prefixes are unsupported.

    The trusted producer must set native_continuation_active for an opaque
    prefix even when its portable visible projection contains no tool fields.
    This pure slice refuses such inputs rather than silently rewriting them.
    """
    scope: Scope
    attempt_id: str
    events: tuple[SourceEvent, ...]
    native_continuation_active: bool = False

    def __post_init__(self) -> None:
        if type(self.scope) is not Scope:
            raise ContextError("invalid current scope")
        identifier(self.attempt_id)
        immutable_tuple(self.events, SourceEvent, "current events", maximum=4096, nonempty=True)
        if type(self.native_continuation_active) is not bool or self.native_continuation_active:
            raise ContextError("active native continuation is unsupported by the pure slice")
        if any(message.tool_calls or message.role == "tool" for event in self.events for message in event.messages):
            raise ContextError("active tool continuation is unsupported by the pure slice")
        if any(event.evidence_kind != "raw" for event in self.events):
            raise ContextError("model notes cannot be passed as raw current input")
        if len({event.identity for event in self.events}) != len(self.events):
            raise ContextError("duplicate current identity")
        if any(e.identity.scope != self.scope or e.identity.attempt_id != self.attempt_id for e in self.events):
            raise ContextError("current input must belong to its explicit attempt and agent")


@dataclass(frozen=True, slots=True)
class PinnedContract:
    name: str
    text: str

    def __post_init__(self) -> None:
        identifier(self.name)
        TextPart(self.text)

    @property
    def sha256(self) -> str:
        return digest(utf8(self.text))


@dataclass(frozen=True, slots=True)
class ToolSpec:
    name: str
    description: str
    schema_json: str

    def __post_init__(self) -> None:
        identifier(self.name)
        if len(utf8(self.description)) > 16384 or len(utf8(self.schema_json)) > 65536:
            raise ContextError("tool declaration exceeds bound")
        try:
            def pairs(items):
                result = {}
                for key, value in items:
                    if key in result:
                        raise ContextError("duplicate tool schema field")
                    result[key] = value
                return result
            value = json.loads(self.schema_json, object_pairs_hook=pairs)
            canonical(value)
            if type(value) is not dict:
                raise ContextError("tool schema must be an object")
        except (ValueError, TypeError, RecursionError, OverflowError) as error:
            raise ContextError("invalid finite tool schema") from error


@dataclass(frozen=True, slots=True)
class ContextInput:
    history: HistoryState
    current: CurrentInput
    pins: tuple[PinnedContract, ...] = ()
    tools: tuple[ToolSpec, ...] = ()

    def __post_init__(self) -> None:
        if type(self.history) is not HistoryState or type(self.current) is not CurrentInput:
            raise ContextError("context requires explicit historical and current types")
        immutable_tuple(self.pins, PinnedContract, "pins", maximum=256)
        immutable_tuple(self.tools, ToolSpec, "tools", maximum=256)
        if (self.history.scope != self.current.scope or
                self.history.target_attempt_id != self.current.attempt_id):
            raise ContextError("history/current scope mismatch")
        if {e.identity for e in self.history.events} & {e.identity for e in self.current.events}:
            raise ContextError("history cannot also be current")
        if len({p.name for p in self.pins}) != len(self.pins) or len({t.name for t in self.tools}) != len(self.tools):
            raise ContextError("duplicate pin or tool name")
