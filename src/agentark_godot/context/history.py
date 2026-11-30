# SPDX-License-Identifier: Apache-2.0
"""Pure selected-source import. No storage, prompt parsing, or summary reuse."""
from __future__ import annotations

from dataclasses import dataclass

from .types import (CapacityError, ContextError, HistoryState, ImagePart,
                    SelectionManifest, SourceEvent, TextPart, immutable_tuple, natural, utf8)


@dataclass(frozen=True, slots=True)
class ResourceLimits:
    max_events: int = 4096
    max_messages: int = 16384
    max_parts: int = 32768
    max_source_bytes: int = 256 * 1024 * 1024
    max_atoms: int = 32768
    max_measurements: int = 20000
    max_metadata_bytes: int = 64 * 1024

    def __post_init__(self) -> None:
        for name in self.__dataclass_fields__:
            natural(getattr(self, name), name, maximum=2**31 - 1)
            if getattr(self, name) == 0:
                raise ContextError(f"{name} must be positive")
        if self.max_metadata_bytes > 1024 * 1024:
            raise ContextError("audit metadata cannot exceed the absolute 1 MiB envelope")


def validate_resources(events: tuple[SourceEvent, ...], limits: ResourceLimits) -> int:
    immutable_tuple(events, SourceEvent, "source events", maximum=limits.max_events)
    messages = parts = size = 0
    for event in events:
        messages += len(event.messages)
        if messages > limits.max_messages:
            raise CapacityError("resource_limit", "source message envelope exceeded")
        for message in event.messages:
            parts += len(message.parts) + len(message.tool_calls)
            if parts > limits.max_parts:
                raise CapacityError("resource_limit", "source part envelope exceeded")
            for part in message.parts:
                size += len(utf8(part.text)) if type(part) is TextPart else len(part.data)
                if size > limits.max_source_bytes:
                    raise CapacityError("resource_limit", "source byte envelope exceeded")
            for call in message.tool_calls:
                size += len(utf8(call.arguments_json)) + len(utf8(call.call_id)) + len(utf8(call.name))
                if size > limits.max_source_bytes:
                    raise CapacityError("resource_limit", "source byte envelope exceeded")
    return size


def import_history(manifest: SelectionManifest, sources: tuple[SourceEvent, ...], *,
                   limits: ResourceLimits = ResourceLimits()) -> HistoryState:
    """Select *only* the ordered manifest; extra allowed evidence is not injected.

    Same identity/digest is idempotent. Conflicting identity/digest, missing or
    unauthorized sources fail. Text/media/exchange selection remains explicit;
    adjacent image captions belong to their media event, not a text selector.
    """
    if type(manifest) is not SelectionManifest or type(limits) is not ResourceLimits:
        raise ContextError("typed manifest and limits required")
    validate_resources(sources, limits)
    available = {}
    for event in sources:
        if event.identity.scope != manifest.scope or event.identity.attempt_id not in manifest.allowed_attempt_ids:
            raise ContextError("provided source is outside allowed own scope")
        previous = available.get(event.identity)
        if previous is not None and previous.sha256 != event.sha256:
            raise ContextError("conflicting source digest")
        available[event.identity] = event
    selected = []
    events = []
    seen = {}
    for source in manifest.selected:
        previous = seen.get(source.identity)
        if previous is not None:
            if previous != source:
                raise ContextError("conflicting selection digest or selector")
            continue
        event = available.get(source.identity)
        if event is None:
            raise ContextError("selected source is missing")
        if source.sha256 != event.sha256:
            raise ContextError("selected source digest mismatch")
        has_images = any(type(part) is ImagePart for message in event.messages for part in message.parts)
        has_tools = any(message.tool_calls or message.tool_call_id is not None for message in event.messages)
        if ((source.selector == "text" and (has_images or has_tools)) or
                (source.selector == "media" and (not has_images or has_tools)) or
                (source.selector == "exchange" and not has_tools)):
            raise ContextError("selector does not match the selected event's content")
        seen[source.identity] = source
        selected.append(source)
        events.append(event)
    return HistoryState(manifest.scope, manifest.target_attempt_id, tuple(selected), tuple(events), manifest.selector_version)


def append_delta(state: HistoryState, manifest: SelectionManifest, sources: tuple[SourceEvent, ...], *,
                 expected_cursor: str, limits: ResourceLimits = ResourceLimits()) -> HistoryState:
    """Return a new value without changing the old cursor or dropping history."""
    if type(state) is not HistoryState or expected_cursor != state.cursor:
        raise ContextError("stale history cursor")
    if state.scope != manifest.scope or state.target_attempt_id != manifest.target_attempt_id:
        raise ContextError("delta scope mismatch")
    if state.selector_version != manifest.selector_version:
        raise ContextError("delta selector version changed; explicit fresh import required")
    if any(event.identity.attempt_id not in manifest.allowed_attempt_ids for event in state.events):
        raise ContextError("delta cannot silently revoke or drop previously selected history")
    delta = import_history(manifest, sources, limits=limits)
    by_id = {selected.identity: selected for selected in state.selected}
    selected, events = list(state.selected), list(state.events)
    for selection, event in zip(delta.selected, delta.events):
        previous = by_id.get(selection.identity)
        if previous is not None:
            if previous != selection:
                raise ContextError("conflicting delta source")
            continue
        by_id[selection.identity] = selection
        selected.append(selection)
        events.append(event)
    validate_resources(tuple(events), limits)
    if len(events) == len(state.events):
        return state
    return HistoryState(state.scope, state.target_attempt_id, tuple(selected), tuple(events), state.selector_version)
