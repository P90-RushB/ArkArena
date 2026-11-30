# SPDX-License-Identifier: Apache-2.0
"""Separate reproducible estimates from the unknown provider's actual encoding.

The encoded size is exact for the *documented portable JSON/base64 shape*, not
for any provider transport. It must never substitute for an adapter's exact
prepared-body and delivery checks. No provider or model is called here.
"""
from __future__ import annotations

from collections.abc import Callable
from dataclasses import dataclass, replace

from .types import (ContextError, ImagePart, Message, TextPart, ToolSpec, canonical,
                    identifier, immutable_tuple, natural, utf8)


@dataclass(frozen=True, slots=True)
class RequestEnvelope:
    messages: tuple[Message, ...]
    tools: tuple[ToolSpec, ...] = ()
    wrapper_text: str = ""
    metadata_json: str = ""
    # Generated visible labels already in message text; count as wrappers too.
    generated_wrapper_bytes: int = 0
    # Full in-memory provenance, NOT part of portable model input/encoding.
    # This is not a durable record, private sidecar, or delivery receipt.
    audit_metadata_json: str = ""

    def __post_init__(self) -> None:
        immutable_tuple(self.messages, Message, "request messages")
        immutable_tuple(self.tools, ToolSpec, "request tools", maximum=256)
        natural(self.generated_wrapper_bytes, "generated wrapper bytes")
        if len(utf8(self.wrapper_text)) > 16 * 1024 * 1024 or len(utf8(self.metadata_json)) > 1024 * 1024:
            raise ContextError("request wrapper or metadata exceeds absolute bound")
        if len(utf8(self.audit_metadata_json)) > 1024 * 1024:
            raise ContextError("audit metadata exceeds absolute bound")


@dataclass(frozen=True, slots=True)
class Measurements:
    text_chars: int
    text_utf8_bytes: int
    encoded_bytes: int
    images: int
    image_bytes: int
    tool_bytes: int
    wrapper_bytes: int
    message_count: int
    tool_count: int
    estimated_input_tokens: int = 0
    output_token_reserve: int = 0

    @property
    def total_tokens(self) -> int:
        return self.estimated_input_tokens + self.output_token_reserve

    @property
    def input_tokens(self) -> int:
        return self.estimated_input_tokens

    @property
    def output_tokens(self) -> int:
        return self.output_token_reserve


@dataclass(frozen=True, slots=True)
class BudgetLimits:
    max_input_tokens: int = 65536
    max_output_tokens: int = 65536
    max_total_tokens: int = 65536
    max_text_chars: int = 200000
    max_text_utf8_bytes: int = 800000
    max_encoded_bytes: int = 8 * 1024 * 1024
    max_images: int = 256
    max_image_bytes: int = 6 * 1024 * 1024
    max_tool_bytes: int = 256 * 1024
    max_wrapper_bytes: int = 128 * 1024

    def __post_init__(self) -> None:
        for name in self.__dataclass_fields__:
            natural(getattr(self, name), name, maximum=2**63 - 1)

    def violations(self, measured: Measurements, *, structural_only: bool = False) -> tuple[str, ...]:
        names = ("text_chars", "text_utf8_bytes", "encoded_bytes", "images", "image_bytes",
                 "tool_bytes", "wrapper_bytes")
        if not structural_only:
            names = ("input_tokens", "output_tokens", "total_tokens") + names
        return tuple(name for name in names if getattr(measured, name) > getattr(self, "max_" + name))


@dataclass(frozen=True, slots=True)
class Estimator:
    """A versioned trusted counter; its optional bound covers *all* note texts.

    count must measure only visible portable input, excluding audit_metadata_json;
    it is a trusted local function, not a provider or execution callback.
    count may be nonmonotone. Without upper_bound, a custom count cannot certify
    requests containing not-yet-generated summary text, so that planning fails.
    Neither a custom count nor its declared bound proves real provider capacity.
    """
    name: str = "utf8-div4-image1024-envelope-v1"
    bytes_per_token: int = 4
    image_tokens: int = 1024
    message_tokens: int = 8
    request_tokens: int = 16
    tool_tokens: int = 16
    count: Callable[[RequestEnvelope], int] | None = None
    upper_bound: Callable[[Measurements], int] | None = None

    def __post_init__(self) -> None:
        identifier(self.name)
        for name in ("bytes_per_token", "image_tokens", "message_tokens", "request_tokens", "tool_tokens"):
            natural(getattr(self, name), name, maximum=2**31 - 1)
        if not self.bytes_per_token:
            raise ContextError("bytes_per_token must be positive")
        if (self.count is not None and not callable(self.count)) or (self.upper_bound is not None and not callable(self.upper_bound)):
            raise ContextError("counter and bound must be callable")
        if self.count is None and self.upper_bound is not None:
            raise ContextError("custom upper bound requires a custom counter")

    def estimate(self, measured: Measurements) -> int:
        return ((measured.text_utf8_bytes + self.bytes_per_token - 1) // self.bytes_per_token
                + measured.images * self.image_tokens + measured.message_count * self.message_tokens
                + self.request_tokens + measured.tool_count * self.tool_tokens)

    def record(self) -> dict:
        return {"name": self.name, "bytes_per_token": self.bytes_per_token,
                "image_tokens": self.image_tokens, "message_tokens": self.message_tokens,
                "request_tokens": self.request_tokens, "tool_tokens": self.tool_tokens,
                "custom_count": self.count is not None, "custom_bound": self.upper_bound is not None}


@dataclass(frozen=True, slots=True)
class Capabilities:
    """Unknown is not silently promoted to supported or a fabricated hard cap."""
    provider_encoding: str = "not_exposed"
    image_delivery: str = "not_exposed"

    def __post_init__(self) -> None:
        if self.provider_encoding not in ("not_exposed", "unsupported"):
            raise ContextError("this pure slice cannot attest an actual provider encoding")
        if self.image_delivery not in ("not_exposed", "unsupported"):
            raise ContextError("this pure slice cannot attest actual image delivery")


def _structural(request: RequestEnvelope) -> Measurements:
    chars = text_bytes = images = image_bytes = tool_bytes = 0

    def count_text(text: str) -> None:
        nonlocal chars, text_bytes
        chars += len(text)
        text_bytes += len(utf8(text))

    count_text(request.wrapper_text)
    count_text(request.metadata_json)
    message_bytes = 0
    for message in request.messages:
        parts = []
        base64_bytes = 0
        for part in message.parts:
            if type(part) is TextPart:
                count_text(part.text)
                parts.append({"type": "text", "text": part.text})
            else:
                images += 1
                image_bytes += len(part.data)
                base64_bytes += 4 * ((len(part.data) + 2) // 3)
                parts.append({"type": "image", "mime_type": part.mime_type, "data_base64": ""})
        calls = [call.record() for call in message.tool_calls]
        for call in message.tool_calls:
            count_text(call.call_id)
            count_text(call.name)
            count_text(call.arguments_json)
        if message.tool_call_id is not None:
            count_text(message.tool_call_id)
        tool_bytes += len(canonical(calls)) - 2
        message_bytes += len(canonical({"role": message.role, "parts": parts,
                                       "tool_calls": calls, "tool_call_id": message.tool_call_id})) + base64_bytes
    tools = []
    for tool in request.tools:
        record = {"name": tool.name, "description": tool.description, "schema_json": tool.schema_json}
        tools.append(record)
        tool_bytes += len(canonical(record))
        for text in (tool.name, tool.description, tool.schema_json):
            count_text(text)
    # Empty lists supply brackets; add element bytes and their separating commas.
    encoded = len(canonical({"messages": [], "tools": tools, "wrapper": request.wrapper_text,
                             "metadata": request.metadata_json}))
    encoded += message_bytes + max(0, len(request.messages) - 1)
    return Measurements(chars, text_bytes, encoded, images, image_bytes, tool_bytes,
                        len(utf8(request.wrapper_text)) + len(utf8(request.metadata_json)) + request.generated_wrapper_bytes,
                        len(request.messages), len(request.tools))


def measure(request: RequestEnvelope, *, output_reserve: int = 0,
            estimator: Estimator = Estimator(), structural_only: bool = False) -> Measurements:
    if type(request) is not RequestEnvelope or type(estimator) is not Estimator:
        raise ContextError("typed request and estimator required")
    natural(output_reserve, "output reserve")
    measured = _structural(request)
    tokens = 0 if structural_only else (estimator.count(request) if estimator.count else estimator.estimate(measured))
    natural(tokens, "estimated tokens")
    return replace(measured, estimated_input_tokens=tokens, output_token_reserve=output_reserve)


@dataclass(frozen=True, slots=True)
class SummaryBounds:
    """Independent future-output maxima, to be enforced by a later executor."""
    max_chars: int = 4096
    max_utf8_bytes: int = 16384
    output_token_reserve: int = 2048

    def __post_init__(self) -> None:
        for name in self.__dataclass_fields__:
            natural(getattr(self, name), name, maximum=16 * 1024 * 1024)
            if not getattr(self, name):
                raise ContextError("summary bounds must be positive")


def measure_summary_bound(template: RequestEnvelope, slots: int, bounds: SummaryBounds, *,
                          output_reserve: int, estimator: Estimator) -> Measurements:
    """Upper envelope, not fake summary text and not an executable request.

    The template already has one empty TextPart for each slot. JSON escaping is
    conservatively bounded by six bytes per scalar. The future executor must
    still measure the real notes and enforce shrinkage and exact final encoding.
    """
    natural(slots, "summary slots", maximum=4096)
    measured = measure(template, output_reserve=output_reserve, estimator=estimator, structural_only=True)
    chars = min(bounds.max_chars, bounds.max_utf8_bytes)
    text_bytes = min(bounds.max_utf8_bytes, 4 * bounds.max_chars)
    measured = replace(measured, text_chars=measured.text_chars + slots * chars,
                       text_utf8_bytes=measured.text_utf8_bytes + slots * text_bytes,
                       encoded_bytes=measured.encoded_bytes + slots * 6 * chars)
    if estimator.count is not None:
        if estimator.upper_bound is None:
            raise ContextError("custom counter has no bound for unknown summary output")
        tokens = estimator.upper_bound(measured)
    else:
        tokens = estimator.estimate(measured)
    natural(tokens, "summary-bound estimated tokens")
    return replace(measured, estimated_input_tokens=tokens)
