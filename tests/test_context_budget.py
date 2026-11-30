"""Portable encoding estimates are independently checked, never provider claims."""
import base64
from dataclasses import replace
import json

import pytest

from agentark_godot.context import (
    BudgetLimits, ContextError, Estimator, ImagePart, Message, RequestEnvelope,
    SummaryBounds, TextPart, ToolCall, ToolSpec, measure, measure_summary_bound,
)


def envelope():
    return RequestEnvelope((
        Message("assistant", (TextPart('控制😀\n"\\'), ImagePart(b"abcde")), (ToolCall("id", "read", '{ "x": 1 }'),)),
        Message("tool", (TextPart("result"),), tool_call_id="id"),
    ), (ToolSpec("read", "description", '{"type":"object"}'),), "wrapper", '{"label":"证据"}')


def independent_encode(request):
    messages = []
    for message in request.messages:
        parts = [{"type": "text", "text": p.text} if isinstance(p, TextPart) else
                 {"type": "image", "mime_type": p.mime_type,
                  "data_base64": base64.b64encode(p.data).decode("ascii")} for p in message.parts]
        messages.append({"role": message.role, "parts": parts,
            "tool_calls": [{"call_id": c.call_id, "name": c.name, "arguments_json": c.arguments_json}
                           for c in message.tool_calls], "tool_call_id": message.tool_call_id})
    value = {"messages": messages,
        "tools": [{"name": t.name, "description": t.description, "schema_json": t.schema_json} for t in request.tools],
        "wrapper": request.wrapper_text, "metadata": request.metadata_json}
    return json.dumps(value, ensure_ascii=False, sort_keys=True, allow_nan=False, separators=(",", ":")).encode("utf-8")


@pytest.mark.parametrize("size", [1, 2, 3, 4, 255, 256])
def test_portable_json_exact_length_base64_and_unicode(size):
    request = replace(envelope(), messages=envelope().messages + (Message("user", (ImagePart(b"x" * size),)),))
    measured = measure(request, output_reserve=11)
    assert measured.encoded_bytes == len(independent_encode(request))
    assert measured.text_utf8_bytes > measured.text_chars
    assert measured.image_bytes == 5 + size and measured.images == 2
    assert measured.tool_bytes > 0 and measured.wrapper_bytes > 0
    assert measured.total_tokens == measured.input_tokens + 11


@pytest.mark.parametrize("dimension", ["input_tokens", "output_tokens", "total_tokens", "text_chars",
    "text_utf8_bytes", "encoded_bytes", "images", "image_bytes", "tool_bytes", "wrapper_bytes"])
def test_each_dimension_exact_equality_and_one_over(dimension):
    measured = measure(envelope(), output_reserve=7)
    equal = replace(BudgetLimits(), **{"max_" + dimension: getattr(measured, dimension)})
    assert equal.violations(measured) == ()
    below = replace(equal, **{"max_" + dimension: getattr(measured, dimension) - 1})
    assert below.violations(measured) == (dimension,)


def test_48000_is_input_only_and_output_total_independent():
    request = RequestEnvelope((Message("user", (TextPart("x"),)),))
    estimator = Estimator(name="constant-48000-v1", count=lambda _: 48000)
    usage = measure(request, output_reserve=32768, estimator=estimator)
    limits = BudgetLimits(max_input_tokens=48000, max_output_tokens=32768, max_total_tokens=80768)
    assert limits.violations(usage) == ()
    assert replace(limits, max_total_tokens=80767).violations(usage) == ("total_tokens",)
    assert replace(limits, max_input_tokens=47999).violations(usage) == ("input_tokens",)
    assert replace(limits, max_output_tokens=32767).violations(usage) == ("output_tokens",)


def test_summary_bound_covers_worst_case_escaping_unicode_and_maxima():
    template = RequestEnvelope((Message("user", (TextPart(""),)),), wrapper_text="merge")
    bounds = SummaryBounds(8, 16, 12)
    upper = measure_summary_bound(template, 1, bounds, output_reserve=9, estimator=Estimator())
    for content in ("\x00" * 8, "😀" * 4, "a" * 8, "中" * 5):
        actual = measure(replace(template, messages=(Message("user", (TextPart(content),)),)), output_reserve=9)
        for name in ("text_chars", "text_utf8_bytes", "encoded_bytes", "input_tokens", "total_tokens"):
            assert getattr(actual, name) <= getattr(upper, name)


def test_custom_counter_requires_explicit_unknown_output_bound():
    template = RequestEnvelope((Message("user", (TextPart(""),)),))
    with pytest.raises(ContextError, match="no bound"):
        measure_summary_bound(template, 1, SummaryBounds(), output_reserve=1,
                              estimator=Estimator(name="custom-v1", count=lambda _: 1))
    bound = measure_summary_bound(template, 1, SummaryBounds(), output_reserve=1,
        estimator=Estimator(name="custom-v1", count=lambda _: 1, upper_bound=lambda usage: usage.text_utf8_bytes))
    assert bound.input_tokens == bound.text_utf8_bytes


@pytest.mark.parametrize("result", [True, -1, 1.5, "1"])
def test_bad_counter_output_rejected(result):
    with pytest.raises(ContextError):
        measure(envelope(), estimator=Estimator(name="bad-v1", count=lambda _: result))


def test_full_audit_provenance_is_not_model_visible_budget_or_encoding():
    request = envelope()
    audited = replace(request, audit_metadata_json='{"source_hashes":"' + "a" * 60000 + '"}')
    assert measure(request) == measure(audited)
    assert independent_encode(request) == independent_encode(audited)
