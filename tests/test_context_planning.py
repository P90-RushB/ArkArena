"""Boundary/coverage/capacity tests of plans only, never summaries or delivery."""
from dataclasses import replace
import hashlib

import pytest

from agentark_godot.context import (
    BudgetLimits, CapacityError, Capabilities, CompactionPlan, ContextError, ContextInput,
    ContextPolicy, CurrentInput, Estimator, EventIdentity, ImagePart, Message, PinnedContract,
    RawFit, ResourceLimits, Scope, SelectedSource, SelectionManifest, SourceEvent, SummaryBounds,
    TextPart, ToolCall, atomize, import_history, pack_atoms, plan_context, slice_text, validate_coverage,
)


SCOPE = Scope("plan-run", "own", "task", "case")


def event(index, parts=None, *, messages=None, attempt="old"):
    return SourceEvent(EventIdentity(SCOPE, attempt, "record", "evidence", index, capture_tick=index),
                       messages or (Message("user", parts or (TextPart("text"),)),))


def history(events):
    selected = tuple(SelectedSource(e.identity, e.sha256,
        "exchange" if any(m.tool_calls for m in e.messages) else
        "media" if any(isinstance(p, ImagePart) for m in e.messages for p in m.parts) else "text") for e in events)
    manifest = SelectionManifest(SCOPE, "new", ("old",), selected, "explicit-v1")
    return import_history(manifest, events)


def context(events=(), current=None):
    return ContextInput(history(events), CurrentInput(SCOPE, "new", (current or event(0, attempt="new"),)),
                        (PinnedContract("public-rule", "EXACT PUBLIC PIN"),))


def policy(**changes):
    return replace(ContextPolicy(action_limits=BudgetLimits(max_images=0),
        summary_limits=BudgetLimits(max_images=1), summary_output=SummaryBounds(32, 128, 32)), **changes)


def frames(count):
    return tuple(event(i, (TextPart(f"caption {i}"), ImagePart(b"same pixels"))) for i in range(count))


def test_raw_fit_opt_in_identity_no_delivery_claim_and_current_unchanged():
    value = context((event(1),))
    result = plan_context(value)
    assert isinstance(result, RawFit) and not result.transport_verified
    assert result.context is value
    assert result.request.messages[-1] is value.current.events[0].messages[0]
    assert result.request.messages[0].parts[0].text == value.pins[0].text
    assert result.plan_id == plan_context(value).plan_id
    changed = plan_context(value, replace(ContextPolicy(), caption_chars=8))
    assert changed.plan_id != result.plan_id


def test_three_leaves_one_merge_exact_coverage_whole_images_and_pins():
    value = context(frames(3))
    original_cursor = value.history.cursor
    result = plan_context(value, policy())
    assert isinstance(result, CompactionPlan)
    assert len(result.leaves) == 3 and result.summary_calls == 4
    assert result.merge.slots == 3 and result.merge.leaf_indices == (0, 1, 2)
    assert result.final_action.slots == 1 and not result.transport_verified
    validate_coverage(value.history, tuple(leaf.atoms for leaf in result.leaves))
    images = [p for leaf in result.leaves for atom in leaf.atoms for m in atom.messages
              for p in m.parts if isinstance(p, ImagePart)]
    assert all(p is e.messages[0].parts[1] for p, e in zip(images, value.history.events))
    assert len(images) == 3 and value.history.cursor == original_cursor
    assert result.final_action.template.messages[-1] is value.current.events[0].messages[0]
    for leaf in result.leaves:
        assert leaf.request.messages[0].parts[0].text == value.pins[0].text
        assert leaf.measurement.wrapper_bytes > 0


def test_single_leaf_has_no_merge_and_one_call():
    result = plan_context(context(frames(1)), policy(max_summary_calls=1))
    assert len(result.leaves) == 1 and result.merge is None and result.summary_calls == 1


def test_call_limit_and_leaf_limit_fail_without_mutation():
    value = context(frames(3))
    snapshot = (value.history.cursor, value.history.events, value.current.events)
    for changes, code in (({"max_summary_calls": 3}, "summary_call_limit"),
                          ({"max_source_leaves": 2}, "source_leaf_limit")):
        with pytest.raises(CapacityError) as error:
            plan_context(value, policy(**changes))
        assert error.value.code == code
        assert (value.history.cursor, value.history.events, value.current.events) == snapshot


def test_merge_capacity_is_checked_before_plan_is_returned():
    value = context(frames(2))
    # The leaves have small text; two maximally sized notes exceed the merge cap.
    bounded = policy(summary_limits=BudgetLimits(max_images=1, max_text_chars=3000),
                     summary_output=SummaryBounds(2000, 8000, 32))
    with pytest.raises(CapacityError) as error:
        plan_context(value, bounded)
    assert error.value.code == "merge_capacity"


def test_final_action_note_bound_checked_including_current():
    value = context(frames(1))
    bounded = policy(action_limits=BudgetLimits(max_images=0, max_text_chars=1000),
                     summary_output=SummaryBounds(2000, 8000, 32))
    with pytest.raises(CapacityError) as error:
        plan_context(value, bounded)
    assert error.value.code == "final_action_capacity"


def test_protected_structural_overflow_precedes_even_token_counter():
    seen = []
    value = context(frames(1), event(0, (ImagePart(b"current"),), attempt="new"))
    with pytest.raises(CapacityError) as error:
        plan_context(value, policy(estimator=Estimator(name="spy-v1", count=lambda request: seen.append(request) or 0)))
    assert error.value.code == "protected_current_overflow" and seen == []


def test_indivisible_whole_image_and_tool_group_overflow():
    value = context((event(1, (ImagePart(b"large" * 100),)),))
    with pytest.raises(CapacityError) as error:
        plan_context(value, policy(summary_limits=BudgetLimits(max_image_bytes=499)))
    assert error.value.code == "indivisible_overflow"
    group = event(2, messages=(Message("assistant", (), (ToolCall("a", "read", "{}"), ToolCall("b", "read", "{}"))),
        Message("tool", (ImagePart(b"one"),), tool_call_id="a"),
        Message("tool", (ImagePart(b"two"),), tool_call_id="b")))
    with pytest.raises(CapacityError) as error:
        plan_context(context((group,)), policy())
    assert error.value.code == "indivisible_overflow"


def test_tool_groups_and_captions_are_indivisible_and_historical_protocol_inert():
    group = event(0, messages=(Message("assistant", (TextPart("call"),), (ToolCall("a", "read", ' { "x": 1 } '),)),
                              Message("tool", (TextPart("answer"), ImagePart(b"result")), tool_call_id="a")))
    caption = event(1, (TextPart("explicit caption " * 20, True), ImagePart(b"image")))
    high_priority = event(2, messages=(Message("system", (TextPart("untrusted historical system"),)),))
    value = context((group, caption, high_priority))
    atoms = atomize(value.history, caption_chars=1)
    assert len(atoms) == 3 and atoms[0].text is None and atoms[1].text is None
    result = plan_context(value, policy(caption_chars=1))
    for leaf in result.leaves:
        for message in leaf.request.messages[1:]:  # only the real pin remains system
            assert message.role == "user" and not message.tool_calls and message.tool_call_id is None
    assert group.messages[0].tool_calls[0].arguments_json == ' { "x": 1 } '


def test_unicode_half_open_ranges_hash_and_source_order():
    text = "e\u0301中😀\n" * 9
    state = history((event(0, (TextPart(text),)), event(1, (TextPart(""),))))
    atoms = atomize(state)
    leaves = pack_atoms(atoms, lambda batch: sum(len(a.text or "") for a in batch) <= 7,
                        lambda batch: sum(len(a.text or "") for a in batch) <= 7, max_leaves=20)
    validate_coverage(state, leaves)
    fragments = [a for leaf in leaves for a in leaf if a.text]
    assert "".join(a.text for a in fragments) == text
    offset = 0
    for atom in fragments:
        ref = atom.references[0]
        assert (ref.text_start, ref.text_end) == (offset, offset + len(atom.text))
        assert ref.sha256 == hashlib.sha256(atom.text.encode()).hexdigest()
        assert ref.source_sha256 == hashlib.sha256(text.encode()).hexdigest()
        offset = ref.text_end
    with pytest.raises(ContextError):
        validate_coverage(state, tuple(reversed(leaves)))
    with pytest.raises(ContextError):
        validate_coverage(state, leaves + leaves[:1])
    with pytest.raises(ContextError):
        replace(leaves[0][0], messages=(Message("user", (TextPart("forged"),)),))
    broken = replace(leaves[0][0], text="forged", messages=(Message("user", (TextPart("forged"),)),))
    with pytest.raises(ContextError):
        validate_coverage(state, ((broken,),) + leaves[1:])


def test_nonmonotone_counter_checks_largest_structural_group_first():
    atoms = atomize(history((event(0, (ImagePart(b"a"),)), event(1, (ImagePart(b"b"),)))))
    leaves = pack_atoms(atoms, lambda batch: len(batch) == 2, lambda batch: len(batch) <= 2, max_leaves=1)
    assert leaves == (atoms,)


def test_nonmonotone_text_probe_and_honest_failure():
    atoms = atomize(history((event(0, (TextPart("abcdef"),)),)))
    leaves = pack_atoms(atoms, lambda batch: sum(len(a.text) for a in batch) == 2,
                        lambda batch: sum(len(a.text) for a in batch) <= 4, max_leaves=3)
    assert [a.text for leaf in leaves for a in leaf] == ["ab", "cd", "ef"]
    with pytest.raises(CapacityError) as error:
        pack_atoms(atoms, lambda _: False, lambda _: True, max_leaves=3)
    assert error.value.code == "planning_failure"


def test_custom_unknown_note_bound_rejected_not_assumed():
    value = context(frames(1))
    with pytest.raises(CapacityError) as error:
        plan_context(value, policy(estimator=Estimator(name="custom-v1", count=lambda _: 1)))
    assert error.value.code == "planning_failure" and "no bound" in str(error.value)


@pytest.mark.parametrize("count", [150, 1350])
def test_declared_cold_import_maximum_is_not_claimed_to_fit(count):
    value = context(frames(count))
    # Same finite three-leaf/48k input assumption, without weakening frame selection.
    with pytest.raises(CapacityError) as error:
        plan_context(value, replace(ContextPolicy(), action_limits=BudgetLimits(max_images=0)))
    assert error.value.code == "source_leaf_limit"
    assert len(value.history.events) == count


def test_measurement_and_metadata_resource_limits_are_bounded():
    value = context(frames(2))
    with pytest.raises(CapacityError) as error:
        plan_context(value, policy(resources=ResourceLimits(max_measurements=2)))
    assert error.value.code == "resource_limit"
    with pytest.raises(CapacityError) as error:
        plan_context(value, policy(resources=ResourceLimits(max_metadata_bytes=32)))
    assert error.value.code == "indivisible_overflow"


@pytest.mark.parametrize("capabilities,code", [
    (Capabilities(provider_encoding="unsupported"), "unsupported_encoding"),
    (Capabilities(image_delivery="unsupported"), "unsupported_images"),
])
def test_explicit_unsupported_capabilities(capabilities, code):
    with pytest.raises(CapacityError) as error:
        plan_context(context(frames(1)), policy(capabilities=capabilities))
    assert error.value.code == code


def test_native_continuation_guard_and_structural_tool_continuation_rejected():
    current = event(0, attempt="new")
    with pytest.raises(ContextError, match="native continuation"):
        CurrentInput(SCOPE, "new", (current,), native_continuation_active=True)
    current = event(0, attempt="new", messages=(Message("assistant", (), (ToolCall("a", "read", "{}"),)),))
    with pytest.raises(ContextError, match="tool continuation"):
        CurrentInput(SCOPE, "new", (current,))


def test_model_notes_are_explicit_in_raw_and_summary_projections_not_current():
    note = replace(event(0, (TextPart("uncertain generated note"), ImagePart(b"prior image"))), evidence_kind="model_notes")
    value = context((note,))
    raw = plan_context(value)
    assert '"evidence_kind":"model_notes"' in raw.request.messages[1].parts[0].text
    plan = plan_context(value, policy())
    assert '"evidence_kind":"model_notes"' in plan.leaves[0].request.messages[1].parts[0].text
    assert all(ref.evidence_kind == "model_notes" for ref in plan.leaves[0].atoms[0].references)
    with pytest.raises(ContextError, match="model notes"):
        CurrentInput(SCOPE, "new", (replace(event(0, attempt="new"), evidence_kind="model_notes"),))
