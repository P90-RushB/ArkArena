# Private durable local MOCK execution (explicit opt-in)

English | [简体中文](README.zh-CN.md)

This package is the G3 **local-mock** slice. Import it explicitly; no harness,
provider, evaluator, task, configuration, package-version or top-level-export
wiring was changed. It contains no network adapter, SDK, model tool, action
callback, live restart, cross-attempt cache, or production receipt conversion.
The approved design is `G3_MOCK_EXECUTOR_DESIGN.md`, revision M2.

This document covers only `context.mock_execution`, not the SDK's separate
native execution or harness integrations. Historical design and review names
identify the original evidence; they are not required bundled inputs or claims
of installed runtime qualification.

## Minimal trusted-caller flow

```python
from agentark_godot.context.summary_rendering import (
    compile_mock_summary_plan, MockRawFit, SummaryRenderPolicy, PinUseBindings,
)
from agentark_godot.context.mock_execution import (
    BudgetConfig, RunJournalBinding, MockExecutionCoordinator,
    DecisionLease, MockCompletion, MockUsage,
)

# context is a validated immutable ContextInput from a trusted typed producer.
# run_workspace and own_audit_workspace are separate, private FileWorkspaces.
config = BudgetConfig(max_calls=50, max_output_tokens_per_call=2048)
binding = RunJournalBinding(run_workspace, config)
coordinator = MockExecutionCoordinator.create_new(binding)
lane = coordinator.open_lane(context.history.scope, own_audit_workspace)
compiled = compile_mock_summary_plan(context, bindings=PinUseBindings.legacy(context))

async def local_mock(encoded_request: bytes, options):
    # Test fixture only. No provider, files, tools, or action execution.
    return MockCompletion(b'{"summary":"Previously observed evidence."}',
                          usage=MockUsage(total_tokens=12))

# The caller handles MockRawFit as an UNEXECUTED preview; execute rejects it.
if not isinstance(compiled, MockRawFit):
    lease = DecisionLease(
        scope=context.history.scope, attempt_id=context.current.attempt_id,
        decision_id="unique-decision", incarnation="local-incarnation",
        base_revision=lane.revision,
        deadline=coordinator.now() + 120, per_completion_ceiling=90,
        retirement_generation=lane.retirement_generation,
        clock_domain=coordinator.clock_domain,
    )
    result = await lane.execute(compiled, local_mock, lease)
    assert not result.production_usable
```

The example's 50 calls / 90-second completion / 120-second decision are explicit
caller inputs, not new defaults or qualified live timing. A callback receives
**only immutable encoded bytes and immutable nonsecret purpose/output/timeout
options**. It never receives current observation, workspace/budget/action handles,
SourceRef trees, authority, generated private source-directory/run-identity fields
or private audit data. Original evidence is not scrubbed: legitimate source text
can itself contain IDs, paths or the same strings as audit-only canaries. Trusted arbitrary
Python can nevertheless use its own filesystem/network capabilities: this is
not a hostile-code sandbox or proof arbitrary injected code is network-free.
Only local mocked callbacks were used for qualification.

## Compiler and evidence boundary

`summary_rendering.py` reconstructs every request from immutable source atoms.
Exactly one frozen summary system contract is followed only by user reference
messages; executable tools are empty. Historical instructions/tool exchanges and
mixed task/action pins are inert evidence with exact original text/media intact.
Explicit `PinUse` bindings cover every exact name/digest. An explicitly declared
`action_output_contract` is absent only from summary input, retained in the
private manifest and original action preview. No prose/regex classification is
performed. Safe compatibility is `legacy_mixed` for all pins.

Actual local codec `context-local-summary-json/1` has an 8,388,608-byte default
cap, inline original base64 images, explicit schema/purpose/messages/empty tools/
summary-response-format, and a separately versioned control-field token estimate.
Portable context measurements and actual local encoded bytes remain separate.
All leaves and optional single merge are preplanned and remeasured; every actual
merge note is included in order. Final action **preview** retains original pins,
current and tools and uses exact portable-envelope measurement, not a fabricated
provider/action wire codec. `transport_verified` stays false. Strict shrinkage
uses the same history-block codec for replaced history and generated note.

Default parser bounds: raw response 65,536 bytes, JSON depth 8, JSON nodes 64.
Nodes count containers, object keys and values (the minimal summary object has
three nodes and depth one). Bounds are inclusive. UTF-8 is checked, duplicate
keys/nonfinite values/unpaired surrogates rejected, and only an object with one
nonempty string `summary` is accepted. Action/tool/mixed/extra fields, truncation,
continuation and overbound notes fail with **zero retries**.

Bounded raw replies, including invalid JSON and invalid summaries, remain in
private audit files. Oversized returned bytes are rejected **before hashing,
decoding or archiving their body**. `rejected_completion` records the observed
length, cap, reason and valid reported usage, with `raw_body_retained=false` and
`full_body_hash="not_computed"`. This is explicit loss of the out-of-bound body,
not silent truncation or a claimed original-body digest. The same bounded policy
applies to late rejected output. Caller Python may have allocated its return
before this check; no process memory sandbox is claimed.

## Durability, scope, accounting

One trusted `RunJournalBinding` binds run ID, actual private FileWorkspace
identity/root and exact budget policy. The owner must retain that same binding
for the run: this package cannot discover arbitrary new roots falsely labelled
as the same run. Fixed immutable coordinator claim rejects same-root takeover.
Budget and per-agent audit roots are separate. No model-visible workspace/notes,
HumanView or export is populated. Trusted recovery uses bounded public
FileWorkspace methods only, including fresh scoped views to avoid accidentally
exceeding a single view's read-call quota; filesystem/quota/symlink safeguards
remain the existing workspace's responsibility.

One owning asyncio loop may run separate lanes concurrently. A lane has one
active execution. A short shared ledger lock covers admission/settlement
persistence and the existing public RequestBudget projection, never a callback.
Exact request bytes are privately durable before reservation; admission is
durable before callback entry. No refunds, double reservations/settlements or
resends exist. All durable operations replay in ledger order **before** unresolved
admissions are classified unknown, preserving A/B interleavings. Reported usage
stops are not billing caps. Missing usage is not invented zero; original
RequestBudget uncertainty semantics remain unchanged.

Any uncertain journal write freezes that journal and blocks further admission;
cleanup cannot append a fork at an unconfirmed sequence. A remaining lifecycle
or settlement gap is explicit uncertainty. Settlements for already-admitted
other lanes may still be recorded. Immutable artifacts are never deleted or
rolled back.

## Deadline, cancellation and activation

A mandatory DecisionLease binds scope/attempt/decision/incarnation, original
absolute deadline, per-completion ceiling, revision/generation and explicit
clock domain. One-shot identity prevents a retry/deadline/plan substitution;
completed repeats return only `MockCompletedReference`, never fresh usable
notes. Every leaf/merge shares the whole-decision deadline. Synchronous compile,
archive, parse and fsync time counts; post-I/O checks prevent subsequent work.
Completion time includes callback-entry persistence through summary validation.

Retirement advances generation before cancelling the child task. Cleanup waits
only the configured small bounded grace; cancellation-swallowing children are
quarantined. Even a second parent cancellation during cleanup poisons admission
and keeps the child tracked. Late results can append audit evidence only, never
settle again, refund, merge, activate or dispatch. `pending_retired_callbacks`
and bounded `drain_retired()` expose this local cleanup state. Trusted synchronous
blocking code is not preempted, and a closed process/loop cannot guarantee a
future late result will be archived.

A durable candidate is not activation. The no-await freshness check/pointer
transition is logical local-mock activation. Activation receipt and
`decision_settled` each require their own fsync and post-I/O freshness check before
return. Crossing either deadline retires/unuses the result; already-written
physical facts remain. A decision-settled fact means completed mock computation,
not actual caller receipt, action dispatch or production model delivery.

`inspect_mock_journal_read_only(binding, audit_workspaces)` validates strict
schemas, links, chains and recorded same-clock evidence, returning only audit
budget/lifecycle evidence. It never compares old monotonic times to a new
process clock, writes, resumes callbacks, returns usable notes or promotes a
candidate. Even complete settled chains are **return-unconfirmed** on recovery.

## Qualification limits

Every returned artifact/receipt is permanently `local_mock`; real-model delivery,
native image delivery, semantic fidelity and production usability are false.
Mechanical exact bytes, complete local receipt linkage and parser success do not
prove real model comprehension. Native continuations remain rejected. No real
90/120-second provider performance, Task5 gameplay, full installed package,
Godot/graphical acceptance or cross-attempt production reuse is established.
The finite defaults may reject 150/1,350-frame histories; no canonical limits are
increased. See the hash-bound G3 implementation/review reports for exact tests.
