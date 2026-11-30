# Pure context core (opt-in)

English | [简体中文](README.zh-CN.md)

This document covers the pure import and planning layer. Native execution and
harness integration elsewhere in the SDK have separate contracts; the limits
below do not describe every module in `agentark_godot.context`. See the
[component scope](../_notices/agentark_simple_context/COMPONENT_SCOPE.md).

Public imports for this layer are from `agentark_godot.context` only. This layer does not
change top-level exports, package version, task/config defaults, evaluator or
runtime behavior. It requires only Python's standard library.

## Input and import contract

Construct immutable `Scope`, `EventIdentity`, `SourceEvent`, `SelectedSource`
and `SelectionManifest` values from a **trusted structured producer**. Scope
contains run/agent/task/case identity; event identity additionally has attempt,
record, kind, sequence, optional capture tick and channel. These are evidence
IDs, not environment leases, tokens or commands. No prompt parsing determines
history/current ownership. `import_history` selects only the explicitly ordered
manifest, not every allowed attempt. Text/media/exchange selectors stay distinct.
Repeated identity/digest is idempotent; missing/conflicting/foreign sources fail.
`append_delta` is cursor-fenced, preserves prior selected evidence and refuses a
silent selector-version change. It returns a new immutable in-memory value.

`ContextInput` separates history, materialized pins and current input. Current
observation and unacknowledged portable feedback remain whole. Active native or
tool continuations are **unsupported** in this slice: producers must declare an
opaque active prefix with `native_continuation_active=True`, which is rejected;
visible current tool protocol is also rejected. Model notes cannot be passed as
raw current evidence. Historical model notes are explicitly labelled as notes.

## Budget and planning contract

`plan_context(context, policy)` returns `RawFit` or `CompactionPlan`, or raises
`CapacityError` with a reason code. The default pure policy's 48,000 summary
tokens are **input-only**, separate from its 2,048 output reserve and 65,536 total
estimate cap. Action output reserve is separately 4,096. These are explicit new
opt-in assumptions, not a claim of equivalence to any upstream/native provider
profile, nor a change to any existing default task configuration.

Every budget separately measures input token estimate, output reserve, total,
Unicode characters, UTF-8 bytes, encoded bytes, image count/raw bytes, tools and
wrappers. The default estimate is UTF-8/4 rounded up, 1,024 per image, eight per
message, sixteen per request/tool declaration. `Estimator.record()` and policy
fingerprints record those assumptions. Custom counters can be nonmonotone;
bounded search failure is not a proof that no mathematical partition exists.
A custom counter also needs an explicitly declared `upper_bound` to plan unknown
summary outputs. The callable's implementation/version is the trusted caller's
responsibility; give it a distinct `name` whenever its behavior changes.

The portable encoding estimate describes canonical JSON with `messages`,
`tools`, `wrapper` and `metadata`; image data is inline base64. It does **not**
attest to any provider's actual serialization, vision pricing, hidden context,
platform truncation or transport limit. Capabilities remain `not_exposed` or
explicitly `unsupported`. `transport_verified` is always false.

`RequestEnvelope.metadata_json` holds concise **model-visible** labels.
`audit_metadata_json` holds full bounded **in-memory provenance only**: it is
excluded from the portable model encoding, token/text/wrapper measurements,
and must not accidentally be injected by a future adapter. Full source refs are
also on immutable atoms/leaves. Audit bytes have a separate resource bound;
this is not a durable ledger, private sidecar, receipt or access-control layer.
Historical system/developer/tool/assistant protocol is projected as inert user
record content with original role/calls explicitly labelled, never reactivated.

Images stay whole and ordered. Explicit adjacent captions are indivisible;
short immediately preceding text (default at most 512 characters) is also
conservatively grouped with its image. Closed contiguous tool batches and all
results stay indivisible. Ordinary text may split at Unicode scalar boundaries;
references carry exact half-open character ranges plus source/slice hashes.

All leaves and at most one merge are preplanned. Default bounds are three leaves
and four total summary calls, independently configurable. Recursive summaries
are disabled. Every leaf participates in merge capacity. `SummaryCapacity`
contains empty-slot templates plus worst-case note bounds, **not model output or
executable requests**. Current/pins remain untouched; failure mutates nothing.
Plans list still-required postconditions, including actual output validation,
verified delivery, strict final shrinkage, exact final encoding and fresh durable
activation. There is no model/dispatch callback in this pure layer.

## Resource and qualification limits

Input type hard bounds precede hashing. Event digests bind content digests and
typed metadata without duplicating giant raw text into canonical JSON. Import
and planning additionally enforce configurable event/message/part/aggregate
payload bytes, atom count, measurement count and audit-metadata limits. The
default aggregate payload limit is 256 MiB, including event parts/tool arguments,
pins and tool declaration names/descriptions/schema. Metadata/IDs have separate
bounded shapes. These are local limits, not hostile-code sandbox guarantees.

The exact restored 90-history-plus-one-current fixture demonstrates ordered
mechanical coverage under these assumptions. The 150-frame increment and
1,350-frame maximum cold-history tests explicitly fail under the same finite
three-leaf default. No summary semantic fidelity, actual provider/native
delivery, 90/120-second live lifecycle, durable recovery or Task5 qualification
is established. See the D2 plan/review and later G3–G6 gates.

Those historical gate and fixture names identify the original evidence. They
are not bundled installation prerequisites or a claim that all historical
fixtures and review reports ship in the public SDK.
