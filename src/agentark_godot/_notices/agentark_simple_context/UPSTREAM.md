# Limited AgentArk SimpleAgent adaptation

The opt-in `python/src/agentark_godot/context/` pure context package contains
limited adaptations of AgentArk SimpleAgent; it is not wholly original work.
The reference checkout was inspected read-only. No Unity/OpenAI dependencies,
SimpleRuntime, provider, durable store, or model runner were imported.

## Fixed source and source chain

- Repository: https://github.com/P90-RushB/AgentArk
- Commit: `155b8e6be8cc533c13bdf101c18e65baf3cb8401`
- AgentArk SimpleAgent itself states that its independent context runtime,
  message types/encoding, model adapters and controlled file-tool registry were
  adapted with permission from the Apache-2.0 ArkArena Python SDK
  (`P90-RushB/ArkArena`, `ark_arena.harness`). The complete upstream NOTICE is
  retained verbatim alongside this file, including the consulted-project notes.
- Upstream source files have Apache-2.0 SPDX headers; `types.py` also has the
  ArkArena adaptation-permission notice. Neither inspected source file contains
  a separate copyright-owner line; none was invented or removed. The full
  upstream LICENSE (including its appendix) is retained verbatim.

| Upstream path | SHA-256 | Local adaptation |
|---|---|---|
| `src/agent_ark/agent/simple_agent/types.py` | `913922aab6075eddf0572ef5dd29bea968cd0b18ca26419f71ae44f3ed410b52` | `context/types.py`: immutable portable text/image/message/tool shape and validation concepts; adds scoped evidence identities, selector/import/current types, bounds and strict historical closure. No native replay state was copied. |
| `src/agent_ark/agent/simple_agent/compaction.py` | `8cb1ca69246b5e4309e8778ec252651c6e35c97d51ccf73f778a454a622ed1d7` | `context/planning.py`: Unicode half-open slice/hash provenance and structural-first bounded `pack_atoms` algorithm, including nonmonotone token-counter caution. Adds explicit caption groups, selected-source coverage checking, complete leaf/merge/final envelopes, resource bounds and inert history projection. |
| `LICENSE` | `d81c9e499441a57509607feea231401bd01a800e88c0c33f3cd224c781e4dc40` | `LICENSE`, unchanged |
| `NOTICE` | `35d60f9b78b37c38fdd383f1be71b8cb05dc2a4d47a6c39d9b794d425646eeb5` | `NOTICE`, unchanged |

## Deliberate differences

- This is a pure opt-in package, not a replacement harness or runtime. There is
  no execution callback, admission, persistence, activation, provider sidecar,
  native continuation replay, default/schema/version migration, or action path.
- Trusted explicit manifests replace archive-position inference or prompt text
  parsing. Identical bytes at different event identities remain distinct.
- Output reserve, input estimate, total estimate, Unicode text, UTF-8, portable
  base64 encoding, images/raw bytes, tools and wrappers have distinct budgets.
- Full source hashes/identities are bounded **in-memory audit provenance**, not
  model-visible text. Concise source labels and every original selected caption,
  image and text fragment remain model-visible. This distinction does not claim
  a durable or private audit-store implementation.
- Native/tool continuations are explicitly unsupported as current inputs in this
  first slice. Raw model notes remain labelled notes, never environment facts.
- One bounded leaf level plus at most one merge; no recursive summarization.
  Every prospective note is budgeted with explicit upper bounds. Real outputs
  must later be checked for delivery, validity, shrinkage and exact final fit.
- No accepted-output model-summary transaction or retry implementation is copied.

## Test provenance

The new `python/tests/test_context_*.py` cases are local tests derived from the
reviewed Godot D2 invariants and the inspected upstream compaction/type behavior.
They are not verbatim copies of upstream tests. Algorithm probes intentionally
cover upstream's Unicode, image indivisibility, structural-first packing and
nonmonotone-counter cases. The independent review file is reviewer-owned.

`test_context_failed_fixture.py` uses the preserved original failed Godot request
with fixed SHA-256 and a trusted positional source manifest. No natural-language
caption is interpreted as authority. It tests only mechanical pure planning,
not semantic summaries, real model delivery, provider capacity or Task5 success.
