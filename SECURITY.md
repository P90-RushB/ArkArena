# Security and trust boundary

[简体中文](SECURITY.zh-CN.md)

The SDK is Apache-2.0 licensed. Separately distributed runtimes and tasks
include their own terms and notices.

## Trusted execution only

Task packs and native GDScript strategies execute in a trusted/cooperative local
runtime. Manifest validation, role capabilities, source-blind instructions,
private workspace modes, environment filtering, and an isolated HOME are not an
OS sandbox. Do not execute untrusted submissions on a machine containing secrets.
The closed policy language has a smaller execution surface but is not a general
hostile-code isolation guarantee either.

For a public submission service, provide an independently reviewed container/VM
boundary: non-root user, minimal mounts, no credentials, network egress controls,
CPU/memory/process/file limits, timeout and cleanup, and per-run isolation. Such a
service is not included or certified by this package. Provider and Codex tool
permissions must be evaluated separately from game action permissions.

## Records and viewers

Records may contain prompts, responses, private observations, source programs,
notes, errors and images. Retain original evidence privately; create a reviewed
redacted copy for sharing. A replay file's availability does not imply a model
saw it. Do not mount evaluator or other-agent archives into model tools.

HumanView is a local read-only inspection tool, not an authenticated public
hosting service. Keep its loopback binding and content restrictions. Never make
its workspace publicly accessible merely to share a replay. Render untrusted
model text as text, never executable HTML. Exact replay means the task's declared
runtime/state contract, not safe re-execution of arbitrary model source.

Supply provider credentials through documented environment/credential mechanisms,
not task configs, sample records, logs, Git, or artifact filenames. Environment
filtering reduces accidental exposure but does not make arbitrary code safe.

## Reporting issues

Use [GitHub private vulnerability reporting](https://github.com/P90-RushB/ArkArena/security/advisories/new)
for a security issue. Include the SDK version, relevant runtime and task version,
and a minimal reproduction with credentials and private observations removed.
