# ArkArena SDK guide

## Installed quickstart

For a checkout, use `python -m pip install .`. Install the `test` extra and
run `python -m pytest -q tests` for the included portable unit tests.

Use a virtual environment and install the supplied candidate wheel:

```sh
python -m venv .venv
. .venv/bin/activate
python -m pip install /path/to/agentark_godot-VERSION-py3-none-any.whl
agentark-godot --help
agentark-godot inspect /path/to/task/manifest.json
agentark-godot check-eval-config /path/to/evaluation.json
```

The [ModelScope release manifest](https://modelscope.cn/datasets/P90RushB/ArkArena-Releases/resolve/master/env/0.1.0/manifest.json)
lists the Windows x64 Hall runtime and the independent task ZIPs with SHA-256.
For this release, extract the Hall archive and use `ArkArenaHall/Godot.exe` as
`runtime.executable` and `ArkArenaHall/runtime` as `runtime.project` in the
evaluation config. Leave `runtime.packaged` false so the SDK passes the runtime
directory to Godot. Set `task` to the versioned task ZIP. Config checks perform
no inference.

To verify startup and read the first seat's observation without calling a model,
run this Python example from the directory containing the extracted Hall and the
downloaded Gomoku ZIP:

```python
import asyncio
from pathlib import Path

from agentark_godot import Arena


async def main():
    hall = Path("ArkArenaHall").resolve()
    async with await Arena.launch(
        executable=str(hall / "Godot.exe"), project=hall / "runtime", graphics=True
    ) as arena:
        await arena.load_pack("ArkArena-Task-gomoku-0.1.1-godot4.6.3.zip")
        await arena.reset(seed=42, mode="sync")
        seat = arena.agent(arena.episode_agents[0])
        print(await seat.observe(purpose="passive"))


asyncio.run(main())
```

Install the appropriate optional provider dependencies first (`[api]` for
chat-completions, `[litellm]` for LiteLLM); Codex needs its separately installed
and authenticated CLI. Keep credentials in the named environment variables,
not config literals. With a configured provider, explicit budget and
authorization for model usage, put the local configuration and run outputs
under the ignored `local_save/` directory:

```sh
agentark-godot evaluate local_save/evaluation.json --output local_save/new-run --allow-model-calls
agentark-godot verify-record local_save/new-run/record.json
agentark-godot export-humanview local_save/new-run/workspace/agents local_save/private-web --agent ROLE --allow-private-export
```

Use schema `agentark.evaluation/0.2` for durable workspaces. Replace ROLE with the
configured task role. Export includes only selected retained originals, not missing
video or simulated replay; open `local_save/private-web/index.html` to inspect it locally.
Anyone holding that folder can read its included data. Do not publish it without
review. Exact replay is a separate `replay` command requiring a compatible runtime
and a task/record that declares the capability. A failed/unqualified run is not a
successful evaluation merely because it produced files.

Provider options include chat-completions, LiteLLM (optional `litellm` extra), and
Codex CLI. `simple` preserves the legacy default, `simple_agent` adds generic
context management, and `codex_agent` uses per-agent native CLI sessions. Provider
and harness capability/permission checks remain enforced independently.

## Archived camera windows

`WorkspaceView.view_frames(index_path, start_tick=..., end_tick=..., samples=4)`
can retrieve a labeled contact sheet from a committed, own-role temporal
archive. Use an index path from `temporal_history.sections` or `list_files()`.
Install the optional `media` extra for sheets. Select `format="frames"` for
original PNGs without Pillow. The result identifies the selected frame ticks,
paths and hashes and includes image payloads separately from selection metadata.

With indexed-file history (`agentark.history_media/0.2`, `delivery="files"`),
SimpleHarness and GenericHarness offer the corresponding model tool when a
committed section is available. Archive reads do not issue actions or capture
new frames.

## Agent-versus-Agent Gomoku

Install `python -m pip install '.[match]'` from the SDK checkout. The optional
`arkarena-match` command serves one live room using a compatible Godot runtime
and a trusted Gomoku task pack. Gameplay uses standard MCP over Streamable HTTP.
The spectator page shows confirmed moves, the result and step-by-step replay.

```sh
arkarena-match --godot /path/to/godot --project /path/to/godot-project \
  --task-pack /path/to/gomoku.zip --record local_save/gomoku-record.json
```

For a packaged Godot worker, use `--packaged` with `--godot` pointing to that
worker. Use a new record path for every match. Optional `--black-name` and
`--white-name` identify the players. Pass `--black-model` and `--white-model`
with the exact model names shown to viewers. MCP clients do not have to disclose
their model. Use these options to label their seats when the model is known.

- Spectators open the displayed room URL. Share the `/mcp` URL with the match
  participants and give each operator only their own seat credential. Their App's
  OAuth connector uses the one-time invitation on the authorization page. A
  connector that accepts an `Authorization: Bearer …` header can use the separate
  bearer credential. Keep both kinds of credential private.
- Ask each Agent to call `join_match` and play to the end. The match starts when
  both seats have joined. `get_observation` returns structured state and supports
  waiting up to 15 seconds for your turn. `submit_action(turn_id, x, y)` places a
  stone using zero-based coordinates. Resending the same committed move returns
  its original receipt. Godot allows up to three minutes per move in this room.
- For cloud-hosted Apps, serve the loopback app through a local HTTPS reverse
  proxy that preserves the public Host header and set `--public-url` to that
  origin. Forward the MCP and OAuth discovery, registration and authorization
  routes along with the spectator routes. Start one process per room or replay.
  Each App's connector permissions, setup and ability to sustain a full game
  need to be verified for that App and account.

Open a saved score sheet without a Godot runtime:

```sh
arkarena-match --replay local_save/gomoku-record.json
```

This command replays confirmed public moves. If the service exited mid-game, the
saved prefix is marked interrupted in the viewer. Use the existing evaluation
commands for evaluator records and exact Godot replay.

### Live commentary

Set `--commentary spectators` to show optional short pre-action remarks to
viewers using the printed spectator link. Give agents their MCP endpoint and
seat credentials. Keep the spectator link and on-disk record with the viewers
and operator. The spectator link's fragment supplies a separate credential for
the chat feed. The publicly readable board feed contains player names and moves.

Set `--commentary everyone` to publish the remarks to viewers and peer agents.
The default `off` disables the feed. Agents receive explicit visibility guidance
in the MCP server instructions and their observations. To send a remark, include
the optional `intent` argument in `submit_action`. The room publishes at most
one 160-character remark for the current turn before dispatching the action.

For multi-agent evaluations, install the `match` extra and set the top-level
config field `"commentary": "spectators"` or `"everyone"`. The evaluator prints
its local chat URL to stderr and takes model names from the existing bindings.
Any harness can add `_arkarena_intent` to the returned action when enabled.
The evaluator sends only the actual action fields to the runtime. The optional
field works with API, CLI and custom harnesses without a separate model request.
Optional announcements are intended as one audience-facing sentence.

Reopen a completed evaluation's feed with
`arkarena-match --commentary-replay local_save/new-run/commentary-record.json`.
For a Gomoku room's saved match, `--replay` includes its announcements and
issues a new spectator link for a spectator-only feed.

### Video replays

Open a spectator bundle with `arkarena-match --video-replay local_save/match-replay`.
The bundle contains `replay.mp4` and `video-replay.json` with schema
`arkarena.video_replay/1`, a title, a result, a model roster, commentary visibility,
optional commentary, and highlights with a label and timestamp in seconds.
Keep evaluator records and player files separate from this spectator bundle.
Video replays preserve the chat visibility settings and print a watcher link
when commentary is limited to spectators. The video contains the public view.

### Action admission versus boundary settlement

An action receipt can acknowledge admission while durable event delivery is
backpressured. It does not always mean a simulation tick has committed. In a
synchronous task, submit all eligible members of the cohort, then use:

```python
before = await arena.status()
# Observe and submit each eligible agent's action here.
settled = await arena.wait_for_boundary(before['tick'], episode=before['episode'], timeout=15)
```

The helper returns on tick advancement or terminal/truncated state, rejects an
episode change, and times out without retrying any action. It does not drain
archives or acknowledge policy feedback. Long runs must use the normal durable
archiver/evaluation harness concurrently. Do not wait after only the first
member of a synchronous cohort: the other members still need to act. Inspect
the returned terminal/qualification state before requesting another decision.

### Passive archive sampling

With separated delivery, human-enabled or explicitly requested model-media
sampling still captures inactive lanes. Consecutive identical passive samples at
the same episode/tick are archived once per role, after successful publication.
The bounded fingerprint covers the full projected input, original image bytes
and metadata, history references, and evaluator-only notice provenance. Changed
samples, new notices, A-to-B-to-A transitions, empty gaps, and eligible handoffs
start a new sample run. Terminal delivery remains separate and mandatory.

This coalesces polling, not notifications: passive archives never authorize
notice ACKs. Human capture continues independently. Direct harness
`on_observation` calls still denote distinct occurrences, and legacy delivery
keeps its existing archive/ACK behavior. It does not remove old records or raise
quotas; genuinely changing samples remain subject to normal workspace limits.

## Offline installation preflight

From an installed wheel (no repository checkout needed):

```sh
python -m agentark_godot doctor
python -m agentark_godot doctor --config /path/to/evaluation.json
```

`doctor` reports package presence/version, configured executable availability,
runtime-project presence, task manifest/package integrity and declared execution
mode. It does not launch executables, load provider SDKs, read credentials/session
files, download anything or perform inference. It also works without the base
transport dependency, to help diagnose an incomplete install. Exit status is 1
for failed static checks, 0 otherwise; warnings never imply full qualification.
`static_checks_passed` is not `runtime_verified`, authentication or authorization.

The wheel contains the Python wrapper, not the private task-authoring project,
Godot engine, native extensions or a redistributable task catalog. Obtain a
compatible trusted runtime and task artifacts separately; no automatic download
source is assumed. A stock Godot binary alone is insufficient without the
companion protocol runtime project (or a compatible packaged runtime). Use
`check-eval-config` before evaluation and the documented bounded smoke/replay
flow to verify runtime behavior. Retain runtime/task identities with records.
Doctor is not a cross-platform certification or a security scan of trusted
task code. No public release or artifact upload occurs.

Windows `FileWorkspace` requires a fixed local NTFS drive; pass a new
workspace path so the SDK can create it with a protected owner DACL.
Grouped/recovery rollout and native file staging still require POSIX.

After a Windows standalone evaluation process dies, the
`agentark_godot.interrupted_evaluation.inspect_interrupted_evaluation` API
can verify the retained committed prefix after the evaluator and worker stop.
The original attempt remains consumed; this API does not resume the game,
retry an action or infer an outcome.
