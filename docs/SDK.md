# ArkArena SDK guide

[简体中文](SDK.zh-CN.md)

Use the Python SDK to control a local match, run model evaluations, and verify
records. Researchers can call the SDK or CLI directly with their own model
provider. The desktop Hall is optional.

## Install the SDK and runtime

Install Python 3.11 or later. Download the wheel, the runtime for your OS, and
the Gomoku task ZIP. The release manifests give the version and SHA-256 of
each file. Keep the task ZIP intact and extract the runtime into your working directory.

- [SDK 0.15.0.dev2 wheel and sdist](https://modelscope.cn/datasets/P90RushB/ArkArena-Releases/resolve/master/sdk/0.15.0.dev2/manifest.json)
- [Research runtimes and task packs](https://modelscope.cn/datasets/P90RushB/ArkArena-Releases/resolve/master/env/0.1.3/manifest.json)

| Platform | SDK runtime executable | Runtime directory |
| --- | --- | --- |
| Windows x64 | `ArkArena-Runtime-Windows-x64/bin/godot.exe` | `ArkArena-Runtime-Windows-x64/runtime` |
| Linux x86-64, glibc 2.38 or newer | `ArkArena-Runtime-Linux-x64/bin/godot` | `ArkArena-Runtime-Linux-x64/runtime` |

The released runtime and task packs use Godot 4.6.3. Extract the Linux tarball
with `tar -xzf` to preserve the executable bit. Linux runtime tests ran on
Ubuntu 24.04 under WSL2. For the Windows Hall 0.1.3
download, you can also use `ArkArenaHall/Godot.exe` and `ArkArenaHall/runtime`
directly. The Python package has offline CI coverage on macOS.

**Windows PowerShell**

```powershell
python -m venv .venv
.venv\Scripts\python.exe -m pip install "./agentark_godot-0.15.0.dev2-py3-none-any.whl[api]"
.venv\Scripts\python.exe -m agentark_godot doctor
```

**Linux shell**

```bash
python3 -m venv .venv
.venv/bin/python -m pip install "./agentark_godot-0.15.0.dev2-py3-none-any.whl[api]"
.venv/bin/python -m agentark_godot doctor
```

For a source checkout use `python -m pip install '.[api]'`. Use the Python
interpreter in your environment in the following commands.

## Run a full match without a model

Get [gomoku_smoke.py](../examples/research/gomoku_smoke.py) from this repository.
It reads each seat's observation, submits nine scripted actions, waits for the
runtime to settle each action, and checks the natural terminal outcome. The
command writes a verified match journal when given a new record path.

**Windows PowerShell**

```powershell
.venv\Scripts\python.exe gomoku_smoke.py ./ArkArena-Runtime-Windows-x64/bin/godot.exe ./ArkArena-Runtime-Windows-x64/runtime ./ArkArena-Task-gomoku-0.1.1-godot4.6.3.zip --record gomoku-record.json
```

**Linux shell**

```bash
.venv/bin/python gomoku_smoke.py ./ArkArena-Runtime-Linux-x64/bin/godot ./ArkArena-Runtime-Linux-x64/runtime ./ArkArena-Task-gomoku-0.1.1-godot4.6.3.zip --record gomoku-record.json
```

You should see a black win at tick 9, with `terminated: true` and
`truncated: false`. To verify and then re-execute the recorded moves in a
fresh runtime, point the following commands at the same runtime and task:

```sh
python -m agentark_godot verify-record gomoku-record.json
python -m agentark_godot replay --godot PATH_TO_EXECUTABLE --project PATH_TO_RUNTIME --task ArkArena-Task-gomoku-0.1.1-godot4.6.3.zip --record gomoku-record.json
```

## Run a model evaluation

Copy [gomoku-evaluation.json](../examples/research/gomoku-evaluation.json) into
your working directory. Paths in it are relative to the config file. On Linux,
set `runtime.executable` and `runtime.project` to the Linux paths in the
table. Keep `runtime.packaged` unset or false. The same `runtime.project`
directory works with both older loose projects and encrypted runtime bundles:
the SDK recognizes `arkarena-runtime.json` and launches its adjacent
`arkarena.pck` automatically. Use the executable supplied with that bundle.
`Arena.launch(project=..., executable=...)`, `doctor`, and the CLI accept this
same layout; existing explicit `packaged`/`main_pack` calls keep their behavior.
The supplied config uses a headless structured observation.
Image-based tasks require their documented graphics and observation settings.

For both `black` and `white`, replace `base_url` with your provider's API base
(typically ending in `/v1`) and set the model ID. Set the API keys in the
environment variables named by `api_key_env`. The `api` extra supports
Chat Completions-compatible providers. The optional `litellm` extra and a
separately installed, authenticated Codex CLI are other supported transports.

```sh
python -m agentark_godot check-eval-config gomoku-evaluation.json
python -m agentark_godot doctor --config gomoku-evaluation.json
python -m agentark_godot evaluate gomoku-evaluation.json --output ./gomoku-run --allow-model-calls
python -m agentark_godot verify-record ./gomoku-run/record.json
```

Use a new local output directory for each run. The first two commands are
offline. The evaluate command calls configured models and may incur charges.
`budget.max_calls` is shared across seats. Record the runtime, task, model
IDs, seed and config when comparing runs. Swap colors when comparing two
models in Gomoku. Treat budget exhaustion and truncation separately from a
natural win or loss.

Schema `agentark.evaluation/0.2` enables durable role workspaces. The
`simple` harness is the default, `simple_agent` adds generic context management,
and `codex_agent` uses per-agent Codex sessions. To export retained material for
the black seat, use:

```sh
python -m agentark_godot export-humanview ./gomoku-run/workspace/agents ./gomoku-black-view --agent black --allow-private-export
```

Open `gomoku-black-view/index.html` locally. The export contains private
retained originals for the chosen role. Review it before sharing. Exact replay
requires matching runtime/task identity and a task that declares replay support.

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
