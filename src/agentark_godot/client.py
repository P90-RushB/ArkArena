"""Native process owner and correlated protocol client. No gameplay rules here."""
from __future__ import annotations

import asyncio
import base64
import binascii
import hashlib
import inspect
import copy
import json
import math
import os
from pathlib import Path
import secrets
import shutil
import signal
import tempfile
from typing import Any

from websockets.asyncio.server import serve
from websockets.exceptions import ConnectionClosed

from .errors import ActionRejected, ProtocolError, RuntimeFailure
from .admin_audit import AdministrativeAudit, OPERATIONS as ADMIN_OPERATIONS
from .strategy_delivery import validate_delivery_identity
from .runtime_json import NUL_ERROR_CODE, NUL_ERROR_MESSAGE
from ._runtime_launch import project_arguments
from .numeric_json import (PROTOCOL, CODEC, NumericCodecError, encode_frame, decode_frame,
                           MAX_SNAPSHOT_NODES, measure, self_test)

MAX_BYTES = 16 * 1024 * 1024
JOURNAL_TRANSPORT = "agentark.journal_pages/0.2"
RESET_START = "agentark.reset_start/0.1"
MAX_JOURNAL_BYTES = 160 * 1024 * 1024
JOURNAL_PAGE_BYTES = 256 * 1024
# Exact cost of adding trusted task_hash to the nonempty logical journal.
JOURNAL_AUGMENT_BYTES = 79
JOURNAL_AUGMENT_NODES = 2


def _validate_capture_response(result, request, *, manifest, hello, episode=None):
    from .human_render_context import validate_capture, validate_descriptor, require_runtime
    try:
        if validate_descriptor(manifest) is not None:
            require_runtime(manifest, hello)
        validate_capture(result, manifest=manifest, hello=hello,
                         human_requested=request.get('human') is True,
                         agent=request.get('agent'), episode=episode)
    except ValueError as exc:
        raise ProtocolError(str(exc)) from exc


def validate_runtime_options(options):
    if options is None:
        return {}
    if type(options) is not dict or set(options) - {"record_limit_bytes", "delivery_stall_timeout"}:
        raise ValueError("Invalid runtime_options")
    if "record_limit_bytes" in options and (type(options["record_limit_bytes"]) is not int or
            not 65536 <= options["record_limit_bytes"] <= 128 * 1024 * 1024):
        raise ValueError("record_limit_bytes must be an integer between64 KiB and128 MiB")
    if "delivery_stall_timeout" in options and (type(options["delivery_stall_timeout"]) not in (int, float) or
            not math.isfinite(options["delivery_stall_timeout"]) or not .1 <= options["delivery_stall_timeout"] <= 3600):
        raise ValueError("delivery_stall_timeout must be finite and in [0.1,3600] seconds")
    return dict(options)


def validate_transcript_mode(mode):
    """Transcript retention affects diagnostics only, never runtime authority."""
    if type(mode) is not str or mode not in ("full", "diagnostics"):
        raise ValueError("transcript_mode must be 'full' or 'diagnostics'")
    return mode


class Arena:
    """Trusted evaluator connection. Hand AgentView, not Arena, to a harness.

    The transport is local-only, not an untrusted multi-tenant network service.
    Methods are asynchronous; one worker per Arena and many agents per worker.
    """

    def __init__(self, *, transcript_mode: str = "full"):
        self._transcript_mode = validate_transcript_mode(transcript_mode)
        self._transcript_rpc_omitted = 0
        self._transcript_faults_omitted = 0
        self._pending: dict[str, asyncio.Future] = {}
        self._seq = 0
        self._closed = False
        self._ws = None
        self._server = None
        self._process = None
        self._worker_job = None
        self._log = None
        self._tmp = None
        self._marker_windows_cleanup = False
        self._watcher = None
        self._fault_monitor = None
        self._fault = None
        self._structured_diagnostics = False
        self._journal_lock = asyncio.Lock()
        self.runtime_options = {}
        self.episode = ""
        self.graphics = False
        self.episode_agents: tuple[str, ...] = ()
        self.timeout = 10.0
        self.transcript: list[dict[str, Any]] = []
        self._admin_audit = AdministrativeAudit()
        self._admin_pending = {}
        self._admin_received = {}
        self._delivery_coordinator = None
        self._action_submission_counts = {"episode": None, "by_agent": {}, "unscoped_send_attempts": 0, "unscoped_send_completed": 0}

    @classmethod
    async def launch(cls, *, project: str | Path | None = None,
                     executable: str = "godot", graphics: bool = False,
                     timeout: float = 15.0, extra_env: dict[str, str] | None = None,
                     packaged: bool = False, main_pack: str | Path | None = None,
                     runtime_options: dict | None = None,
                     transcript_mode: str = "full") -> Arena:
        # Validate before opening sockets, temp files or a child process. Keep
        # cls() argument-free for existing Arena subclasses.
        transcript_mode = validate_transcript_mode(transcript_mode)
        project_args = project_arguments(project=project, packaged=packaged, main_pack=main_pack)
        process_options = {}
        if not packaged and main_pack is None and project_args[0] == '--main-pack':
            # Distributed packs live at <distribution>/runtime/arkarena.pck.
            # Godot resolves external native bin/ sidecars from the worker cwd.
            process_options['cwd'] = str(Path(project_args[1]).parent.parent)
        self_test()
        self = cls()
        self._marker_windows_cleanup = bool(process_options) and os.name == "nt"
        self._transcript_mode = transcript_mode
        self.runtime_options = validate_runtime_options(runtime_options)
        self.timeout = timeout
        self.graphics = graphics
        self._token = secrets.token_urlsafe(32)
        self._ready = asyncio.get_running_loop().create_future()
        self._tmp = tempfile.TemporaryDirectory(prefix="agentark-godot-")
        self._log = open(Path(self._tmp.name) / "runtime.log", "w+b")
        try:
            # Godot polls WebSocket control frames on its main thread. Bounded
            # synchronous work (including journal encoding) can delay Pongs
            # beyond the library heartbeat deadline. Keep Ping traffic, but let
            # our explicit RPC/startup and process/log supervision decide when
            # this authenticated loopback worker has failed. Close remains bounded.
            self._server = await serve(self._accept, "127.0.0.1", 0,
                                       max_size=MAX_BYTES, max_queue=16,
                                       ping_timeout=None)
            port = self._server.sockets[0].getsockname()[1]
            exe = shutil.which(executable) or executable
            if process_options and ('/' in os.fspath(exe) or '\\' in os.fspath(exe)):
                # Resolve caller-relative executable paths before changing cwd.
                exe = str(Path(exe).resolve())
            argv = [exe, "--audio-driver", "Dummy"]
            if not graphics:
                argv += ["--headless"]
            else:
                argv += ["--rendering-method", "gl_compatibility"]
            argv += project_args
            argv += ["--", "--endpoint", f"ws://127.0.0.1:{port}"]
            allowed = {"PATH", "HOME", "LANG", "LC_ALL", "DISPLAY", "WAYLAND_DISPLAY",
                       "XAUTHORITY", "XDG_RUNTIME_DIR", "SYSTEMROOT", "WINDIR", "TEMP", "TMP",
                       "LD_LIBRARY_PATH", "LIBGL_ALWAYS_SOFTWARE", "MESA_GL_VERSION_OVERRIDE"}
            env = {k:v for k,v in os.environ.items() if k in allowed}
            env.update(extra_env or {})
            # Reserved credentials never appear in command line or transcript.
            env["AGENTARK_GODOT_TOKEN"] = self._token
            env["HOME"] = self._tmp.name
            env["XDG_CONFIG_HOME"] = str(Path(self._tmp.name) / "config")
            env["XDG_DATA_HOME"] = str(Path(self._tmp.name) / "data")
            env["XDG_CACHE_HOME"] = str(Path(self._tmp.name) / "cache")
            if self._marker_windows_cleanup:
                # Packed workers use the distribution cwd for native sidecars,
                # but Godot/driver caches must remain inside disposable storage.
                for key, folder in (("APPDATA", "roaming"), ("LOCALAPPDATA", "local"),
                                    ("PROGRAMDATA", "program")):
                    directory = Path(self._tmp.name) / "appdata" / folder
                    directory.mkdir(parents=True, exist_ok=True)
                    env[key] = str(directory)
            self._process = await asyncio.create_subprocess_exec(
                *argv, stdout=self._log, stderr=self._log, env=env,
                start_new_session=(os.name == "posix"), **process_options)
            if os.name == "nt":
                from ._windows_job import WorkerJob
                self._worker_job = WorkerJob(self._process.pid)
            self._watcher = asyncio.create_task(self._watch_process())
            self._fault_monitor = asyncio.create_task(self._monitor_faults())
            await asyncio.wait_for(asyncio.shield(self._ready), timeout)
            if self.runtime_options and self.hello.get("journal_transport") != JOURNAL_TRANSPORT:
                raise ValueError("Runtime does not support runtime_options/paged journals")
            return self
        except BaseException as primary:
            if not self._marker_windows_cleanup:
                await self.close()
                raise
            try:
                await self.close()
            except BaseException as cleanup_error:
                primary.add_note("Worker cleanup failed (" + type(cleanup_error).__name__ +
                                 "); temporary worker files may remain.")
            raise

    @property
    def transcript_policy(self) -> dict:
        """Honest bounded metadata; not a complete wire transcript in any mode.

        full preserves the historical unbounded non-administrative RPC list.
        diagnostics omits those payloads and keeps at most the latest fatal
        event. Durable own-history, images, journal pages and record/replay
        are independent of this optional evaluator-only diagnostic cache.
        """
        return {"schema": "agentark.transcript_retention/1",
                "mode": self._transcript_mode,
                "complete_wire_transcript": False,
                "administrative_payloads_retained": False,
                "ordinary_rpc_payloads_retained": self._transcript_mode == "full",
                "retained_entries": len(self.transcript),
                "omitted_rpc_entries": self._transcript_rpc_omitted,
                "omitted_fault_entries": self._transcript_faults_omitted}

    def _record_rpc_transcript(self, request, result):
        if self._transcript_mode == "full":
            self.transcript.append({"request": copy.deepcopy(request),
                                    "response": copy.deepcopy(result)})
        else:
            self._transcript_rpc_omitted = min((1 << 63) - 1, self._transcript_rpc_omitted + 1)

    def _record_fault_transcript(self, event):
        row = {"event": copy.deepcopy(event)}
        if self._transcript_mode == "full":
            self.transcript.append(row)
        else:
            self._transcript_faults_omitted = min((1 << 63) - 1,
                self._transcript_faults_omitted + len(self.transcript))
            self.transcript[:] = [row]

    async def _accept(self, ws):
        try:
            hello = decode_frame(await asyncio.wait_for(ws.recv(), 5))
            if (type(hello) is not dict or hello.get("protocol") != PROTOCOL
                    or hello.get("numeric_codec") != CODEC or hello.get("task_sdk") not in ("0.11", "0.12", "0.13")
                    or hello.get("action_runtime") != "agentark.action_runtime/0.2"
                    or hello.get("strategy_delivery") != "agentark.strategy_delivery/0.1"
                    or hello.get("delivery_profile") != "routed_archive_v1"
                    or hello.get("own_event_transport") != "agentark.own_event_pages/0.1"
                    or hello.get("journal_transport") != JOURNAL_TRANSPORT
                    or type(hello.get("token")) is not str
                    or not secrets.compare_digest(hello["token"], self._token) or self._ws is not None):
                await ws.close(1008, "Incompatible or unauthorized peer")
                if not self._ready.done():
                    self._ready.set_exception(ProtocolError("Incompatible or unauthorized runtime hello"))
                return
            from .human_render_context import validate_identity
            validate_identity(hello)
            validate_delivery_identity(hello, task_sdk=hello["task_sdk"])
            from .temporal import validate_temporal_identity
            from .lifecycle import validate_lifecycle_capabilities
            validate_temporal_identity(hello)
            validate_lifecycle_capabilities(hello.get("lifecycle_capabilities"), task_sdk=hello["task_sdk"])
            self._ws = ws
            self.hello = {k: v for k, v in hello.items() if k != "token"}
            self._structured_diagnostics = hello.get("structured_diagnostics") == "agentark.runtime_diagnostics/0.1"
            if not self._ready.done():
                self._ready.set_result(self.hello)
            async for raw in ws:
                msg = decode_frame(raw)
                if isinstance(msg, dict) and msg.get("event") == "runtime_fault":
                    if not self._structured_diagnostics or msg.get("schema") != "agentark.runtime_diagnostics/0.1" or msg.get("fatal") is not True:
                        raise ProtocolError("Malformed runtime diagnostic")
                    self._record_fault_transcript(msg)
                    self._fault = RuntimeFailure("Structured fatal runtime fault; worker recycle required",
                                                 code="runtime_fault", diagnostic=msg.get("diagnostic"),
                                                 outcome_uncertain=bool(msg.get("outcome_uncertain", True)))
                    self._fail_pending(self._fault)
                    self._kill_worker()
                    continue
                if not isinstance(msg, dict) or not isinstance(msg.get("id"), str):
                    raise ProtocolError("Malformed response")
                future = self._pending.pop(msg["id"], None)
                if future is not None and not future.done():
                    if msg["id"] in self._admin_pending:
                        data = raw.encode("utf-8") if type(raw) is str else raw
                        self._admin_received[msg["id"]] = {"byte_length": len(data),
                            "wire_sha256": hashlib.sha256(data).hexdigest()}
                    future.set_result(msg)
        except asyncio.CancelledError:
            raise
        except ConnectionClosed:
            # A process exit/ordinary disconnection is uncertain transport loss,
            # not evidence that the peer sent malformed numeric bytes.
            error = self._fault or RuntimeFailure("Runtime disconnected; action outcome may be uncertain")
            if not self._ready.done():
                self._ready.set_exception(error)
            if ws is self._ws:
                self._fault = error
                self._fail_pending(error)
                self._kill_worker()
        except Exception as exc:
            error = ProtocolError("Malformed or incompatible numeric transport")
            if not self._ready.done():
                self._ready.set_exception(error)
            if ws is self._ws:
                self._fault = self._fault or RuntimeFailure("Transport failed; worker recycle required",
                                                          code="invalid_transport", outcome_uncertain=True)
                self._fail_pending(self._fault)
                self._kill_worker()
            await ws.close(getattr(exc, "close_code", 1002), "invalid_numeric_transport")
        finally:
            if ws is self._ws:
                self._fail_pending(RuntimeFailure("Runtime disconnected; action outcome may be uncertain"))

    def _fail_pending(self, exc):
        for future in self._pending.values():
            if not future.done():
                future.set_exception(exc)
        self._pending.clear()

    async def _watch_process(self):
        code = await self._process.wait()
        error = self._fault or RuntimeFailure(f"Runtime exited ({code}); inspect evaluator-only runtime log", code="process_exit")
        if not self._closed:
            self._fault = error
        if not self._ready.done():
            self._ready.set_exception(error)
        self._fail_pending(error)

    async def _monitor_faults(self):
        # Incremental reader has a separate file position from the process writer.
        tail = b""
        with open(self._log.name, "rb") as reader:
            while not self._closed and self._process.returncode is None:
                chunk = reader.read(65536)
                # Native v0.4 startup deliberately exercises Logger before ready.
                # A failed startup still fails on exit/handshake timeout; do not
                # kill its diagnostic sentinel from a concurrent stderr reader.
                if self._ready.done() and not self._structured_diagnostics and b"ERROR:" in tail + chunk:
                    self._fault = RuntimeFailure("Task/runtime error diagnostic; worker stopped, outcome uncertain")
                    self._fail_pending(self._fault)
                    if self._process.returncode is None:
                        try:
                            if os.name == "posix": os.killpg(self._process.pid, signal.SIGKILL)
                            else: self._process.kill()
                        except ProcessLookupError:
                            pass
                    return
                tail = (tail + chunk)[-64:]
                if reader.tell() > 16 * 1024 * 1024:
                    self._fault = RuntimeFailure("Runtime log limit exceeded; worker stopped")
                    self._fail_pending(self._fault)
                    try: self._process.kill()
                    except ProcessLookupError: pass
                    return
                await asyncio.sleep(.02)

    def _kill_worker(self):
        if self._process is not None and self._process.returncode is None:
            try:
                if os.name == "posix":
                    os.killpg(self._process.pid, signal.SIGKILL)
                else:
                    self._process.kill()
            except ProcessLookupError:
                pass

    def runtime_log(self) -> str:
        if self._log is None or self._log.closed:
            return getattr(self, "_last_log", "")
        self._log.flush()
        self._log.seek(0)
        return self._log.read().decode("utf-8", "replace")

    async def request(self, op: str, **params) -> dict:
        if self._fault:
            raise self._fault
        if self._closed or self._ws is None:
            raise RuntimeFailure("Arena is not connected")
        try:
            request, raw = self._prepare_request(op, params)
        except BaseException:
            if op in ADMIN_OPERATIONS:
                self._admin_audit.record({"op": op, "id": str(self._seq + 1)}, "known_unsent")
            raise
        return await self._submit_request(request, raw)

    async def _coordinated_request(self, op: str, *, authority_episode=None, **params) -> dict:
        """Supported public authority paths share durable evaluation's reset fence.

        Raw request() remains an explicitly trusted low-level escape hatch; a
        caller bypassing this fence concurrently cannot claim durable atomicity.
        Administrative archiver/temporal child tasks intentionally do not use it.
        """
        coordinator = self._delivery_coordinator
        if coordinator is None:
            return await self.request(op, **params)
        # Introducing a coordinator wait must not weaken request()'s existing
        # before-first-await input freeze. Validate exact numeric kinds and bounds
        # before cloning; no request ID/admission is spent while waiting.
        measure({"id": str(self._seq + 1), "op": op, **params}, frame=True)
        params = copy.deepcopy(params)
        episode = self.episode if authority_episode is None else authority_episode
        entered_authority = False
        try:
            async with coordinator.authority(episode):
                entered_authority = True
                return await self.request(op, **params)
        except RuntimeFailure as exc:
            # A stale public action is a known rejection, not a worker failure.
            # Translate only context ENTRY rejection before request() is called;
            # internal authority users, other operations and in-flight/uncertain
            # failures retain their original RuntimeFailure and are never retried.
            if (not entered_authority and authority_episode is not None
                    and op in ("act", "report_error")
                    and exc.code == "evaluation_episode_reset"
                    and exc.outcome_uncertain is False):
                raise ActionRejected(exc.code,
                    "Bound action was not sent because its evaluation episode changed") from exc
            raise

    def _prepare_request(self, op: str, params: dict):
        # The entire frame is checked before pending registration or any send.
        request = {"id": str(self._seq + 1), "op": op, **params}
        raw = encode_frame(request).decode("utf-8")
        # Freeze the exact checked logical request before the first await. A
        # caller may retain/mutate its objects while the RPC is in flight;
        # transcript copying must not then traverse unchecked replacement data.
        request = copy.deepcopy(request)
        self._seq += 1
        return request, raw

    @property
    def administrative_audit(self):
        """Bounded metadata with explicit omissions, not a full wire transcript."""
        return self._admin_audit.snapshot()

    @property
    def action_submission_counts(self):
        """Actual wire send attempts/completions, not acceptance or game effects."""
        return copy.deepcopy(self._action_submission_counts)

    def _count_action_send(self, request, stage):
        if request.get("op") != "act":
            return
        counts = self._action_submission_counts
        agent = request.get("agent")
        if request.get("episode") == counts["episode"] and agent in counts["by_agent"]:
            row, key = counts["by_agent"][agent], stage
        else:
            row, key = counts, "unscoped_" + stage
        row[key] = min((1 << 63) - 1, row[key] + 1)

    async def _submit_request(self, request: dict, raw: str) -> dict:
        # Bind human response validation to the request's selected task/episode,
        # never to a status read performed after an asynchronous draw.
        capture_manifest = getattr(self, "task_manifest", {})
        capture_hello = getattr(self, "hello", None)
        capture_episode = self.episode or None
        future = asyncio.get_running_loop().create_future()
        ident = request["id"]
        admin = request["op"] in ADMIN_OPERATIONS
        sent = None
        if admin:
            data = raw.encode("utf-8")
            sent = {"byte_length": len(data), "wire_sha256": hashlib.sha256(data).hexdigest()}
            self._admin_pending[ident] = True
        self._pending[ident] = future
        result = None
        outcome = "uncertain"
        try:
            self._count_action_send(request, "send_attempts")
            await self._ws.send(raw)
            self._count_action_send(request, "send_completed")
            try:
                result = await asyncio.wait_for(future, self.timeout)
            except TimeoutError as exc:
                await self.close()
                raise RuntimeFailure("RPC timed out; action outcome uncertain, do not retry", code="rpc_timeout") from exc
            if self._fault:
                raise self._fault
            # Validate original complete transport bytes, not an approximate
            # re-encoding of the result after dropping id/ok/envelope overhead.
            temporal_cap = {"temporal_page": 2097152, "temporal_receipts": 65536}.get(request["op"])
            received = self._admin_received.get(ident)
            if temporal_cap is not None and received is not None and received["byte_length"] > temporal_cap:
                self._fault = ProtocolError("Temporal complete reply exceeds negotiated byte limit")
                self._fail_pending(self._fault)
                self._kill_worker()
                raise self._fault
            log = self.runtime_log()
            if not self._structured_diagnostics and "ERROR:" in log:
                await self.close()
                raise RuntimeFailure("Task/runtime error diagnostic; worker closed, outcomes may be uncertain")
            if request["op"] == "observe" and result.get("ok"):
                try:
                    _validate_capture_response(result.get("result", {}), request,
                        manifest=capture_manifest, hello=capture_hello, episode=capture_episode)
                except ProtocolError as exc:
                    self._fault = exc
                    self._fail_pending(exc)
                    self._kill_worker()
                    raise
            outcome = "completed" if result.get("ok") else "known_rejected"
            if not admin:
                self._record_rpc_transcript(request, result)
            if not result.get("ok"):
                raise ActionRejected(result.get("error", "unknown"), result.get("message", ""))
            return result.get("result", {})
        finally:
            self._pending.pop(ident, None)
            if admin:
                self._admin_audit.record(request, outcome, result=result, sent=sent,
                                         received=self._admin_received.pop(ident, None))
                self._admin_pending.pop(ident, None)

    async def load(self, manifest: str | Path, *, pack: str | Path | None = None,
                   replay_only: bool = False) -> dict:
        from .packages import read_manifest, tree_identity, inspect_pack
        import hashlib
        if self._delivery_coordinator is not None and getattr(self._delivery_coordinator, 'temporal', None) is not None:
            raise ActionRejected('temporal_closure_required',
                'Task replacement requires closing the active durable evaluation context')
        manifest_path = Path(manifest).resolve()
        data, manifest_sha256 = read_manifest(manifest_path)
        if type(replay_only) is not bool or (replay_only and data.get('determinism') != 'exact_same_runtime'):
            raise ValueError('Replay-only load requires an exact replay task')
        if tuple(map(int,data.get('min_task_sdk','0.1').split('.'))) > tuple(map(int,self.hello.get('task_sdk','0.1').split('.'))):
            raise ValueError('Runtime Task SDK is too old for this task')
        from .human_render_context import require_runtime
        require_runtime(data, self.hello)
        from .lifecycle import require_runtime_lifecycle
        require_runtime_lifecycle(data, self.hello)
        if 'roster' in data and self.hello.get('roster') != 'agentark.roster/0.1':
            raise ValueError('Runtime does not support configurable episode rosters')
        if 'presentation' in data and data['presentation']['schema'] not in self.hello.get('presentation_schemas', [self.hello.get('presentation')]):
            raise ValueError('Runtime does not support task presentation schema')
        if 'temporal_capture' in data:
            from .temporal import validate_temporal_identity
            validate_temporal_identity(self.hello)
            if getattr(self, 'graphics', False) is not True and not (replay_only and data.get('native_replay') == 'fixed_step_isolated_v1'):
                raise ValueError('Temporal capture requires graphics')
        if data.get('simulation','explicit_state') not in self.hello.get('simulation_profiles',['explicit_state']):
            raise ValueError('Runtime does not support task simulation profile')
        if pack:
            packaged_data = inspect_pack(pack)
            if packaged_data != data:
                raise ValueError("Manifest does not match package")
            candidate_hash = hashlib.sha256(Path(pack).read_bytes()).hexdigest()
        else:
            candidate_hash = tree_identity(manifest_path)
        result = await self.request("load", manifest=str(manifest_path),
                                    manifest_data=data, manifest_sha256=manifest_sha256,
                                    pack=str(Path(pack).resolve()) if pack else "")
        self.task_hash = candidate_hash
        self.task_manifest = copy.deepcopy(data)
        self._replay_only = replay_only
        self.episode_agents = ()
        return result

    async def load_pack(self, path: str | Path, *, replay_only: bool = False) -> dict:
        if type(replay_only) is not bool:
            raise ValueError("replay_only must be a boolean")
        from .packages import inspect_pack
        data = inspect_pack(path)
        manifest = Path(self._tmp.name) / "task-manifest.json"
        manifest.write_text(json.dumps(data))
        return await self.load(manifest, pack=path, **({'replay_only': True} if replay_only else {}))

    async def reset(self, *, seed: int = 0, mode: str = "sync", config: dict | None = None,
                    runtime_options: dict | None = None, reset_start_timeout: float = 300.0) -> dict:
        """Reset; negotiated async startup follows all old-evidence/local preflight.

        reset_start_timeout is an operational prepare-to-start budget (1..3600s),
        distinct from RPC and gameplay deadlines. It never grants time to submit
        actions after return, and legacy runtimes retain their one-phase behavior.
        """
        if (type(reset_start_timeout) not in (int, float) or not 1 <= reset_start_timeout <= 3600
                or not math.isfinite(reset_start_timeout)):
            raise ValueError("reset_start_timeout must be finite seconds between 1 and 3600")
        if getattr(self, '_replay_only', False):
            raise ValueError('Arena was loaded for evaluator replay only')
        if type(seed) is not int or not -(1 << 63) <= seed < (1 << 63):
            raise ValueError("seed must be a signed64-bit integer")
        from .roster import resolve_agents, normalize_roster_config
        if config is not None and type(config) is not dict:
            raise ValueError("config must be a dictionary")
        # Validate before roster normalization can clone caller containers.
        encode_frame({"id": str(self._seq + 1), "op": "reset", "seed": str(seed),
                      "mode": mode, "config": {} if config is None else config})
        expected_agents = None
        if hasattr(self, "task_manifest"):
            expected_agents = resolve_agents(self.task_manifest, config)
            config = normalize_roster_config(self.task_manifest, config)
            from .temporal import validate_temporal_capture, validate_native_profile
            from .presentation import resolve_presentation
            from .lifecycle import STOP_LIFECYCLE_SCHEMA, is_native_input_barrier, validate_native_input_barrier_profile
            temporal = validate_temporal_capture(self.task_manifest, config)
            native_barrier = is_native_input_barrier(self.task_manifest)
            requested_stop = self.task_manifest.get('lifecycle', {}).get('schema') == STOP_LIFECYCLE_SCHEMA
            if native_barrier:
                validate_native_input_barrier_profile(self.task_manifest, config)
                if mode != 'sync':
                    raise ValueError('Native input barrier reset requires sync mode')
            if requested_stop:
                validate_native_profile(self.task_manifest, config)
                if mode != 'async':
                    raise ValueError('Requested-stop reset requires async mode')
            if temporal is not None and (mode != ('sync' if native_barrier else 'async') or getattr(self, 'graphics', False) is not True):
                raise ValueError('Temporal reset requires sync graphics' if native_barrier else 'Temporal reset requires async graphics')
            # Match the runtime's opt-in-only presentation preflight. Legacy0.1
            # tasks keep their existing task-owned config validation/rejection.
            if (temporal is not None or requested_stop or native_barrier
                    or self.task_manifest.get('presentation', {}).get('schema') == 'agentark.presentation/0.2'):
                selected = resolve_presentation(self.task_manifest, config)
                if selected.temporal_channel is not None and temporal is None:
                    raise ValueError('Undeclared temporal presentation channel')
        options = validate_runtime_options(self.runtime_options if runtime_options is None else runtime_options)
        paged = self.hello.get("journal_transport") == JOURNAL_TRANSPORT
        if options and not paged:
            raise ValueError("Runtime does not support runtime_options/paged journals")
        # Fence coordinated lanes before taking the shared lease lock: pause()
        # must be able to finish/release an already-active archiver lease.
        staged = mode == "async" and self.hello.get("reset_start") == RESET_START
        if staged and not paged:
            raise ProtocolError("Reset-start capability requires paged journals")
        operation = "reset_prepare" if staged else "reset"
        params = {"seed": str(seed), "mode": mode, "config": config or {},
                  **({"runtime_options": options, "journal_transport": JOURNAL_TRANSPORT} if paged else {}),
                  **({"start_timeout_seconds": reset_start_timeout} if staged else {})}
        encode_frame({"id": str(self._seq + 1), "op": operation, **params})
        # Roster normalization is intentionally shallow. Freeze the complete
        # already-validated JSON payload before either coordinator or journal
        # lock can await; retained caller containers cannot alter this reset.
        # Exact built-in JSON kinds were checked above, so no custom copy hooks
        # run and no request ID or mutation admission is consumed by this copy.
        params = copy.deepcopy(params)
        coordinator = self._delivery_coordinator
        if coordinator is not None:
            coordinator.validate_reset_roster(expected_agents)
            await coordinator.before_reset()
        confirmed = False
        try:
            async with self._journal_lock:
                result = await self.request(operation, **params)
                confirmed = True
                if staged:
                    self._validate_reset_preparation(result, expected_agents, reset_start_timeout)
                    preparation = result
                    loop = asyncio.get_running_loop()
                    deadline = loop.time() + reset_start_timeout
                    start_attempted = False
                    try:
                        async with asyncio.timeout_at(deadline):
                            await self._hydrate_reset_previous(preparation, paged, coordinator)
                            if coordinator is not None:
                                await coordinator.before_reset_start(preparation)
                            # Cooperative timeout cannot preempt synchronous local IO. Check
                            # immediately before the only mutating activation submission too.
                            if loop.time() >= deadline:
                                raise TimeoutError("Prepared reset deadline expired before start")
                            start_attempted = True
                            result = await self.request("reset_start", episode=preparation["next_episode"],
                                                        token=preparation["token"])
                            if (type(result) is not dict or result.get("episode") != preparation["next_episode"]
                                    or result.get("agents") != preparation["agents"] or result.get("mode") != "async"
                                    or type(result.get("tick")) is not int or result["tick"] != 0
                                    or result.get("previous_episode") != {}):
                                raise ProtocolError("Activated reset differs from its prepared identity")
                            result["previous_episode"] = preparation["previous_episode"]
                    except TimeoutError as exc:
                        raise RuntimeFailure("Prepared reset deadline expired; worker recycle required",
                            code="reset_start_timeout", outcome_uncertain=start_attempted) from exc
                else:
                    await self._hydrate_reset_previous(result, paged, coordinator)
                self._confirm_episode_roster(result, expected_agents)
            if coordinator is not None:
                await coordinator.reset_ready(result)
            return result
        except ActionRejected as exc:
            if not confirmed:
                if coordinator is not None:
                    await coordinator.reset_rejected()
            else:
                self._dispose_journal_worker()
                if coordinator is not None:
                    await coordinator.reset_failed(exc)
            raise
        except BaseException as exc:
            # Uncertain reset or failed old-history hydration cannot expose a
            # usable new world or downgrade a configured durable coordinator.
            self._dispose_journal_worker()
            if coordinator is not None:
                await coordinator.reset_failed(exc)
            raise

    def _validate_reset_preparation(self, result, expected_agents, timeout):
        from .strategy_delivery import validate_episode, validate_roster
        if (type(result) is not dict or set(result) != {"schema", "next_episode", "agents", "mode", "token",
                "start_timeout_seconds", "previous_episode"} or result.get("schema") != RESET_START
                or result.get("mode") != "async" or type(result.get("token")) is not str
                or len(result["token"]) != 64 or any(c not in "0123456789abcdef" for c in result["token"])
                or type(result.get("start_timeout_seconds")) not in (int, float)
                or result["start_timeout_seconds"] != timeout or type(result.get("previous_episode")) is not dict):
            raise ProtocolError("Malformed reset preparation")
        validate_episode(result["next_episode"])
        validate_roster(result["agents"])
        if expected_agents is not None and result["agents"] != expected_agents:
            raise ProtocolError("Prepared reset roster differs from task resolver")
        previous = result["previous_episode"]
        if previous and previous.get("episode") == result["next_episode"]:
            raise ProtocolError("Prepared reset reused its previous episode")

    async def _hydrate_reset_previous(self, result, paged, coordinator):
        previous = result.get("previous_episode")
        if previous and (type(previous) is not dict or
                         type(previous.get("artifact_final_seq")) is not int or
                         not 0 <= previous["artifact_final_seq"] <= 2**63 - 1):
            raise ProtocolError("Malformed previous artifact closure cursor")
        if coordinator is not None:
            await coordinator.reset_confirmed(result)
        if previous:
            if type(previous) is not dict:
                raise ProtocolError("Malformed previous episode")
            frozen = {key: copy.deepcopy(value) for key, value in previous.items()
                      if key != "journal"}
            async def before_release(journal):
                self._attach_task_hash(journal)
                if coordinator is not None:
                    await coordinator.hydrate_previous(journal, frozen)
            if paged:
                descriptor = previous.pop("journal_snapshot", None)
                if type(descriptor) is not dict or descriptor.get("episode") != previous.get("episode"):
                    raise ProtocolError("Previous journal episode mismatch")
                previous["journal"] = await self._read_journal_snapshot(descriptor, before_release=before_release)
            else:
                await before_release(previous["journal"])
            if coordinator is None:
                previous["delivery_closure"] = {"durable": False,
                    "disposition": "in_memory_only_no_archive_ack"}

    def _confirm_episode_roster(self, result, expected_agents):
        """Only after acknowledged reset + previous-journal hydration succeed.

        Raw request("reset") is a low-level escape hatch and does not manage this
        cache. Verified replay explicitly confirms its own reset result here.
        """
        self.episode = result.get("episode", "")
        if expected_agents is None:  # Legacy/mock transports without loaded metadata.
            return
        if type(result.get("agents")) is not list or result["agents"] != expected_agents:
            raise ProtocolError("Confirmed episode roster disagrees with task resolver")
        self.episode_agents = tuple(expected_agents)
        self.episode = result["episode"]
        if self._action_submission_counts["episode"] != self.episode:
            self._action_submission_counts = {"episode": self.episode,
                "by_agent": {agent: {"send_attempts": 0, "send_completed": 0} for agent in self.episode_agents},
                "unscoped_send_attempts": 0, "unscoped_send_completed": 0}

    def agent(self, agent_id: str) -> AgentView:
        return AgentView(self, agent_id)

    async def status(self) -> dict:
        return await self.request("status")

    async def wait_for_boundary(self, after_tick: int, *, episode: str | None = None,
                                timeout: float = 15.0, poll_interval: float = .01) -> dict:
        """Wait for tick advancement or terminal state in the expected episode.

        Action admission is not boundary settlement. Submit the complete sync
        cohort before waiting. This does not acknowledge/drain durable archives
        or policy feedback: run the normal archiver alongside long evaluations.
        Timeout/cancellation never retry the action or change simulation state.
        """
        if type(after_tick) is not int or after_tick < 0:
            raise ValueError("after_tick must be a nonnegative integer")
        for name, value in (("timeout", timeout), ("poll_interval", poll_interval)):
            if type(value) not in (int, float) or not math.isfinite(value) or value <= 0:
                raise ValueError(name + " must be positive and finite")
        expected = self.episode if episode is None else episode
        if not isinstance(expected, str) or not expected:
            raise ValueError("An active episode is required")
        async with asyncio.timeout(timeout):
            while True:
                status = await self.status()
                if status.get("episode") != expected:
                    raise RuntimeFailure("Episode changed while waiting for boundary",
                                         code="episode_changed")
                if status["tick"] > after_tick or status.get("terminated") or status.get("truncated"):
                    return status
                await asyncio.sleep(poll_interval)

    async def own_events_status(self) -> dict:
        return await self.request("own_events_status", episode=self.episode)

    async def own_events_begin(self, cursors) -> dict:
        return await self.request("own_events_begin", episode=self.episode, cursors=cursors)

    async def own_events_page(self, lease_id, index) -> dict:
        return await self.request("own_events_page", lease_id=lease_id, index=index)

    async def own_events_ack(self, lease_id, sha256, prefixes) -> dict:
        return await self.request("own_events_ack", lease_id=lease_id, sha256=sha256, prefixes=prefixes)

    async def own_events_release(self, lease_id) -> dict:
        return await self.request("own_events_release", lease_id=lease_id)

    async def temporal_status(self) -> dict:
        from .temporal import validate_status
        return validate_status(await self.request("temporal_status", episode=self.episode),
                               episode=self.episode, agents=self.episode_agents or None)

    async def temporal_begin(self, agent, channel, archive_binding) -> dict:
        from .temporal import validate_binding, validate_begin, _identifier
        from .strategy_delivery import validate_roster
        validate_roster([agent]); _identifier(channel)
        validate_binding(archive_binding, agent=agent)
        return validate_begin(await self.request("temporal_begin", episode=self.episode,
            agent=agent, channel=channel, archive_binding=archive_binding),
            episode=self.episode, agent=agent, channel=channel, binding=archive_binding)

    async def temporal_page(self, lease_id, index) -> dict:
        from .temporal import validate_page, _hex, _int
        _hex(lease_id); _int(index, 0, 1023)
        return validate_page(await self.request("temporal_page", episode=self.episode,
            lease_id=lease_id, index=index), episode=self.episode, lease_id=lease_id, index=index)

    async def temporal_ack(self, lease_id, page_digest, through_seq, archive_receipt) -> dict:
        from .temporal import validate_archive_receipt, validate_ack, _hex, _int
        _hex(lease_id); _hex(page_digest); _int(through_seq, 1, 1024)
        validate_archive_receipt(archive_receipt)
        value = validate_ack(await self.request("temporal_ack", episode=self.episode,
            lease_id=lease_id, page_digest=page_digest, through_seq=through_seq,
            archive_receipt=archive_receipt), episode=self.episode, lease_id=lease_id)
        if value['page_digest'] != page_digest or value['acknowledged_through'] != through_seq:
            raise ProtocolError("Temporal ACK does not match request")
        return value

    async def temporal_receipts(self, lease_id, index) -> dict:
        from .temporal import validate_receipts, _hex, _int
        _hex(lease_id); _int(index, 0, 1023)
        return validate_receipts(await self.request("temporal_receipts", episode=self.episode,
            lease_id=lease_id, index=index), episode=self.episode, lease_id=lease_id, index=index)

    async def temporal_commit(self, lease_id, manifest_digest, archive_digest) -> dict:
        from .temporal import validate_commit, _hex
        _hex(lease_id); _hex(manifest_digest); _hex(archive_digest)
        value = validate_commit(await self.request("temporal_commit", episode=self.episode,
            lease_id=lease_id, manifest_digest=manifest_digest, archive_digest=archive_digest),
            episode=self.episode, archive_digest=archive_digest)
        if value['manifest_digest'] != manifest_digest:
            raise ProtocolError("Temporal commit manifest mismatch")
        return value

    async def temporal_release(self, lease_id) -> dict:
        from .temporal import validate_release, _hex
        _hex(lease_id)
        return validate_release(await self.request("temporal_release", episode=self.episode,
            lease_id=lease_id), episode=self.episode, lease_id=lease_id)

    async def abort(self) -> dict:
        return await self._coordinated_request("abort")

    async def artifacts(self, *, after_seq: int = 0) -> dict:
        """Trusted publisher cursor; NOT an agent-facing discovery capability."""
        if type(after_seq) is not int or after_seq < 0:
            raise ValueError("after_seq must be a nonnegative integer")
        return await self.request("artifacts", after_seq=after_seq)

    async def acknowledge_artifacts(self, up_to: int) -> dict:
        """Release outbox content only after all audience copies are durable."""
        if type(up_to) is not int or up_to < 0:
            raise ValueError("up_to must be a nonnegative integer")
        return await self.request("ack_artifacts", up_to=up_to)

    async def journal(self, *, before_release=None) -> dict:
        """Read validated evidence; an optional trusted sink runs before lease release.

        The sink receives the complete identity-checked, task-hash-attached journal.
        It must not mutate it or grant model access. Sink completion only confirms
        its own persistence: release can still fail, fault the worker and raise.
        A cancelled sink must settle any disk transaction it started before raising.
        """
        if before_release is not None and not callable(before_release):
            raise TypeError("before_release must be a trusted callable")
        async def retain(journal):
            self._attach_task_hash(journal)
            if before_release is not None:
                value = before_release(journal)
                if inspect.isawaitable(value):
                    await value
        async with self._journal_lock:
            try:
                result = await self.request("journal", **({"journal_transport": JOURNAL_TRANSPORT}
                    if self.hello.get("journal_transport") == JOURNAL_TRANSPORT else {}))
            except ActionRejected:
                raise
            except BaseException:
                if self.hello.get("journal_transport") == JOURNAL_TRANSPORT:
                    self._dispose_journal_worker()
                raise
            if self.hello.get("journal_transport") == JOURNAL_TRANSPORT:
                result = await self._read_journal_snapshot(result, before_release=retain)
            else:
                await retain(result)
            return result

    def _validate_journal_identity(self, journal):
        sdk = self.hello.get("task_sdk")
        validate_delivery_identity(journal, task_sdk=sdk)
        from .temporal import validate_temporal_identity
        validate_temporal_identity(journal)
        from .human_render_context import validate_identity
        try:
            validate_identity(journal)
        except ValueError as exc:
            self._dispose_journal_worker()
            raise ProtocolError(str(exc)) from exc
        if (type(journal) is not dict or "task_hash" in journal or journal.get("protocol") != PROTOCOL
                or journal.get("numeric_codec") != CODEC or journal.get("task_sdk") != sdk
                or journal.get("delivery_disposition") not in ("live", "no_external_consumer")
                or any(journal.get(key) != self.hello.get(key)
                       for key in ("runtime_hash", "engine", "fixed_dt", "physics_settings", "lifecycle", "lifecycle_capabilities",
                                   "action_runtime", "strategy_delivery", "delivery_profile", "own_event_transport", "delivery_limits", "journal_transport", "human_render_context"))):
            self._dispose_journal_worker()
            raise ProtocolError("Journal identity differs from accepted runtime profile")

    def _attach_task_hash(self, journal):
        self._validate_journal_identity(journal)
        task_hash = getattr(self, "task_hash", None)
        if (type(task_hash) is not str or len(task_hash) != 64
                or any(c not in "0123456789abcdef" for c in task_hash)):
            self._dispose_journal_worker()
            raise ProtocolError("Invalid trusted task identity")
        # Runtime admission and paged decoding reserve this exact79-byte/2-node
        # cost once. Inline journals already fit the much smaller RPC cap.
        journal["task_hash"] = task_hash

    def _dispose_journal_worker(self):
        failure = RuntimeFailure("Journal snapshot cleanup unconfirmed; worker recycle required",
                                 code="journal_release_failed", outcome_uncertain=True)
        self._fault = self._fault or failure
        self._fail_pending(self._fault)
        self._kill_worker()

    async def _read_journal_snapshot(self, descriptor: dict, *, before_release=None) -> dict:
        """Validate complete evidence and release its lease, including cancellation."""
        if (type(descriptor) is not dict or type(descriptor.get("snapshot_id")) is not str or
                not 1 <= len(descriptor["snapshot_id"]) <= 256):
            self._dispose_journal_worker()
            raise ProtocolError("Invalid journal snapshot identity; worker disposed")
        primary = None
        try:
            journal = await self._assemble_journal_snapshot(descriptor)
            if before_release is not None:
                await before_release(journal)
            return journal
        except BaseException as exc:
            primary = exc
            raise
        finally:
            async def release():
                result = await self.request("journal_release", snapshot_id=descriptor["snapshot_id"])
                if result != {"released": True}:
                    raise ProtocolError("Invalid journal snapshot release")
            # A healthy complete snapshot uses the caller's ordinary RPC budget.
            # A fixed two-second deadline can expire while another Arena is doing
            # bounded synchronous work on the shared event loop. Error/cancel
            # cleanup remains short; neither path retries an uncertain release.
            release_timeout = self.timeout if primary is None else min(self.timeout, 2.0)
            cleanup = asyncio.create_task(asyncio.wait_for(release(), release_timeout))
            # Retrieve exceptions even if a second cancellation interrupts cleanup.
            cleanup.add_done_callback(lambda task: None if task.cancelled() else task.exception())
            try:
                await asyncio.shield(cleanup)
            except BaseException as cleanup_error:
                cleanup.cancel()
                self._dispose_journal_worker()
                if primary is not None:
                    primary.add_note("Journal snapshot release unconfirmed; worker disposed")
                elif isinstance(cleanup_error, asyncio.CancelledError):
                    raise
                else:
                    raise self._fault from cleanup_error

    async def _assemble_journal_snapshot(self, descriptor: dict) -> dict:
        if (type(descriptor) is not dict or descriptor.get("schema") != JOURNAL_TRANSPORT or descriptor.get("numeric_codec") != CODEC or
                type(descriptor.get("snapshot_id")) is not str or not 1 <= len(descriptor["snapshot_id"]) <= 256 or
                type(descriptor.get("byte_length")) is not int or not 1 <= descriptor["byte_length"] <= MAX_JOURNAL_BYTES - JOURNAL_AUGMENT_BYTES or
                type(descriptor.get("episode")) is not str or
                type(descriptor.get("page_bytes")) is not int or descriptor["page_bytes"] != JOURNAL_PAGE_BYTES or type(descriptor.get("page_count")) is not int or
                descriptor["page_count"] != (descriptor["byte_length"] + JOURNAL_PAGE_BYTES - 1) // JOURNAL_PAGE_BYTES or
                type(descriptor.get("sha256")) is not str or len(descriptor["sha256"]) != 64 or
                any(c not in "0123456789abcdef" for c in descriptor["sha256"])):
            raise ProtocolError("Invalid journal snapshot descriptor")
        snapshot_id = descriptor["snapshot_id"]
        data = bytearray()
        for index in range(descriptor["page_count"]):
            page = await self.request("journal_page", snapshot_id=snapshot_id, index=index)
            size = min(JOURNAL_PAGE_BYTES, descriptor["byte_length"] - len(data))
            if (type(page) is not dict or page.get("schema") != JOURNAL_TRANSPORT or page.get("numeric_codec") != CODEC or
                    page.get("snapshot_id") != snapshot_id or type(page.get("index")) is not int or page["index"] != index or
                    type(page.get("offset")) is not int or page["offset"] != len(data) or
                    type(page.get("byte_length")) is not int or page["byte_length"] != size or
                    type(page.get("data")) is not str or len(page["data"]) != 4 * ((size + 2) // 3)):
                raise ProtocolError("Missing, mixed or malformed journal page")
            try:
                block = base64.b64decode(page["data"], validate=True)
            except (ValueError, binascii.Error):
                raise ProtocolError("Invalid journal page encoding") from None
            if len(block) != size:
                raise ProtocolError("Journal page length mismatch")
            data.extend(block)
        if len(data) != descriptor["byte_length"] or hashlib.sha256(data).hexdigest() != descriptor["sha256"]:
            raise ProtocolError("Journal snapshot checksum mismatch")
        # Freeze the verified bytes and release the mutable assembly buffer
        # BEFORE parsing. Keeping both alive needlessly adds up to160MiB while
        # a large mixed-Unicode decoded string may itself require four bytes
        # per character. This changes no bytes, checksum, grammar or limits.
        data = bytes(data)
        try:
            journal = decode_frame(data, max_bytes=MAX_JOURNAL_BYTES - JOURNAL_AUGMENT_BYTES,
                                   max_nodes=MAX_SNAPSHOT_NODES - JOURNAL_AUGMENT_NODES)
        except (ValueError, UnicodeError, RecursionError):
            raise ProtocolError("Invalid journal snapshot JSON") from None
        if (type(journal) is not dict or type(journal.get("events")) is not list or
                journal.get("episode") != descriptor["episode"]):
            raise ProtocolError("Invalid journal snapshot payload")
        self._validate_journal_identity(journal)
        return journal

    async def close(self):
        if self._closed:
            return
        self._closed = True
        try:
            await self._close_runtime()
        finally:
            if self._worker_job is not None:
                self._worker_job.close()
                self._worker_job = None

    async def _close_runtime(self):
        if self._ws:
            await self._ws.close()
        if self._process and self._process.returncode is None:
            try:
                await asyncio.wait_for(self._process.wait(), 1)
            except TimeoutError:
                try:
                    if os.name == "posix":
                        os.killpg(self._process.pid, signal.SIGTERM)
                    else:
                        self._process.terminate()
                except ProcessLookupError:
                    # Exit may race the timeout/signal. Still wait to reap and
                    # finish resource cleanup; other signal errors remain fatal.
                    pass
                try:
                    await asyncio.wait_for(self._process.wait(), 2)
                except TimeoutError:
                    try:
                        if os.name == "posix":
                            os.killpg(self._process.pid, signal.SIGKILL)
                        else:
                            self._process.kill()
                    except ProcessLookupError:
                        pass
                    await self._process.wait()
        if self._server:
            self._server.close()
            await self._server.wait_closed()
        if self._fault_monitor:
            await self._fault_monitor
        if self._watcher:
            await self._watcher
        if self._log:
            self._last_log = self.runtime_log()
            self._log.close()
        if self._tmp:
            await self._cleanup_temporary_directory()
        self._fail_pending(RuntimeFailure("Arena closed"))

    async def _cleanup_temporary_directory(self):
        # Graphics drivers may release private cache files shortly after worker
        # exit. Retry only known Windows lock/access/directory-not-empty errors
        # for marker workers. Exhaustion remains a visible cleanup failure.
        for attempt in range(3):
            try:
                self._tmp.cleanup()
                return
            except OSError as exc:
                if (not self._marker_windows_cleanup or attempt == 2 or
                        getattr(exc, "winerror", None) not in (5, 32, 33, 145)):
                    raise
                await asyncio.sleep(.1 * (attempt + 1))

    async def __aenter__(self):
        return self

    async def __aexit__(self, *_):
        await self.close()


class AgentView:
    """Routing capability, not a hostile-Python-code security boundary."""
    def __init__(self, arena: Arena, agent_id: str):
        self._arena = arena
        self.agent_id = agent_id

    async def observe(self, *, images: bool = False, human: bool = False,
                      human_images: bool = False, decision_images_only: bool = False,
                      sampled_images: bool = False, purpose: str = "decision_or_terminal") -> dict:
        if (any(type(value) is not bool for value in (images, human, human_images, decision_images_only, sampled_images))
                or (human_images and not human) or (sampled_images and decision_images_only)):
            raise ValueError('Invalid observation channel flags')
        if purpose not in ('decision_or_terminal', 'passive', 'eligible_decision', 'terminal_delivery', 'abandonment'):
            raise ValueError('Invalid observation purpose')
        request = {'agent': self.agent_id, 'images': images, 'purpose': purpose}
        if human:
            request.update(human=True, human_images=human_images)
        if decision_images_only:
            request['decision_images_only'] = True
        if sampled_images:
            request['sampled_images'] = True
        result = await self._arena._coordinated_request("observe", **request)
        # Also validate here for supported AgentView adapters that supply their
        # own coordinated transport. No sink/model/ACK effect precedes this check.
        _validate_capture_response(result, request,
            manifest=getattr(self._arena, 'task_manifest', {}),
            hello=getattr(self._arena, 'hello', None),
            episode=getattr(self._arena, 'episode', None) or None)
        return result

    async def acknowledge(self, observation: dict) -> dict:
        if observation.get("agent") != self.agent_id:
            raise ActionRejected("wrong_agent")
        receipt = observation.get("notice_receipt")
        if receipt is None:
            return {"acknowledged": False, "reason": "no_presentation_receipt"}
        return await self.acknowledge_notices(receipt)

    async def acknowledge_notices(self, receipt: dict) -> dict:
        if type(receipt) is not dict or receipt.get("agent") != self.agent_id:
            raise ActionRejected("wrong_agent")
        return await self._arena._coordinated_request("ack_notices", authority_episode=receipt.get("episode"), receipt=receipt)

    async def report_error(self, observation: dict, diagnostic: dict) -> dict:
        """Report a local parse/closed-policy failure against ORIGINAL authority."""
        if observation.get("agent") != self.agent_id:
            raise ActionRejected("wrong_agent")
        return await self._arena._coordinated_request("report_error", authority_episode=observation["episode"], agent=self.agent_id,
                                         episode=observation["episode"],
                                         decision=observation["decision"], diagnostic=diagnostic)

    async def act(self, observation: dict, action: dict) -> dict:
        if observation.get("agent") != self.agent_id:
            raise ActionRejected("wrong_agent")
        # Invalid caller objects are known-unsent. Only report against intact
        # original authority; never infer an owner from malformed authority.
        try:
            encode_frame({"id": str(self._arena._seq + 1), "op": "act", "agent": self.agent_id,
                          "episode": observation["episode"], "decision": observation["decision"],
                          "action": action})
        except NumericCodecError as exc:
            if (type(observation.get("episode")) is str and observation["episode"]
                    and type(observation.get("decision")) is str and observation["decision"]):
                message = (NUL_ERROR_MESSAGE if exc.code == NUL_ERROR_CODE else
                           "Input is not representable; backend not invoked and no wire action was created.")
                await self.report_error(observation, {"phase": "client_parse", "code": exc.code,
                                                      "message": message})
                raise ActionRejected(exc.code, message) from exc
            raise
        return await self._arena._coordinated_request("act", authority_episode=observation["episode"], agent=self.agent_id,
                                         episode=observation["episode"],
                                         decision=observation["decision"], action=action)
