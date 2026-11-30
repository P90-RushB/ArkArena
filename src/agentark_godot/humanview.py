"""Read-only, loopback HumanView for explicitly authorized durable workspaces.

This is an evidence viewer, not a Godot Web export, gameplay client, model tool,
or canonical-journal reader. The operator chooses authorized workspace bindings;
the browser cannot broaden that choice. Trusted producers remain responsible for
publishing only permitted original facts. A loopback server is not OS isolation.
"""
from __future__ import annotations

import base64
from dataclasses import asdict
import hashlib
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from importlib.resources import files
import ipaddress
import json
import os
from pathlib import Path
import re
import socket
import threading
import time
import uuid
from urllib.parse import parse_qs, urlsplit

from .workspace import FileWorkspace, WorkspaceError, WorkspaceLimits


_ID = re.compile(r"[0-9a-f]{64}\Z")
_STATIC = {
    "/": ("index.html", "text/html; charset=utf-8"),
    "/index.html": ("index.html", "text/html; charset=utf-8"),
    "/app.js": ("app.js", "text/javascript; charset=utf-8"),
    "/styles.css": ("styles.css", "text/css; charset=utf-8"),
}
_IMAGE_SUFFIXES = (".png", ".jpg", ".jpeg", ".gif", ".webp")
_MAX_RECORDS = 20000
_MAX_FILES = 20000
_MAX_ARCHIVES = 16
_MAX_DISPLAY_FILE = 2 * 1024 * 1024
_MAX_DISPLAY_TOTAL = 8 * 1024 * 1024
# Human operator index traversal is distinct from model retrieval budgets. Keep
# storage/image safety bounds unchanged while permitting bounded full catalogs.
_VIEWER_LIMITS = WorkspaceLimits(max_calls=2048, max_total_text_bytes=32 * 1024 * 1024)
_DISPLAY_FILES = frozenset((
    "input.json", "terminal-input.json", "autonomous-feedback.json", "autonomous-observation.json", "observation.json", "prompt.txt",
    "action.json", "action.txt", "feedback.json", "errors.json", "error.json",
    "model-request.json", "model-response.json", "model-original.json", "model_calls.json", "messages.json",
    "assistant.json", "assistant.txt", "event.json", "attempt-experience.json",
))


def _json(value):
    return json.dumps(value, ensure_ascii=False, allow_nan=False,
                      separators=(",", ":")).encode("utf-8")


def _identity(value):
    if (type(value) is not str or not 1 <= len(value) <= 256
            or any(ord(c) < 32 or ord(c) == 127 for c in value)):
        raise ValueError("invalid viewer scope identity")
    return value


def _opaque(value):
    return hashlib.sha256(_json(value)).hexdigest()


def _archive_roots(primary, included):
    if included is None:
        included = ()
    if type(included) not in (list, tuple) or len(included) >= _MAX_ARCHIVES:
        raise ValueError("include_archives must be a list or tuple of at most 15 paths")
    result = []
    for value in (primary, *included):
        if not isinstance(value, (str, Path)) or (isinstance(value, str) and not value):
            raise ValueError("archive roots must be nonempty path strings or Path objects")
        # Normalize lexical duplicates, NOT symlinks: catalog/open_existing must
        # retain their no-follow validation of every selected path component.
        path = Path(os.path.abspath(value))
        if path not in result:
            result.append(path)
    return tuple(result)


def _pages(method, key, **kwargs):
    offset = 0
    while True:
        page = method(offset=offset, limit=100, **kwargs)
        yield from page[key]
        next_offset = page.get("next_offset")
        if next_offset is None:
            return
        if type(next_offset) is not int or next_offset <= offset:
            raise ValueError("invalid archive pagination")
        offset = next_offset


class HumanViewDataSource:
    """An immutable-at-read projection over selected existing workspace bindings.

    ``agent`` is the default. Supply ``agent_id``; an omitted agent is accepted
    only when the dedicated archive contains exactly one agent identity. To show
    multiple agents use ``audience='evaluator', allow_evaluator=True`` AND an
    explicit nonempty ``allowed_agents`` list. Evaluator mode still reads only
    these published projections, never private canonical journals. Public mode
    is rejected: this store format has no independently attested public binding.

    New bindings with an already selected agent/run identity may appear during
    live inspection. No other agent can become visible through browser controls.
    ``include_archives`` adds explicitly selected read-only stores to this same
    projection. It never changes model tools or copies publications between roots.
    """
    def __init__(self, archive_root: str | Path, *, audience="agent", agent_id=None,
                 allowed_agents=None, run_ids=None, allow_evaluator=False,
                 workspace_limits: WorkspaceLimits | dict | None = None,
                 max_records=_MAX_RECORDS, max_files=_MAX_FILES, include_archives=None):
        if audience not in ("agent", "evaluator"):
            raise ValueError("public scope requires a separately constructed public-only source; unsupported here")
        if type(allow_evaluator) is not bool:
            raise ValueError("allow_evaluator must be a boolean")
        if run_ids is not None and type(run_ids) not in (list, tuple):
            raise ValueError("run_ids must be a list or tuple")
        for name, value, maximum in (("max_records", max_records, 100000),
                                     ("max_files", max_files, 1000000)):
            if type(value) is not int or not 1 <= value <= maximum:
                raise ValueError(f"{name} must be an integer in 1..{maximum}")
        if workspace_limits is None:
            workspace_limits = _VIEWER_LIMITS
        elif type(workspace_limits) is dict:
            try:
                workspace_limits = WorkspaceLimits(**{**asdict(_VIEWER_LIMITS), **workspace_limits})
            except (TypeError, ValueError) as exc:
                raise ValueError("workspace_limits must contain valid WorkspaceLimits fields") from exc
        if not isinstance(workspace_limits, WorkspaceLimits):
            raise ValueError("workspace_limits must be WorkspaceLimits, a field dictionary, or None")
        self.workspace_limits = workspace_limits
        self.max_records, self.max_files = max_records, max_files
        self._roots = _archive_roots(archive_root, include_archives)
        self.root = self._roots[0]
        self.audience = audience
        self.run_ids = None if run_ids is None else frozenset(_identity(x) for x in run_ids)
        if self.run_ids is not None and not self.run_ids:
            raise ValueError("run_ids must not be empty")
        catalog = [binding for root in self._roots
                   for binding in FileWorkspace.catalog(root, limits=self.workspace_limits)]
        if audience == "evaluator":
            if not allow_evaluator or agent_id is not None or type(allowed_agents) not in (list, tuple) or not allowed_agents:
                raise ValueError("evaluator view requires allow_evaluator=True and explicit allowed_agents")
            self.allowed_agents = frozenset(_identity(x) for x in allowed_agents)
        else:
            if allow_evaluator or allowed_agents is not None:
                raise ValueError("agent view cannot broaden its own binding")
            if agent_id is None:
                candidates = {item["agent_id"] for item in catalog
                              if self.run_ids is None or item["run_id"] in self.run_ids}
                if len(candidates) != 1:
                    raise ValueError("select agent_id explicitly for an empty or multi-agent archive")
                agent_id = candidates.pop()
            self.allowed_agents = frozenset((_identity(agent_id),))
        self._lock = threading.RLock()
        self._session_id = uuid.uuid4().hex
        self._last_refresh = 0.0
        self._sequence = {}
        self._next_sequence = 1
        self._records = {}
        self._file_index = {}
        self._metadata = {}
        self.refresh(force=True)

    def refresh(self, *, force=False):
        """Read atomic published snapshots; never create or repair archive files."""
        with self._lock:
            if not force and time.monotonic() - self._last_refresh < 0.25:
                return
            bindings = [(index, root, row) for index, root in enumerate(self._roots)
                        for row in FileWorkspace.catalog(root, limits=self.workspace_limits)
                        if row["agent_id"] in self.allowed_agents
                        and (self.run_ids is None or row["run_id"] in self.run_ids)]
            records, file_index, descriptors = {}, {}, []
            collected = []
            file_count = 0
            for archive_index, archive_root, binding in bindings:
                workspace = FileWorkspace.open_existing(archive_root, limits=self.workspace_limits, **binding)
                description = workspace.describe()
                descriptors.append(description)
                view = workspace.begin(allowed_attempt_ids=tuple(description["attempt_ids"]))
                rows = list(_pages(view.list_records, "records"))
                if len(collected) + len(rows) > self.max_records:
                    raise ValueError("viewer archive record limit exceeded")
                record_files = {}
                for file in _pages(view.list_files, "files", path="records"):
                    if not file.get("record_id"):
                        continue  # Mutable model notes are not immutable evidence.
                    if file_count >= self.max_files:
                        raise ValueError("viewer archive file limit exceeded")
                    file_count += 1
                    record_files.setdefault(file["record_id"], []).append(file)
                for row in rows:
                    scope = row["scope"]
                    if (scope["run_id"], scope["agent_id"]) != (binding["run_id"], binding["agent_id"]):
                        raise ValueError("archive projection binding mismatch")
                    identity = [scope["run_id"], scope["agent_id"], row["record_id"], row["digest"]]
                    # Preserve primary/single-root IDs. Additional stores have
                    # distinct private namespaces even for identical records.
                    # No absolute path or extra read authority enters the URL.
                    if archive_index:
                        identity = ["included_archive", archive_index, *identity]
                    viewer_id = _opaque(identity)
                    selected_files = record_files.get(row["record_id"], [])
                    if len(selected_files) != row["file_count"]:
                        raise ValueError("archive file index mismatch")
                    record = {"manifest": row, "workspace": workspace, "files": selected_files,
                              "id": viewer_id, "attempt_ids": tuple(description["attempt_ids"])}
                    names = {self._relative(file["path"], row["record_id"]) for file in selected_files}
                    record["kind"] = self._kind(names, scope["source"])
                    for file in selected_files:
                        file_id = _opaque([viewer_id, file["path"], file["sha256"]])
                        file_index[file_id] = (record, file)
                    collected.append(record)
            collected.sort(key=lambda x: (x["manifest"]["created_at"], x["manifest"]["scope"]["run_id"],
                                          x["manifest"]["scope"]["agent_id"], x["manifest"]["record_id"]))
            for record in collected:
                viewer_id = record["id"]
                if viewer_id not in self._sequence:
                    if len(self._sequence) >= 100000:
                        raise ValueError("viewer session history limit exceeded; reopen the viewer")
                    self._sequence[viewer_id] = self._next_sequence
                    self._next_sequence += 1
                record["sequence"] = self._sequence[viewer_id]
                records[viewer_id] = record
            # No hidden peer identities/counts or absolute filesystem paths escape.
            attempts = sorted({(r["manifest"]["scope"]["run_id"], r["manifest"]["scope"]["attempt_id"])
                               for r in collected})
            label = ("Own-agent projection / 自身智能体投影" if self.audience == "agent"
                     else "Evaluator · selected projections / 评估者指定投影")
            self._metadata = {
                "schema": "agentark.humanview/0.1", "session_id": self._session_id, "scope": {
                    "audience": self.audience, "agent_ids": sorted(self.allowed_agents), "label": label,
                    "description": "Only explicitly selected published workspaces. No canonical journals. 仅指定的已发布工作区，不读取主日志。",
                    "canonical_journal_access": False, "public_projection": False,
                },
                "runs": sorted({b["run_id"] for _, _, b in bindings}),
                "agents": sorted({b["agent_id"] for _, _, b in bindings}),
                "attempts": [{"run_id": run, "attempt_id": attempt} for run, attempt in attempts],
                "record_count": len(records),
                "image_count": sum(file["path"].lower().endswith(_IMAGE_SUFFIXES) for _, file in file_index.values()),
                "image_count_meaning": "raster filename candidates; bytes validated on media access",
                "latest_sequence": self._next_sequence - 1,
                "live": {"mode": "poll_published_archive", "poll_interval_ms": 1500,
                         "meaning": "Following recorded publications, not a live simulation camera"},
                "retention": {
                    "description": "Immutable originals retained until explicit owner removal; quota exhaustion fails closed. Display limits do not delete originals. 原始记录持久保存；展示限额不会删除原文。",
                    "policies": sorted({d["retention"] for d in descriptors}),
                    "display_file_bytes": _MAX_DISPLAY_FILE, "display_total_bytes": _MAX_DISPLAY_TOTAL,
                    "viewer_max_records": self.max_records, "viewer_max_files": self.max_files,
                    "model_hidden_context": "unavailable", "notes": "mutable notes not shown as immutable records",
                },
                "warnings": ([] if bindings else ["No selected workspace binding exists yet / 尚无所选工作区"]),
            }
            self._records, self._file_index = records, file_index
            self._last_refresh = time.monotonic()

    @staticmethod
    def _relative(path, record_id):
        prefix = "records/" + record_id + "/"
        if not path.startswith(prefix):
            raise ValueError("invalid archive logical path")
        return path[len(prefix):]

    @staticmethod
    def _kind(names, fallback):
        for name, kind in (("terminal-input.json", "terminal_observation"), ("input.json", "observation"),
                           ("autonomous-feedback.json", "autonomous_feedback"),
                           ("autonomous-observation.json", "archived_observation_not_inference"),
                           ("model-request.json", "model_request"), ("model-response.json", "model_response"),
                           ("model-original.json", "model_original"),
                           ("action.json", "selected_action"), ("action.txt", "selected_action"),
                           ("errors.json", "error"), ("error.json", "error"), ("feedback.json", "feedback"),
                           ("attempt-experience.json", "attempt_experience"), ("messages.json", "model_conversation")):
            if name in names:
                return kind
        return fallback or "record"

    def metadata(self):
        with self._lock:
            self.refresh()
            return json.loads(_json(self._metadata))

    @staticmethod
    def _summary(record):
        row, scope = record["manifest"], record["manifest"]["scope"]
        return {"id": record["id"], "sequence": record["sequence"], "record_id": row["record_id"],
                "kind": record["kind"], "created_at": row["created_at"], "run_id": scope["run_id"],
                "attempt_id": scope["attempt_id"], "agent_id": scope["agent_id"],
                "decision_id": scope.get("decision_id"), "tick": None, "source": scope["source"]}

    def events(self, *, after=0, limit=100, run_id=None, attempt_id=None, agent_id=None):
        if type(after) is not int or after < 0 or type(limit) is not int or not 1 <= limit <= 200:
            raise ValueError("invalid cursor or limit")
        for value in (run_id, attempt_id, agent_id):
            if value is not None:
                _identity(value)
        with self._lock:
            self.refresh()
            selected = [self._summary(record) for record in self._records.values()
                        if record["sequence"] > after]
            selected = [row for row in selected if all(value is None or row[key] == value
                        for key, value in (("run_id", run_id), ("attempt_id", attempt_id), ("agent_id", agent_id)))]
            selected.sort(key=lambda row: row["sequence"])
            page = selected[:limit]
            return {"events": page, "next_cursor": page[-1]["sequence"] if page else max(after, self._next_sequence - 1),
                    "has_more": len(selected) > limit, "live": "published_archive_only"}

    def _record(self, viewer_id):
        if type(viewer_id) is not str or not _ID.fullmatch(viewer_id) or viewer_id not in self._records:
            raise FileNotFoundError("record not in selected projection")
        return self._records[viewer_id]

    def record(self, viewer_id):
        with self._lock:
            self.refresh()
            record = self._record(viewer_id)
            view = record["workspace"].begin(allowed_attempt_ids=record["attempt_ids"])
            detail = self._summary(record)
            parsed, files_out, images, omitted = {}, [], [], []
            display_total = 0
            for file in record["files"]:
                path = self._relative(file["path"], detail["record_id"])
                file_id = _opaque([viewer_id, file["path"], file["sha256"]])
                public_file = {"path": path, "bytes": file["bytes"], "sha256": file["sha256"],
                               "url": "/api/files/" + file_id}
                files_out.append(public_file)
                if path.lower().endswith(_IMAGE_SUFFIXES):
                    images.append({**public_file, "url": "/api/media/" + file_id})
                if path not in _DISPLAY_FILES:
                    continue
                if file["bytes"] > _MAX_DISPLAY_FILE or display_total + file["bytes"] > _MAX_DISPLAY_TOTAL:
                    omitted.append({"path": path, "reason": "presentation_byte_limit; original file remains available"})
                    continue
                data = view.read_bytes(file["path"])["data"]
                if hashlib.sha256(data).hexdigest() != file["sha256"]:
                    raise ValueError("archive changed after indexing")
                display_total += len(data)
                try:
                    value = json.loads(data, parse_constant=lambda _: (_ for _ in ()).throw(ValueError("nonfinite JSON"))) if path.endswith(".json") else data.decode("utf-8")
                    # json.loads accepts overflowed floats (1e999) and escaped
                    # unpaired surrogates. Reject them within this file's display
                    # boundary, not later while serializing the entire response.
                    _json(value)
                    parsed[path] = value
                except (ValueError, UnicodeError, RecursionError):
                    omitted.append({"path": path, "reason": "invalid/nonfinite JSON or UTF-8; original file remains available"})
            original = parsed.get("input.json", parsed.get("terminal-input.json", parsed.get("autonomous-feedback.json", parsed.get("autonomous-observation.json", {}))))
            if not isinstance(original, dict):
                original = {}
            event = parsed.get("event.json", {})
            if not isinstance(event, dict):
                event = {}
            observation = original.get("observation", parsed.get("observation.json", event.get("observation")))
            model = parsed.get("model_calls.json")
            if model is None:
                model_fields = {key: parsed[name] for key, name in (
                    ("request", "model-request.json"), ("response", "model-response.json"),
                    ("original_adapter_assistant", "model-original.json"),
                    ("messages", "messages.json"), ("assistant", "assistant.json"), ("assistant_text", "assistant.txt"))
                                if name in parsed}
                model = model_fields or None
            detail.update({
                "observation": observation, "prompt": original.get("prompt", parsed.get("prompt.txt", event.get("prompt"))),
                "action": parsed.get("action.json", parsed.get("action.txt", event.get("action"))),
                "feedback": original.get("feedback", parsed.get("feedback.json", event.get("feedback"))),
                "errors": parsed.get("errors.json", parsed.get("error.json", event.get("errors"))),
                "model_calls": model, "images": images, "files": files_out,
                "raw": {"manifest": record["manifest"], "presentation_omissions": omitted,
                        "additional_recorded_values": {name: value for name, value in parsed.items()
                                                       if name in ("event.json", "attempt-experience.json")},
                        "original_files": "Download files above for exact original bytes, including inline image data."},
            })
            if isinstance(observation, dict) and type(observation.get("tick")) in (int, float):
                detail["tick"] = observation["tick"]
            if type(event.get("capture_tick")) is int:
                detail["tick"] = event["capture_tick"]
            return detail

    def file_bytes(self, file_id, *, media=False):
        with self._lock:
            self.refresh()
            if type(file_id) is not str or not _ID.fullmatch(file_id) or file_id not in self._file_index:
                raise FileNotFoundError("file not in selected projection")
            record, file = self._file_index[file_id]
            view = record["workspace"].begin(allowed_attempt_ids=record["attempt_ids"])
            if media:
                if not file["path"].lower().endswith(_IMAGE_SUFFIXES):
                    raise FileNotFoundError("not an original image")
                result = view.view_image(file["path"])
                mime = result["mime_type"]
                if mime not in ("image/png", "image/jpeg", "image/gif", "image/webp"):
                    raise FileNotFoundError("unsupported image type")
                data = base64.b64decode(result["data"], validate=True)
            else:
                data = view.read_bytes(file["path"])["data"]
                mime = "application/octet-stream"
            if len(data) != file["bytes"] or hashlib.sha256(data).hexdigest() != file["sha256"]:
                raise ValueError("archive changed after indexing")
            return data, mime


class HumanViewServer(ThreadingHTTPServer):
    """Read-only HTTP server; constructor rejects nonliteral/nonloopback binds."""
    daemon_threads = True
    allow_reuse_address = True
    request_queue_size = 16

    def __init__(self, address, source):
        host, port = address
        try:
            ip = ipaddress.ip_address(host)
        except ValueError as exc:
            raise ValueError("HumanView bind must be a literal loopback address") from exc
        if not ip.is_loopback or type(port) is not int or not 0 <= port <= 65535:
            raise ValueError("HumanView is loopback-only")
        if ip.version == 6:
            self.address_family = socket.AF_INET6
        self.source = source
        self._connections = threading.BoundedSemaphore(16)
        super().__init__(address, HumanViewRequestHandler)

    def process_request(self, request, client_address):
        if not self._connections.acquire(blocking=False):
            self.shutdown_request(request)
            return
        try:
            super().process_request(request, client_address)
        except BaseException:
            self._connections.release()
            raise

    def process_request_thread(self, request, client_address):
        try:
            super().process_request_thread(request, client_address)
        finally:
            self._connections.release()

    @property
    def url(self):
        host = self.server_address[0]
        return f"http://{'[' + host + ']' if ':' in host else host}:{self.server_port}/"


class HumanViewRequestHandler(BaseHTTPRequestHandler):
    protocol_version = "HTTP/1.0"
    server_version = "HumanView"
    sys_version = ""

    def setup(self):
        super().setup()
        self.connection.settimeout(5)

    def log_message(self, *_):
        pass  # Never log private record identities or query strings by default.

    def parse_request(self):
        if not super().parse_request():
            return False
        if len(self.path) > 2048 or len(self.headers) > 32 or sum(len(k) + len(v) for k, v in self.headers.items()) > 8192:
            self._respond(431, b'{"error":"request_limits"}')
            return False
        return True

    def _same_origin(self):
        hosts = self.headers.get_all("Host", [])
        if len(hosts) != 1 or hosts[0] != hosts[0].strip():
            return False
        if any(ord(c) < 33 or ord(c) == 127 for c in hosts[0]):
            return False
        try:
            host = urlsplit("//" + hosts[0])
            if (host.hostname not in ("localhost", "127.0.0.1", "::1", self.server.server_address[0])
                    or host.username is not None or host.password is not None or host.path or host.query or host.fragment
                    or host.port != self.server.server_port):
                return False
            origins = self.headers.get_all("Origin", [])
            if origins and (len(origins) != 1 or origins[0] != "http://" + hosts[0]):
                return False
            if self.headers.get("Sec-Fetch-Site") == "cross-site":
                return False
        except ValueError:
            return False
        return True

    def _respond(self, status, body, mime="application/json; charset=utf-8", *, attachment=False):
        self.send_response(status)
        self.send_header("Content-Type", mime)
        self.send_header("Content-Length", str(len(body)))
        self.send_header("Cache-Control", "no-store")
        self.send_header("X-Content-Type-Options", "nosniff")
        self.send_header("Referrer-Policy", "no-referrer")
        self.send_header("X-Frame-Options", "DENY")
        self.send_header("Content-Security-Policy", "default-src 'none'; script-src 'self'; style-src 'self'; img-src 'self'; connect-src 'self'; base-uri 'none'; form-action 'none'; frame-ancestors 'none'")
        if attachment:
            self.send_header("Content-Disposition", 'attachment; filename="archived-original.bin"')
        self.end_headers()
        if self.command != "HEAD":
            try:
                self.wfile.write(body)
            except (BrokenPipeError, ConnectionResetError):
                pass

    def _dispatch(self):
        if not self._same_origin():
            self._respond(421, b'{"error":"invalid_local_origin"}')
            return
        try:
            url = urlsplit(self.path)
            if url.scheme or url.netloc or url.fragment:
                raise ValueError("invalid request target")
            path = url.path
            if path in _STATIC and not url.query:
                filename, mime = _STATIC[path]
                self._respond(200, files("agentark_godot.humanview_static").joinpath(filename).read_bytes(), mime)
                return
            if path == "/api/meta" and not url.query:
                self._respond(200, _json(self.server.source.metadata()))
                return
            if path == "/api/events":
                query = parse_qs(url.query, keep_blank_values=True, max_num_fields=5, strict_parsing=True)
                if set(query) - {"after", "limit", "run_id", "attempt_id", "agent_id"} or any(len(v) != 1 for v in query.values()):
                    raise ValueError("invalid event query")
                args = {key: value[0] for key, value in query.items()}
                for key in ("after", "limit"):
                    if key in args:
                        if not re.fullmatch(r"[0-9]{1,10}", args[key]):
                            raise ValueError("invalid cursor")
                        args[key] = int(args[key])
                self._respond(200, _json(self.server.source.events(**args)))
                return
            for prefix, operation in (("/api/records/", "record"), ("/api/media/", "media"), ("/api/files/", "file")):
                if path.startswith(prefix) and not url.query:
                    identifier = path[len(prefix):]
                    if not _ID.fullmatch(identifier):
                        raise FileNotFoundError
                    if operation == "record":
                        self._respond(200, _json(self.server.source.record(identifier)))
                    else:
                        data, mime = self.server.source.file_bytes(identifier, media=operation == "media")
                        self._respond(200, data, mime, attachment=operation == "file")
                    return
            self._respond(404, b'{"error":"not_found"}')
        except FileNotFoundError:
            self._respond(404, b'{"error":"not_found"}')
        except WorkspaceError:
            self._respond(409, b'{"error":"archive_unavailable_or_integrity_failed"}')
        except (ValueError, TypeError, UnicodeError, RecursionError):
            self._respond(400, b'{"error":"invalid_request_or_archive"}')
        except OSError:
            self._respond(409, b'{"error":"archive_unavailable"}')

    def do_GET(self):
        self._dispatch()

    def do_HEAD(self):
        self._dispatch()

    def _read_only(self):
        self.close_connection = True
        self._respond(405, b'{"error":"read_only"}')

    do_POST = do_PUT = do_PATCH = do_DELETE = do_OPTIONS = do_TRACE = do_CONNECT = _read_only


def serve_humanview(source, *, host="127.0.0.1", port=0):
    """Return an unstarted server for CLI/embedding; caller owns shutdown/close."""
    return HumanViewServer((host, port), source)
