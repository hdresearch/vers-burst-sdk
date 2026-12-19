"""Zero-dependency Python 3.9+ Agent SDK for vers-vmm Disaggregated Computer sessions.

Supports both the Unix-domain socket daemon (`vers-vmm shell --socket PATH`) and
the HTTP/1.1 JSON API (`vers-vmm shell --http 127.0.0.1:8787`), with concurrent
per-session execution, out-of-band per-session interrupt, O(1) branching/checkout,
Wake-on-TCP disaggregated service inspection, and OpenAI tool-calling helpers.
"""
from __future__ import annotations

from dataclasses import asdict, dataclass, field
import http.client
import json
import os
import queue
import select
import socket
import ssl
import threading
import time
from typing import Any, Callable, Dict, List, Optional, Tuple, Union
import urllib.error
import urllib.parse
import urllib.request


_DEFAULT_SSL_CONTEXT = ssl.create_default_context()


def _parse_http_error_message(raw_body: bytes, fallback: str) -> str:
    err_body = raw_body.decode("utf-8", errors="replace")
    try:
        parsed = json.loads(err_body)
        if isinstance(parsed, dict) and parsed.get("error"):
            return str(parsed["error"])
    except Exception:
        pass
    return err_body or fallback


def _has_proxy_env(scheme: str, host: str) -> bool:
    if host in ("127.0.0.1", "localhost", "::1"):
        return False
    return bool(
        os.environ.get(f"{scheme}_proxy")
        or os.environ.get(f"{scheme.upper()}_PROXY")
        or os.environ.get("all_proxy")
        or os.environ.get("ALL_PROXY")
    )


class _KeepAliveHttpPool:
    """Thread-safe zero-dependency HTTP/1.1 keep-alive pool using stdlib `http.client`."""

    def __init__(self, max_per_origin: int = 16) -> None:
        self._max_per_origin = max_per_origin
        self._lock = threading.Lock()
        self._pools: Dict[Tuple[str, str, int], List[http.client.HTTPConnection]] = {}

    @staticmethod
    def _is_socket_stale(conn: http.client.HTTPConnection) -> bool:
        """Return True if a pooled idle socket has already been closed/EOF by the peer."""
        sock = conn.sock
        if sock is None:
            return True
        try:
            readable, _, _ = select.select([sock], [], [], 0.0)
            return bool(readable)
        except (OSError, ValueError):
            return True

    def _acquire(
        self, scheme: str, host: str, port: int, timeout: float
    ) -> Tuple[http.client.HTTPConnection, bool]:
        key = (scheme, host, port)
        while True:
            conn: Optional[http.client.HTTPConnection] = None
            with self._lock:
                bucket = self._pools.get(key)
                if bucket:
                    conn = bucket.pop()
            if conn is None:
                break
            if self._is_socket_stale(conn):
                try:
                    conn.close()
                except Exception:
                    pass
                continue
            conn.timeout = timeout
            if conn.sock is not None:
                try:
                    conn.sock.settimeout(timeout)
                except OSError:
                    try:
                        conn.close()
                    except Exception:
                        pass
                    continue
            return conn, True
        if scheme == "https":
            return (
                http.client.HTTPSConnection(
                    host, port, timeout=timeout, context=_DEFAULT_SSL_CONTEXT
                ),
                False,
            )
        return http.client.HTTPConnection(host, port, timeout=timeout), False

    def _release(
        self, scheme: str, host: str, port: int, conn: http.client.HTTPConnection
    ) -> None:
        key = (scheme, host, port)
        with self._lock:
            bucket = self._pools.setdefault(key, [])
            if len(bucket) < self._max_per_origin:
                bucket.append(conn)
                return
        try:
            conn.close()
        except Exception:
            pass

    @staticmethod
    def _split_base_url(base_url: str, path: str) -> Tuple[str, str, int, str]:
        parsed = urllib.parse.urlsplit(base_url)
        scheme = (parsed.scheme or "http").lower()
        host = parsed.hostname or ""
        port = parsed.port or (443 if scheme == "https" else 80)
        prefix = parsed.path.rstrip("/")
        req_target = f"{prefix}{path}" if prefix else path
        if not req_target.startswith("/"):
            req_target = "/" + req_target
        return scheme, host, port, req_target

    def request_bytes(
        self,
        base_url: str,
        method: str,
        path: str,
        *,
        headers: Optional[Dict[str, str]] = None,
        body: Optional[bytes] = None,
        timeout: float = 60.0,
    ) -> bytes:
        scheme, host, port, target = self._split_base_url(base_url, path)
        req_headers = dict(headers or {})
        if _has_proxy_env(scheme, host):
            return self._urllib_bytes(f"{base_url}{path}", method, path, req_headers, body, timeout)

        req_headers.setdefault("Connection", "keep-alive")
        idempotent = method.upper() in ("GET", "HEAD", "PUT", "DELETE", "OPTIONS")
        for attempt in range(2):
            conn, reused = self._acquire(scheme, host, port, timeout)
            try:
                conn.request(method, target, body=body, headers=req_headers)
                resp = conn.getresponse()
                raw = resp.read()
                status = resp.status
                reason = resp.reason
                will_close = resp.will_close
            except (
                http.client.RemoteDisconnected,
                http.client.BadStatusLine,
                ConnectionResetError,
                BrokenPipeError,
            ) as exc:
                try:
                    conn.close()
                except Exception:
                    pass
                if reused and idempotent and attempt == 0:
                    continue
                raise VersShellError(
                    f"HTTP connection error for {method} {base_url}{path}: {exc}"
                ) from exc
            except (http.client.HTTPException, OSError, ssl.SSLError) as exc:
                try:
                    conn.close()
                except Exception:
                    pass
                raise VersShellError(
                    f"HTTP connection error for {method} {base_url}{path}: {exc}"
                ) from exc

            if will_close:
                try:
                    conn.close()
                except Exception:
                    pass
            else:
                self._release(scheme, host, port, conn)

            if status >= 400:
                msg = _parse_http_error_message(raw, f"HTTP {status} {reason}")
                raise VersShellError(
                    f"HTTP {status} {method} {path}: {msg}", status_code=status
                )
            return raw

        raise VersShellError(f"HTTP connection error for {method} {base_url}{path}")

    def stream_lines(
        self,
        base_url: str,
        method: str,
        path: str,
        *,
        headers: Optional[Dict[str, str]] = None,
        body: Optional[bytes] = None,
        timeout: float = 60.0,
        on_line: Callable[[bytes], None],
    ) -> None:
        scheme, host, port, target = self._split_base_url(base_url, path)
        req_headers = dict(headers or {})
        if _has_proxy_env(scheme, host):
            req = urllib.request.Request(
                f"{base_url}{path}", data=body, headers=req_headers, method=method
            )
            try:
                with urllib.request.urlopen(req, timeout=timeout) as resp:
                    for raw_line in resp:
                        on_line(raw_line)
                return
            except urllib.error.HTTPError as exc:
                msg = _parse_http_error_message(exc.read(), str(exc))
                raise VersShellError(
                    f"HTTP {exc.code} {method} {path}: {msg}", status_code=exc.code
                ) from exc
            except urllib.error.URLError as exc:
                raise VersShellError(
                    f"HTTP connection error for {method} {base_url}{path}: {exc}"
                ) from exc

        req_headers.setdefault("Connection", "keep-alive")
        idempotent = method.upper() in ("GET", "HEAD", "PUT", "DELETE", "OPTIONS")
        for attempt in range(2):
            conn, reused = self._acquire(scheme, host, port, timeout)
            try:
                conn.request(method, target, body=body, headers=req_headers)
                resp = conn.getresponse()
            except (
                http.client.RemoteDisconnected,
                http.client.BadStatusLine,
                ConnectionResetError,
                BrokenPipeError,
            ) as exc:
                try:
                    conn.close()
                except Exception:
                    pass
                if reused and idempotent and attempt == 0:
                    continue
                raise VersShellError(
                    f"HTTP connection error for {method} {base_url}{path}: {exc}"
                ) from exc
            except (http.client.HTTPException, OSError, ssl.SSLError) as exc:
                try:
                    conn.close()
                except Exception:
                    pass
                raise VersShellError(
                    f"HTTP connection error for {method} {base_url}{path}: {exc}"
                ) from exc

            if resp.status >= 400:
                raw_err = resp.read()
                status = resp.status
                reason = resp.reason
                if resp.will_close:
                    conn.close()
                else:
                    self._release(scheme, host, port, conn)
                msg = _parse_http_error_message(raw_err, f"HTTP {status} {reason}")
                raise VersShellError(
                    f"HTTP {status} {method} {path}: {msg}", status_code=status
                )

            try:
                while True:
                    raw_line = resp.readline()
                    if not raw_line:
                        break
                    on_line(raw_line)
            except (http.client.HTTPException, OSError, ssl.SSLError) as exc:
                try:
                    conn.close()
                except Exception:
                    pass
                raise VersShellError(
                    f"HTTP stream error for {method} {base_url}{path}: {exc}"
                ) from exc
            except Exception:
                try:
                    conn.close()
                except Exception:
                    pass
                raise

            if resp.will_close:
                try:
                    conn.close()
                except Exception:
                    pass
            else:
                self._release(scheme, host, port, conn)
            return

    @staticmethod
    def _urllib_bytes(
        url: str,
        method: str,
        path: str,
        headers: Dict[str, str],
        body: Optional[bytes],
        timeout: float,
    ) -> bytes:
        req = urllib.request.Request(url, data=body, headers=headers, method=method)
        try:
            with urllib.request.urlopen(req, timeout=timeout) as resp:
                return resp.read()
        except urllib.error.HTTPError as exc:
            msg = _parse_http_error_message(exc.read(), str(exc))
            raise VersShellError(
                f"HTTP {exc.code} {method} {path}: {msg}", status_code=exc.code
            ) from exc
        except urllib.error.URLError as exc:
            raise VersShellError(f"HTTP connection error for {method} {url}: {exc}") from exc


_HTTP_POOL = _KeepAliveHttpPool()


DEFAULT_BASE_URL = "https://burst.vers.sh"


class VersShellError(RuntimeError):
    """Raised on vers-vmm transport, protocol, or session control errors."""

    def __init__(self, message: str, *, status_code: Optional[int] = None) -> None:
        super().__init__(message)
        self.status_code: Optional[int] = status_code


BurstError = VersShellError


@dataclass
class ExecResult:
    ok: bool
    cwd: str
    exit_code: int = -1
    output: str = ""
    error: Optional[str] = None
    summon_us: int = 0
    exec_us: int = 0
    vanish_us: int = 0
    wal_sync_us: int = 0
    activation_epoch: int = 0
    disk_delta_kib: int = 0
    ram_delta_kib: int = 0
    transition: Optional[str] = None
    mode_label: str = ""
    llm_suspend_count: int = 0
    llm_suspended_us: int = 0
    raw: Dict[str, Any] = field(default_factory=dict, repr=False)

    def raise_for_error(self, *, check_exit_code: bool = True) -> "ExecResult":
        """Raise `VersShellError` on execution failure or (by default) non-zero `exit_code`."""
        if not self.ok:
            raise VersShellError(self.error or "command execution failed")
        if check_exit_code and self.exit_code != 0:
            snippet = self.output.strip()
            detail = f": {snippet[:200]}" if snippet else ""
            raise VersShellError(f"command exited with status {self.exit_code}{detail}")
        return self

    def to_dict(self) -> Dict[str, Any]:
        d = asdict(self)
        d.pop("raw", None)
        return d

    @classmethod
    def from_reply(cls, reply: Dict[str, Any], default_cwd: str = "/work") -> "ExecResult":
        ok = bool(reply.get("ok", False))
        cwd = str(reply.get("cwd", default_cwd))
        if not ok:
            return cls(
                ok=False,
                cwd=cwd,
                exit_code=-1,
                output="",
                error=str(reply.get("error", "unknown error")),
                raw=reply,
            )
        res = reply.get("result") or {}
        return cls(
            ok=True,
            cwd=cwd,
            exit_code=int(res.get("exit_code", 0)),
            output=str(res.get("output", "")),
            error=None,
            summon_us=int(res.get("summon_us", 0)),
            exec_us=int(res.get("exec_us", 0)),
            vanish_us=int(res.get("vanish_us", 0)),
            wal_sync_us=int(res.get("wal_sync_us", 0)),
            activation_epoch=int(res.get("activation_epoch", 0)),
            disk_delta_kib=int(res.get("disk_delta_kib", 0)),
            ram_delta_kib=int(res.get("ram_delta_kib", 0)),
            transition=res.get("transition"),
            mode_label=str(res.get("mode_label", "")),
            llm_suspend_count=int(res.get("llm_suspend_count", 0)),
            llm_suspended_us=int(res.get("llm_suspended_us", 0)),
            raw=reply,
        )


@dataclass
class ServiceSummary:
    port: int
    tap_port: int
    bind_addr: str
    label: str
    ram_kib: int
    disk_kib: int
    wake_count: int
    last_wake_us: int
    last_sleep_us: int

    def to_dict(self) -> Dict[str, Any]:
        return asdict(self)

    @classmethod
    def from_dict(cls, data: Dict[str, Any]) -> "ServiceSummary":
        return cls(
            port=int(data.get("port", 0)),
            tap_port=int(data.get("tap_port", 0)),
            bind_addr=str(data.get("bind_addr", "")),
            label=str(data.get("label", "")),
            ram_kib=int(data.get("ram_kib", 0)),
            disk_kib=int(data.get("disk_kib", 0)),
            wake_count=int(data.get("wake_count", 0)),
            last_wake_us=int(data.get("last_wake_us", 0)),
            last_sleep_us=int(data.get("last_sleep_us", 0)),
        )


@dataclass
class SessionStatus:
    session_id: str
    mode: str
    cwd: str
    env_vars: int
    checkpoints: int
    branches: List[str]
    disk_delta_kib: int
    ram_delta_kib: int
    fs_disk: Optional[str]
    services_count: int
    vms_alive: int

    def to_dict(self) -> Dict[str, Any]:
        return asdict(self)

    @classmethod
    def from_reply(cls, reply: Dict[str, Any], default_session_id: str) -> "SessionStatus":
        st = reply.get("status") or {}
        return cls(
            session_id=str(reply.get("session_id", default_session_id)),
            mode=str(st.get("mode", "")),
            cwd=str(st.get("cwd", reply.get("cwd", "/work"))),
            env_vars=int(st.get("env_vars", 0)),
            checkpoints=int(st.get("checkpoints", 0)),
            branches=[str(b) for b in (st.get("branches") or [])],
            disk_delta_kib=int(st.get("disk_delta_kib", 0)),
            ram_delta_kib=int(st.get("ram_delta_kib", 0)),
            fs_disk=st.get("fs_disk"),
            services_count=int(st.get("services_count", 0)),
            vms_alive=int(st.get("vms_alive", 0)),
        )


@dataclass
class BranchResult:
    name: str
    durable_fs: bool
    elapsed_us: int
    cwd: str
    mode: str
    fs_disk: Optional[str]

    def to_dict(self) -> Dict[str, Any]:
        return asdict(self)

    @classmethod
    def from_dict(cls, data: Dict[str, Any]) -> "BranchResult":
        return cls(
            name=str(data.get("name", "")),
            durable_fs=bool(data.get("durable_fs", False)),
            elapsed_us=int(data.get("elapsed_us", 0)),
            cwd=str(data.get("cwd", "/work")),
            mode=str(data.get("mode", "")),
            fs_disk=data.get("fs_disk"),
        )


@dataclass
class UndoResult:
    reverted: bool
    elapsed_us: int
    cwd: str
    mode: str
    checkpoints_remaining: int

    def to_dict(self) -> Dict[str, Any]:
        return asdict(self)

    @classmethod
    def from_dict(cls, data: Dict[str, Any]) -> "UndoResult":
        return cls(
            reverted=bool(data.get("reverted", False)),
            elapsed_us=int(data.get("elapsed_us", 0)),
            cwd=str(data.get("cwd", "/work")),
            mode=str(data.get("mode", "")),
            checkpoints_remaining=int(data.get("checkpoints_remaining", 0)),
        )


@dataclass
class StopServiceResult:
    stopped: int
    target: str
    cwd: str

    def to_dict(self) -> Dict[str, Any]:
        return asdict(self)


class _SocketTransport:
    """Line-delimited JSON Unix socket transport with request-ID demux for concurrent interrupt."""

    def __init__(self, path: Union[str, os.PathLike[str]], timeout: float = 60.0) -> None:
        self._timeout = timeout
        self._sock = socket.socket(socket.AF_UNIX, socket.SOCK_STREAM)
        self._sock.settimeout(timeout)
        self._sock.connect(os.fspath(path))
        self._rfile = self._sock.makefile("rb")
        self._write_lock = threading.Lock()
        self._pending_lock = threading.Lock()
        self._pending: Dict[int, "queue.Queue[Dict[str, Any]]"] = {}
        self._next_id = 1
        self._closed = False
        self._closed_error: Optional[Exception] = None

        raw_greeting = self._rfile.readline()
        if not raw_greeting:
            self.close()
            raise VersShellError("socket closed before greeting")
        greeting = json.loads(raw_greeting.decode("utf-8"))
        if not greeting.get("ready"):
            self.close()
            raise VersShellError(f"unexpected shell greeting: {greeting!r}")

        self.session_id: str = str(greeting.get("session_id") or "")
        self.cwd: str = "/work"
        self.fs_disk: Optional[str] = greeting.get("fs_disk")

        # Keep socket blocking for the dedicated reader thread; per-call timeouts are
        # enforced by queue.Queue.get(timeout=...) so concurrent exec + interrupt never race.
        self._sock.settimeout(None)
        self._reader_thread = threading.Thread(
            target=self._reader_loop, name=f"vers-sock-{self.session_id}", daemon=True
        )
        self._reader_thread.start()

    def _reader_loop(self) -> None:
        try:
            while True:
                line = self._rfile.readline()
                if not line:
                    self._fail_all(VersShellError("vers-vmm Unix socket closed"))
                    return
                msg = json.loads(line.decode("utf-8"))
                req_id = msg.get("id")
                target_q: Optional["queue.Queue[Dict[str, Any]]"] = None
                with self._pending_lock:
                    if isinstance(req_id, int) and req_id in self._pending:
                        target_q = self._pending.pop(req_id)
                    elif self._pending:
                        first_key = next(iter(self._pending))
                        target_q = self._pending.pop(first_key)
                if target_q is not None:
                    target_q.put(msg)
        except Exception as exc:
            if not self._closed:
                self._fail_all(VersShellError(f"socket reader error: {exc}"))
            else:
                self._fail_all(VersShellError("vers-vmm Unix socket closed"))

    def _fail_all(self, err: Exception) -> None:
        with self._pending_lock:
            self._closed_error = err
            pending = list(self._pending.values())
            self._pending.clear()
        for q in pending:
            q.put({"__transport_error__": err})

    def request(self, payload: Dict[str, Any], wait_timeout: Optional[float] = None) -> Dict[str, Any]:
        if self._closed:
            raise VersShellError("session is closed")

        q: "queue.Queue[Dict[str, Any]]" = queue.Queue(maxsize=1)
        with self._pending_lock:
            if self._closed_error is not None:
                raise self._closed_error
            req_id = self._next_id
            self._next_id += 1
            self._pending[req_id] = q

        wire = dict(payload)
        wire["id"] = req_id
        encoded = (json.dumps(wire) + "\n").encode("utf-8")
        try:
            with self._write_lock:
                self._sock.sendall(encoded)
        except OSError as exc:
            with self._pending_lock:
                self._pending.pop(req_id, None)
            raise VersShellError(f"socket send failed: {exc}") from exc

        effective_timeout = self._timeout if wait_timeout is None else wait_timeout
        try:
            reply = q.get(timeout=effective_timeout)
        except queue.Empty as exc:
            with self._pending_lock:
                self._pending.pop(req_id, None)
            raise VersShellError(f"timed out waiting for response after {effective_timeout:.1f}s") from exc

        if "__transport_error__" in reply:
            raise reply["__transport_error__"]
        return reply

    def close(self) -> None:
        if self._closed:
            return
        self._closed = True
        try:
            self._sock.shutdown(socket.SHUT_RDWR)
        except OSError:
            pass
        try:
            self._rfile.close()
        except OSError:
            pass
        try:
            self._sock.close()
        except OSError:
            pass


class _HttpTransport:
    """Zero-dependency urllib HTTP/1.1 JSON transport."""

    def __init__(
        self,
        base_url: str,
        timeout: float = 60.0,
        *,
        api_key: Optional[str] = None,
        template: Optional[str] = None,
        env: Optional[Dict[str, str]] = None,
        session_id: Optional[str] = None,
    ) -> None:
        url = base_url.strip().rstrip("/")
        if "://" not in url:
            url = f"http://{url}"
        self._base_url = url
        self._timeout = timeout
        self._api_key = api_key
        self._closed = False

        body: Dict[str, Any] = {}
        if session_id:
            body["session_id"] = session_id
        if template:
            body["template"] = template
        if env:
            body["env"] = env
        created = self.raw_request("POST", "/v1/sessions", body, timeout=timeout)
        if not created.get("ok", True) or not created.get("session_id"):
            raise VersShellError(f"failed to create HTTP session: {created!r}")
        self.session_id: str = str(created["session_id"])
        self.cwd: str = str(created.get("cwd", "/work"))
        self.fs_disk: Optional[str] = created.get("fs_disk")
        self.template: str = str(created.get("template", "default"))

    def raw_request(
        self,
        method: str,
        path: str,
        body: Optional[Dict[str, Any]] = None,
        timeout: Optional[float] = None,
    ) -> Dict[str, Any]:
        data: Optional[bytes] = None
        headers = {"Accept": "application/json"}
        if self._api_key:
            headers["Authorization"] = f"Bearer {self._api_key}"
        if body is not None:
            data = json.dumps(body).encode("utf-8")
            headers["Content-Type"] = "application/json"
        eff_timeout = self._timeout if timeout is None else timeout
        raw = _HTTP_POOL.request_bytes(
            self._base_url, method, path, headers=headers, body=data, timeout=eff_timeout
        )
        if not raw:
            return {"ok": True}
        return json.loads(raw.decode("utf-8"))

    def session_path(self, suffix: str = "") -> str:
        sid = urllib.parse.quote(self.session_id, safe="")
        return f"/v1/sessions/{sid}{suffix}"

    def close(self) -> None:
        if self._closed:
            return
        self._closed = True
        try:
            self.raw_request("DELETE", self.session_path(), timeout=5.0)
        except Exception:
            pass


class VersShell:
    """High-level Disaggregated Ghost Shell client for agents & automation."""

    def __init__(self, transport: Union[_SocketTransport, _HttpTransport]) -> None:
        self._transport = transport
        self.session_id: str = transport.session_id
        self.cwd: str = transport.cwd
        self.fs_disk: Optional[str] = transport.fs_disk

    @classmethod
    def connect_socket(
        cls, path: Union[str, os.PathLike[str]], *, timeout: float = 60.0
    ) -> "VersShell":
        return cls(_SocketTransport(path, timeout=timeout))

    @classmethod
    def connect_http(
        cls,
        base_url: str,
        *,
        timeout: float = 60.0,
        api_key: Optional[str] = None,
        template: Optional[str] = None,
        env: Optional[Dict[str, str]] = None,
        session_id: Optional[str] = None,
    ) -> "VersShell":
        return cls(
            _HttpTransport(
                base_url,
                timeout=timeout,
                api_key=api_key,
                template=template,
                env=env,
                session_id=session_id,
            )
        )

    @staticmethod
    def _http_json(
        base_url: str,
        method: str,
        path: str,
        *,
        api_key: Optional[str] = None,
        body: Optional[Dict[str, Any]] = None,
        timeout: float = 15.0,
    ) -> Dict[str, Any]:
        url = base_url.strip().rstrip("/")
        if "://" not in url:
            url = f"http://{url}"
        data: Optional[bytes] = None
        headers = {"Accept": "application/json"}
        if api_key:
            headers["Authorization"] = f"Bearer {api_key}"
        if body is not None:
            data = json.dumps(body).encode("utf-8")
            headers["Content-Type"] = "application/json"
        raw = _HTTP_POOL.request_bytes(
            url, method, path, headers=headers, body=data, timeout=timeout
        )
        return json.loads(raw.decode("utf-8")) if raw else {"ok": True}

    @staticmethod
    def http_healthz(base_url: str, *, timeout: float = 5.0) -> Dict[str, Any]:
        res = VersShell._http_json(base_url, "GET", "/healthz", timeout=timeout)
        if "ok" not in res:
            res = dict(res)
            res["ok"] = res.get("status") == "ok"
        return res

    @staticmethod
    def list_templates(
        base_url: str, *, api_key: Optional[str] = None, timeout: float = 15.0
    ) -> List[Dict[str, Any]]:
        """List global templates (`default`) and custom OCI templates owned by this API key's tenant."""
        res = VersShell._http_json(base_url, "GET", "/v1/templates", api_key=api_key, timeout=timeout)
        return list(res.get("templates", []))

    @staticmethod
    def get_template(
        base_url: str, name: str, *, api_key: Optional[str] = None, timeout: float = 15.0
    ) -> Dict[str, Any]:
        """Fetch status and metadata for a single template (`building` | `ready` | `failed`)."""
        quoted = urllib.parse.quote(name, safe="")
        res = VersShell._http_json(
            base_url, "GET", f"/v1/templates/{quoted}", api_key=api_key, timeout=timeout
        )
        return dict(res.get("template", res))

    @staticmethod
    def ingest_template(
        base_url: str,
        name: str,
        image: str,
        *,
        api_key: Optional[str] = None,
        size_mib: Optional[int] = None,
        username: Optional[str] = None,
        password: Optional[str] = None,
        force_rebuild: bool = False,
        wait: bool = True,
        poll_interval: float = 0.5,
        timeout: float = 300.0,
    ) -> Dict[str, Any]:
        """Ingest a public or private OCI image as a tenant-scoped template (`POST /v1/templates`).

        When `wait=True` (default), polls `GET /v1/templates/:name` until `status == 'ready'`
        (raising `VersShellError` on failure or timeout).
        """
        payload: Dict[str, Any] = {"name": name, "image": image}
        if size_mib is not None:
            payload["size_mib"] = int(size_mib)
        if username is not None and password is not None:
            payload["auth"] = {"username": username, "password": password}
        if force_rebuild:
            payload["force_rebuild"] = True
        res = VersShell._http_json(
            base_url, "POST", "/v1/templates", api_key=api_key, body=payload, timeout=30.0
        )
        tmpl = dict(res.get("template", res))
        if not wait or tmpl.get("status") == "ready":
            return tmpl
        deadline = time.monotonic() + timeout
        while time.monotonic() < deadline:
            time.sleep(max(0.1, poll_interval))
            tmpl = VersShell.get_template(base_url, name, api_key=api_key)
            status = tmpl.get("status")
            if status == "ready":
                return tmpl
            if status == "failed":
                raise VersShellError(
                    f"template '{name}' build failed: {tmpl.get('error', 'unknown error')}"
                )
        raise VersShellError(f"timed out waiting for template '{name}' to become ready")

    @staticmethod
    def delete_template(
        base_url: str, name: str, *, api_key: Optional[str] = None, timeout: float = 15.0
    ) -> Dict[str, Any]:
        """Delete a tenant-owned template (`DELETE /v1/templates/:name`)."""
        quoted = urllib.parse.quote(name, safe="")
        return VersShell._http_json(
            base_url, "DELETE", f"/v1/templates/{quoted}", api_key=api_key, timeout=timeout
        )

    @staticmethod
    def list_sessions(
        base_url: str, *, api_key: Optional[str] = None, timeout: float = 15.0
    ) -> List[Dict[str, Any]]:
        """List active sessions owned by this API key's tenant (`GET /v1/sessions`)."""
        res = VersShell._http_json(base_url, "GET", "/v1/sessions", api_key=api_key, timeout=timeout)
        return list(res.get("sessions", []))

    def __enter__(self) -> "VersShell":
        return self

    def __exit__(self, exc_type: Any, exc: Any, tb: Any) -> None:
        self.close()

    def close(self) -> None:
        self._transport.close()

    def exec(
        self,
        cmd: str,
        timeout_ms: int = 30000,
        *,
        env: Optional[Dict[str, str]] = None,
    ) -> ExecResult:
        wait_secs = max(self._transport._timeout, (timeout_ms / 1000.0) + 10.0)
        body: Dict[str, Any] = {"command": cmd, "timeout_ms": int(timeout_ms)}
        if env:
            body["env"] = dict(env)
        if isinstance(self._transport, _SocketTransport):
            reply = self._transport.request(
                {"op": "exec", **body},
                wait_timeout=wait_secs,
            )
        else:
            reply = self._transport.raw_request(
                "POST",
                self._transport.session_path("/exec"),
                body,
                timeout=wait_secs,
            )
        result = ExecResult.from_reply(reply, default_cwd=self.cwd)
        self.cwd = result.cwd
        return result

    def rpc(
        self,
        *,
        code: Optional[str] = None,
        payload: Optional[str] = None,
        timeout_ms: int = 30000,
        env: Optional[Dict[str, str]] = None,
        hot_grace_ms: Optional[int] = None,
    ) -> ExecResult:
        """Invoke the template's pre-warmed resident worker (`POST /v1/sessions/:id/rpc`)."""
        if isinstance(self._transport, _SocketTransport):
            raise VersShellError("resident /rpc is only supported over HTTP transport")
        wait_secs = max(self._transport._timeout, (timeout_ms / 1000.0) + 10.0)
        body: Dict[str, Any] = {"timeout_ms": int(timeout_ms)}
        if payload is not None:
            body["payload"] = payload
        elif code is not None:
            body["code"] = code
        else:
            raise ValueError("rpc() requires either code= or payload=")
        if env:
            body["env"] = dict(env)
        if hot_grace_ms is not None:
            body["hot_grace_ms"] = int(hot_grace_ms)
        reply = self._transport.raw_request(
            "POST",
            self._transport.session_path("/rpc"),
            body,
            timeout=wait_secs,
        )
        result = ExecResult.from_reply(reply, default_cwd=self.cwd)
        self.cwd = result.cwd
        return result

    def park(self) -> Dict[str, Any]:
        """Immediately flush and park any hot-grace resident VM back to 0 VMs alive."""
        if isinstance(self._transport, _SocketTransport):
            raise VersShellError("park() is only supported over HTTP transport")
        return self._transport.raw_request(
            "POST",
            self._transport.session_path("/park"),
            {},
        )

    def exec_stream(
        self,
        cmd: str,
        *,
        on_stdout: Optional[Any] = None,
        on_stderr: Optional[Any] = None,
        timeout_ms: int = 30000,
        env: Optional[Dict[str, str]] = None,
    ) -> ExecResult:
        """Execute `cmd` with live `stdout`/`stderr` streaming callbacks (HTTP NDJSON)."""
        if not isinstance(self._transport, _HttpTransport):
            res = self.exec(cmd, timeout_ms=timeout_ms, env=env)
            if on_stdout and res.output:
                on_stdout(res.output)
            return res
        wait_secs = max(self._transport._timeout, (timeout_ms / 1000.0) + 10.0)
        req_path = self._transport.session_path("/exec/stream")
        headers = {
            "Accept": "application/x-ndjson",
            "Content-Type": "application/json",
        }
        if self._transport._api_key:
            headers["Authorization"] = f"Bearer {self._transport._api_key}"
        body: Dict[str, Any] = {"command": cmd, "timeout_ms": int(timeout_ms)}
        if env:
            body["env"] = dict(env)
        payload = json.dumps(body).encode("utf-8")
        final_reply: Dict[str, Any] = {"ok": False, "error": "stream ended without exit event"}

        def _handle_line(raw_line: bytes) -> None:
            nonlocal final_reply
            line = raw_line.decode("utf-8", errors="replace").strip()
            if not line:
                return
            ev = json.loads(line)
            kind = ev.get("type")
            if kind == "stdout" and on_stdout:
                on_stdout(str(ev.get("data", "")))
            elif kind == "stderr" and on_stderr:
                on_stderr(str(ev.get("data", "")))
            elif kind == "exit":
                final_reply = ev

        _HTTP_POOL.stream_lines(
            self._transport._base_url,
            "POST",
            req_path,
            headers=headers,
            body=payload,
            timeout=wait_secs,
            on_line=_handle_line,
        )
        result = ExecResult.from_reply(final_reply, default_cwd=self.cwd)
        self.cwd = result.cwd
        return result

    def write_file(self, path: str, data: Union[bytes, str]) -> Dict[str, Any]:
        """Write a file to `/work` (CoW overlay or attached vers-fs disk)."""
        if not isinstance(self._transport, _HttpTransport):
            raise VersShellError("write_file requires HTTP transport")
        raw = data.encode("utf-8") if isinstance(data, str) else data
        q = urllib.parse.quote(path, safe="/")
        req_path = f"{self._transport.session_path('/files')}?path={q}"
        headers = {"Content-Type": "application/octet-stream"}
        if self._transport._api_key:
            headers["Authorization"] = f"Bearer {self._transport._api_key}"
        resp_raw = _HTTP_POOL.request_bytes(
            self._transport._base_url,
            "PUT",
            req_path,
            headers=headers,
            body=raw,
            timeout=self._transport._timeout,
        )
        return json.loads(resp_raw.decode("utf-8")) if resp_raw else {"ok": True}

    def read_file(self, path: str) -> bytes:
        """Read raw bytes from `/work` (CoW overlay or attached vers-fs disk)."""
        if not isinstance(self._transport, _HttpTransport):
            raise VersShellError("read_file requires HTTP transport")
        q = urllib.parse.quote(path, safe="/")
        req_path = f"{self._transport.session_path('/files')}?path={q}"
        headers: Dict[str, str] = {}
        if self._transport._api_key:
            headers["Authorization"] = f"Bearer {self._transport._api_key}"
        return _HTTP_POOL.request_bytes(
            self._transport._base_url,
            "GET",
            req_path,
            headers=headers,
            timeout=self._transport._timeout,
        )

    def interrupt(self) -> bool:
        if isinstance(self._transport, _SocketTransport):
            reply = self._transport.request({"op": "interrupt"}, wait_timeout=10.0)
        else:
            reply = self._transport.raw_request(
                "POST",
                self._transport.session_path("/interrupt"),
                {},
                timeout=10.0,
            )
        return bool(reply.get("interrupted", False))

    def branch(self, name: str) -> BranchResult:
        if isinstance(self._transport, _SocketTransport):
            reply = self._transport.request({"op": "branch", "name": name})
        else:
            reply = self._transport.raw_request(
                "POST",
                self._transport.session_path("/branch"),
                {"name": name},
            )
        if not reply.get("ok"):
            raise VersShellError(str(reply.get("error", f"branch '{name}' failed")))
        res = BranchResult.from_dict(reply.get("branch") or {})
        self.cwd = res.cwd
        self.fs_disk = res.fs_disk
        return res

    def checkout(self, name: str) -> BranchResult:
        if isinstance(self._transport, _SocketTransport):
            reply = self._transport.request({"op": "checkout", "name": name})
        else:
            reply = self._transport.raw_request(
                "POST",
                self._transport.session_path("/checkout"),
                {"name": name},
            )
        if not reply.get("ok"):
            raise VersShellError(str(reply.get("error", f"checkout '{name}' failed")))
        res = BranchResult.from_dict(reply.get("branch") or {})
        self.cwd = res.cwd
        self.fs_disk = res.fs_disk
        return res

    def undo(self) -> UndoResult:
        if isinstance(self._transport, _SocketTransport):
            reply = self._transport.request({"op": "undo"})
        else:
            reply = self._transport.raw_request(
                "POST",
                self._transport.session_path("/undo"),
                {},
            )
        if not reply.get("ok"):
            raise VersShellError(str(reply.get("error", "undo failed")))
        res = UndoResult.from_dict(reply.get("undo") or {})
        self.cwd = res.cwd
        return res

    def services(self) -> List[ServiceSummary]:
        if isinstance(self._transport, _SocketTransport):
            reply = self._transport.request({"op": "services"})
        else:
            reply = self._transport.raw_request(
                "GET",
                self._transport.session_path("/services"),
            )
        if not reply.get("ok"):
            raise VersShellError(str(reply.get("error", "services query failed")))
        return [ServiceSummary.from_dict(s) for s in (reply.get("services") or [])]

    def stop_service(self, port: Union[int, str]) -> StopServiceResult:
        if isinstance(self._transport, _SocketTransport):
            reply = self._transport.request({"op": "stop_service", "port": port})
        else:
            port_seg = urllib.parse.quote(str(port), safe="")
            reply = self._transport.raw_request(
                "DELETE",
                self._transport.session_path(f"/services/{port_seg}"),
            )
        if not reply.get("ok"):
            raise VersShellError(str(reply.get("error", f"stop_service({port}) failed")))
        return StopServiceResult(
            stopped=int(reply.get("stopped", 0)),
            target=str(reply.get("target", str(port))),
            cwd=str(reply.get("cwd", self.cwd)),
        )

    def status(self) -> SessionStatus:
        if isinstance(self._transport, _SocketTransport):
            reply = self._transport.request({"op": "status"})
        else:
            reply = self._transport.raw_request(
                "GET",
                self._transport.session_path("/status"),
            )
        if not reply.get("ok"):
            raise VersShellError(str(reply.get("error", "status query failed")))
        st = SessionStatus.from_reply(reply, default_session_id=self.session_id)
        self.cwd = st.cwd
        self.fs_disk = st.fs_disk
        return st

    # ------------------------------------------------------------------
    # Built-in OpenAI-compatible LLM Agent Tool Calling Helpers
    # ------------------------------------------------------------------

    def openai_tools(self) -> List[Dict[str, Any]]:
        """Return OpenAI function-calling tool definitions for this shell session."""
        return [
            {
                "type": "function",
                "function": {
                    "name": "shell_exec",
                    "description": (
                        "Execute a shell command inside an isolated sub-millisecond hardware "
                        "micro-VM. Filesystem changes, cwd, and environment variables persist "
                        "across calls; background TCP servers automatically become Wake-on-TCP "
                        "disaggregated services."
                    ),
                    "parameters": {
                        "type": "object",
                        "properties": {
                            "command": {
                                "type": "string",
                                "description": "Shell command line to execute via /bin/sh -c.",
                            },
                            "timeout_ms": {
                                "type": "integer",
                                "description": "Command timeout in milliseconds (default 30000).",
                                "default": 30000,
                            },
                        },
                        "required": ["command"],
                    },
                },
            },
            {
                "type": "function",
                "function": {
                    "name": "shell_branch",
                    "description": (
                        "Create an O(1) Copy-on-Write checkpoint/branch of the entire filesystem, "
                        "working directory, and shell state before risky edits or experiments."
                    ),
                    "parameters": {
                        "type": "object",
                        "properties": {
                            "name": {
                                "type": "string",
                                "description": "Branch name to save.",
                            },
                        },
                        "required": ["name"],
                    },
                },
            },
            {
                "type": "function",
                "function": {
                    "name": "shell_checkout",
                    "description": (
                        "Instantly switch the session back to a previously saved O(1) CoW branch."
                    ),
                    "parameters": {
                        "type": "object",
                        "properties": {
                            "name": {
                                "type": "string",
                                "description": "Branch name to restore.",
                            },
                        },
                        "required": ["name"],
                    },
                },
            },
            {
                "type": "function",
                "function": {
                    "name": "shell_services",
                    "description": (
                        "List active Wake-on-TCP disaggregated micro-VM services running in this "
                        "session (port, bind address, RAM delta, wake count, wake latency)."
                    ),
                    "parameters": {
                        "type": "object",
                        "properties": {},
                    },
                },
            },
        ]

    def handle_tool_call(
        self, name: str, arguments: Union[str, Dict[str, Any], None] = None
    ) -> str:
        """Execute an OpenAI tool call and return a JSON string suitable for a tool message."""
        try:
            if arguments is None:
                args: Dict[str, Any] = {}
            elif isinstance(arguments, str):
                decoded = json.loads(arguments) if arguments.strip() else {}
                if not isinstance(decoded, dict):
                    return json.dumps({"ok": False, "error": "tool arguments must be a JSON object"})
                args = decoded
            elif isinstance(arguments, dict):
                args = arguments
            else:
                return json.dumps(
                    {
                        "ok": False,
                        "error": f"unsupported tool arguments type: {type(arguments).__name__}",
                    }
                )

            if name == "shell_exec":
                cmd = args.get("command")
                if not isinstance(cmd, str) or not cmd:
                    return json.dumps(
                        {"ok": False, "error": "missing required string argument 'command'"}
                    )
                raw_timeout = args.get("timeout_ms", 30000)
                if isinstance(raw_timeout, bool) or not isinstance(raw_timeout, int) or raw_timeout <= 0:
                    return json.dumps(
                        {"ok": False, "error": "invalid 'timeout_ms': expected positive integer"}
                    )
                res = self.exec(cmd, timeout_ms=raw_timeout)
                return json.dumps(res.to_dict())
            if name == "shell_branch":
                bname = args.get("name")
                if not isinstance(bname, str) or not bname:
                    return json.dumps(
                        {"ok": False, "error": "missing required string argument 'name'"}
                    )
                res = self.branch(bname)
                return json.dumps({"ok": True, "branch": res.to_dict()})
            if name == "shell_checkout":
                bname = args.get("name")
                if not isinstance(bname, str) or not bname:
                    return json.dumps(
                        {"ok": False, "error": "missing required string argument 'name'"}
                    )
                res = self.checkout(bname)
                return json.dumps({"ok": True, "branch": res.to_dict()})
            if name == "shell_services":
                svcs = [s.to_dict() for s in self.services()]
                return json.dumps({"ok": True, "services": svcs})
            return json.dumps({"ok": False, "error": f"unknown tool: {name}"})
        except Exception as exc:
            return json.dumps({"ok": False, "error": str(exc)})


class Burst:
    """High-level Vers Burst client holding `base_url` and `api_key` defaults.

    Reads `VERS_API_KEY` and `VERS_BURST_URL` from the environment when omitted,
    defaulting `base_url` to `https://burst.vers.sh`.
    """

    def __init__(
        self,
        api_key: Optional[str] = None,
        *,
        base_url: Optional[str] = None,
        timeout: float = 60.0,
    ) -> None:
        self.api_key: Optional[str] = api_key if api_key is not None else os.environ.get("VERS_API_KEY")
        raw_url = base_url if base_url is not None else (os.environ.get("VERS_BURST_URL") or DEFAULT_BASE_URL)
        cleaned = raw_url.strip().rstrip("/")
        self.base_url: str = cleaned if "://" in cleaned else f"http://{cleaned}"
        self.timeout: float = timeout

    def healthz(self, *, timeout: float = 5.0) -> Dict[str, Any]:
        return VersShell.http_healthz(self.base_url, timeout=timeout)

    def session(
        self,
        *,
        template: Optional[str] = None,
        env: Optional[Dict[str, str]] = None,
        session_id: Optional[str] = None,
        timeout: Optional[float] = None,
    ) -> VersShell:
        """Create and return a new sandbox session (supports `with burst.session() as sh:`)."""
        return VersShell.connect_http(
            self.base_url,
            timeout=self.timeout if timeout is None else timeout,
            api_key=self.api_key,
            template=template,
            env=env,
            session_id=session_id,
        )

    def list_sessions(self, *, timeout: float = 15.0) -> List[Dict[str, Any]]:
        return VersShell.list_sessions(self.base_url, api_key=self.api_key, timeout=timeout)

    def delete_session(self, session_id: str, *, timeout: float = 15.0) -> Dict[str, Any]:
        quoted = urllib.parse.quote(session_id, safe="")
        return VersShell._http_json(
            self.base_url,
            "DELETE",
            f"/v1/sessions/{quoted}",
            api_key=self.api_key,
            timeout=timeout,
        )

    def list_templates(self, *, timeout: float = 15.0) -> List[Dict[str, Any]]:
        return VersShell.list_templates(self.base_url, api_key=self.api_key, timeout=timeout)

    def get_template(self, name: str, *, timeout: float = 15.0) -> Dict[str, Any]:
        return VersShell.get_template(self.base_url, name, api_key=self.api_key, timeout=timeout)

    def ingest_template(
        self,
        name: str,
        image: str,
        *,
        size_mib: Optional[int] = None,
        username: Optional[str] = None,
        password: Optional[str] = None,
        force_rebuild: bool = False,
        wait: bool = True,
        poll_interval: float = 0.5,
        timeout: float = 300.0,
    ) -> Dict[str, Any]:
        return VersShell.ingest_template(
            self.base_url,
            name,
            image,
            api_key=self.api_key,
            size_mib=size_mib,
            username=username,
            password=password,
            force_rebuild=force_rebuild,
            wait=wait,
            poll_interval=poll_interval,
            timeout=timeout,
        )

    def delete_template(self, name: str, *, timeout: float = 15.0) -> Dict[str, Any]:
        return VersShell.delete_template(self.base_url, name, api_key=self.api_key, timeout=timeout)


__all__ = [
    "DEFAULT_BASE_URL",
    "BranchResult",
    "Burst",
    "BurstError",
    "ExecResult",
    "ServiceSummary",
    "SessionStatus",
    "StopServiceResult",
    "UndoResult",
    "VersShell",
    "VersShellError",
]
