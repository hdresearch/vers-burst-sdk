#!/usr/bin/env python3
"""Shared mock Burst HTTP server for Python & TypeScript SDK contract tests."""
from __future__ import annotations

from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
import json
import os
import sys
import urllib.parse
from typing import Any, Dict, List

EXPECTED_API_KEY = "vsk_contract_test_key"


class MockState:
    def __init__(self) -> None:
        self.sessions: Dict[str, Dict[str, Any]] = {}
        self.templates: Dict[str, Dict[str, Any]] = {
            "default": {"name": "default", "status": "ready", "sealed": True}
        }
        self.template_polls: Dict[str, int] = {}
        self.next_sid = 1


STATE = MockState()


class BurstMockHandler(BaseHTTPRequestHandler):
    protocol_version = "HTTP/1.1"

    def log_message(self, format: str, *args: Any) -> None:  # noqa: A002
        pass

    def _send_json(self, code: int, payload: Dict[str, Any]) -> None:
        raw = json.dumps(payload).encode("utf-8")
        self.send_response(code)
        self.send_header("Content-Type", "application/json")
        self.send_header("Content-Length", str(len(raw)))
        self.end_headers()
        self.wfile.write(raw)

    def _send_bytes(self, code: int, data: bytes, extra_headers: Dict[str, str] | None = None) -> None:
        self.send_response(code)
        self.send_header("Content-Type", "application/octet-stream")
        self.send_header("Content-Length", str(len(data)))
        for k, v in (extra_headers or {}).items():
            self.send_header(k, v)
        self.end_headers()
        self.wfile.write(data)

    def _check_auth(self) -> bool:
        auth = self.headers.get("Authorization", "")
        if auth != f"Bearer {EXPECTED_API_KEY}":
            self._read_body()
            self._send_json(401, {"ok": False, "error": "unauthorized"})
            return False
        return True

    def _read_body(self) -> bytes:
        length = int(self.headers.get("Content-Length", "0") or "0")
        return self.rfile.read(length) if length > 0 else b""

    def _read_json(self) -> Dict[str, Any]:
        raw = self._read_body()
        return json.loads(raw.decode("utf-8")) if raw else {}

    def do_GET(self) -> None:  # noqa: N802
        parsed = urllib.parse.urlparse(self.path)
        path = parsed.path
        qs = urllib.parse.parse_qs(parsed.query)

        if path == "/healthz":
            # Burst router format (uses status: "ok", no top-level ok bool)
            self._send_json(200, {"status": "ok", "healthy_backends": 1, "total_backends": 1})
            return

        if not self._check_auth():
            return

        if path == "/v1/sessions":
            items = [
                {"session_id": sid, "template": s["template"], "cwd": s["cwd"]}
                for sid, s in STATE.sessions.items()
            ]
            self._send_json(200, {"ok": True, "sessions": items})
            return

        if path == "/v1/templates":
            self._send_json(200, {"ok": True, "templates": list(STATE.templates.values())})
            return

        if path.startswith("/v1/templates/"):
            name = urllib.parse.unquote(path[len("/v1/templates/") :])
            tmpl = STATE.templates.get(name)
            if not tmpl:
                self._send_json(404, {"ok": False, "error": f"template '{name}' not found"})
                return
            if tmpl.get("status") == "building":
                polls = STATE.template_polls.get(name, 0) + 1
                STATE.template_polls[name] = polls
                if polls >= 2:
                    tmpl["status"] = "ready"
                    tmpl["manifest_digest"] = "sha256:deadbeef"
            self._send_json(200, {"ok": True, "template": tmpl})
            return

        parts = [p for p in path.split("/") if p]
        if len(parts) == 4 and parts[0] == "v1" and parts[1] == "sessions":
            sid = urllib.parse.unquote(parts[2])
            sess = STATE.sessions.get(sid)
            if not sess:
                self._send_json(404, {"ok": False, "error": "session not found"})
                return
            sub = parts[3]
            if sub == "files":
                rel = (qs.get("path") or [""])[0]
                if ".." in rel or rel.startswith("/etc"):
                    self._send_json(400, {"ok": False, "error": "path must stay inside /work"})
                    return
                if rel not in sess["files"]:
                    self._send_json(404, {"ok": False, "error": f"file not found: {rel}"})
                    return
                self._send_bytes(200, sess["files"][rel], {"X-Vers-VMs-Summoned": "1"})
                return
            if sub == "status":
                self._send_json(
                    200,
                    {
                        "ok": True,
                        "session_id": sid,
                        "cwd": sess["cwd"],
                        "status": {
                            "mode": "Ghost",
                            "cwd": sess["cwd"],
                            "env_vars": len(sess["env"]),
                            "checkpoints": len(sess["history"]),
                            "branches": sorted(sess["branches"].keys()),
                            "disk_delta_kib": 4,
                            "ram_delta_kib": 0,
                            "fs_disk": None,
                            "services_count": len(sess["services"]),
                            "vms_alive": 0,
                        },
                    },
                )
                return
            if sub == "services":
                self._send_json(200, {"ok": True, "services": list(sess["services"].values())})
                return

        self._send_json(404, {"ok": False, "error": f"unknown route GET {path}"})

    def do_POST(self) -> None:  # noqa: N802
        parsed = urllib.parse.urlparse(self.path)
        path = parsed.path
        if not self._check_auth():
            return
        body = self._read_json()

        if path == "/v1/sessions":
            sid = body.get("session_id") or f"s-mock-{STATE.next_sid}"
            STATE.next_sid += 1
            tmpl = body.get("template") or "default"
            env = dict(body.get("env") or {})
            STATE.sessions[sid] = {
                "template": tmpl,
                "env": env,
                "cwd": "/work",
                "files": {},
                "branches": {},
                "history": [],
                "services": {
                    "8080": {
                        "port": 8080,
                        "tap_port": 18080,
                        "bind_addr": "10.77.0.1:18080",
                        "label": "demo-http",
                        "ram_kib": 128,
                        "disk_kib": 4,
                        "wake_count": 1,
                        "last_wake_us": 420,
                        "last_sleep_us": 110,
                    }
                },
            }
            self._send_json(200, {"ok": True, "session_id": sid, "cwd": "/work", "template": tmpl})
            return

        if path == "/v1/templates":
            name = str(body.get("name", ""))
            image = str(body.get("image", ""))
            if not name or not image:
                self._send_json(400, {"ok": False, "error": "name and image are required"})
                return
            tmpl = {
                "name": name,
                "image": image,
                "size_mib": int(body.get("size_mib") or 512),
                "status": "building",
            }
            STATE.templates[name] = tmpl
            STATE.template_polls[name] = 0
            self._send_json(202, {"ok": True, "template": tmpl})
            return

        parts = [p for p in path.split("/") if p]
        if len(parts) >= 4 and parts[0] == "v1" and parts[1] == "sessions":
            sid = urllib.parse.unquote(parts[2])
            sess = STATE.sessions.get(sid)
            if not sess:
                self._send_json(404, {"ok": False, "error": "session not found"})
                return
            sub = "/".join(parts[3:])
            if sub == "exec":
                cmd = str(body.get("command", ""))
                sess["history"].append(dict(sess["files"]))
                merged_env = {**sess["env"], **dict(body.get("env") or {})}
                out = f"ran:{cmd}|tmpl={sess['template']}|env={merged_env.get('FOO', '')}\n"
                self._send_json(
                    200,
                    {
                        "ok": True,
                        "cwd": sess["cwd"],
                        "result": {
                            "exit_code": 0,
                            "output": out,
                            "summon_us": 250,
                            "exec_us": 900,
                            "vanish_us": 120,
                            "disk_delta_kib": 4,
                            "ram_delta_kib": 0,
                            "mode_label": "ghost",
                        },
                    },
                )
                return
            if sub == "exec/stream":
                cmd = str(body.get("command", ""))
                events: List[Dict[str, Any]] = [
                    {"type": "stdout", "data": f"chunk1:{cmd}\n"},
                    {"type": "stderr", "data": "warn1\n"},
                    {
                        "type": "exit",
                        "ok": True,
                        "cwd": sess["cwd"],
                        "result": {"exit_code": 0, "output": f"chunk1:{cmd}\n", "summon_us": 200},
                    },
                ]
                raw = "".join(json.dumps(e) + "\n" for e in events).encode("utf-8")
                self.send_response(200)
                self.send_header("Content-Type", "application/x-ndjson")
                self.send_header("Content-Length", str(len(raw)))
                self.end_headers()
                self.wfile.write(raw)
                return
            if sub == "rpc":
                code = body.get("code") or body.get("payload") or ""
                self._send_json(
                    200,
                    {
                        "ok": True,
                        "cwd": sess["cwd"],
                        "result": {"exit_code": 0, "output": f"rpc:{code}", "summon_us": 150},
                    },
                )
                return
            if sub == "park":
                self._send_json(200, {"ok": True, "parked": True, "elapsed_us": 80, "vms_alive": 0})
                return
            if sub == "interrupt":
                self._send_json(200, {"ok": True, "interrupted": True})
                return
            if sub == "branch":
                bname = str(body.get("name", ""))
                sess["branches"][bname] = dict(sess["files"])
                self._send_json(
                    200,
                    {
                        "ok": True,
                        "branch": {
                            "name": bname,
                            "durable_fs": False,
                            "elapsed_us": 12,
                            "cwd": sess["cwd"],
                            "mode": "Ghost",
                            "fs_disk": None,
                        },
                    },
                )
                return
            if sub == "checkout":
                bname = str(body.get("name", ""))
                if bname not in sess["branches"]:
                    self._send_json(404, {"ok": False, "error": f"unknown branch '{bname}'"})
                    return
                sess["files"] = dict(sess["branches"][bname])
                self._send_json(
                    200,
                    {
                        "ok": True,
                        "branch": {
                            "name": bname,
                            "durable_fs": False,
                            "elapsed_us": 9,
                            "cwd": sess["cwd"],
                            "mode": "Ghost",
                            "fs_disk": None,
                        },
                    },
                )
                return
            if sub == "undo":
                reverted = bool(sess["history"])
                if reverted:
                    sess["files"] = sess["history"].pop()
                self._send_json(
                    200,
                    {
                        "ok": True,
                        "undo": {
                            "reverted": reverted,
                            "elapsed_us": 8,
                            "cwd": sess["cwd"],
                            "mode": "Ghost",
                            "checkpoints_remaining": len(sess["history"]),
                        },
                    },
                )
                return

        self._send_json(404, {"ok": False, "error": f"unknown route POST {path}"})

    def do_PUT(self) -> None:  # noqa: N802
        parsed = urllib.parse.urlparse(self.path)
        path = parsed.path
        qs = urllib.parse.parse_qs(parsed.query)
        if not self._check_auth():
            return
        raw = self._read_body()
        parts = [p for p in path.split("/") if p]
        if len(parts) == 4 and parts[0] == "v1" and parts[1] == "sessions" and parts[3] == "files":
            sid = urllib.parse.unquote(parts[2])
            sess = STATE.sessions.get(sid)
            if not sess:
                self._send_json(404, {"ok": False, "error": "session not found"})
                return
            rel = (qs.get("path") or [""])[0]
            if ".." in rel or rel.startswith("/etc"):
                self._send_json(400, {"ok": False, "error": "path must stay inside /work"})
                return
            sess["files"][rel] = raw
            self._send_json(200, {"ok": True, "path": rel, "bytes": len(raw), "vms_summoned": 1})
            return
        self._send_json(404, {"ok": False, "error": f"unknown route PUT {path}"})

    def do_DELETE(self) -> None:  # noqa: N802
        parsed = urllib.parse.urlparse(self.path)
        path = parsed.path
        if not self._check_auth():
            return
        if path.startswith("/v1/templates/"):
            name = urllib.parse.unquote(path[len("/v1/templates/") :])
            if name not in STATE.templates or name == "default":
                self._send_json(404, {"ok": False, "error": f"cannot delete template '{name}'"})
                return
            STATE.templates.pop(name, None)
            self._send_json(200, {"ok": True, "deleted": name})
            return

        parts = [p for p in path.split("/") if p]
        if len(parts) == 3 and parts[0] == "v1" and parts[1] == "sessions":
            sid = urllib.parse.unquote(parts[2])
            STATE.sessions.pop(sid, None)
            self._send_json(200, {"ok": True, "deleted": sid})
            return
        if len(parts) == 5 and parts[0] == "v1" and parts[1] == "sessions" and parts[3] == "services":
            sid = urllib.parse.unquote(parts[2])
            port = urllib.parse.unquote(parts[4])
            sess = STATE.sessions.get(sid)
            if not sess:
                self._send_json(404, {"ok": False, "error": "session not found"})
                return
            if port == "all":
                count = len(sess["services"])
                sess["services"].clear()
            else:
                count = 1 if sess["services"].pop(port, None) is not None else 0
            self._send_json(200, {"ok": True, "stopped": count, "target": port, "cwd": sess["cwd"]})
            return

        self._send_json(404, {"ok": False, "error": f"unknown route DELETE {path}"})


def main() -> None:
    port = int(os.environ.get("MOCK_PORT", "0"))
    server = ThreadingHTTPServer(("127.0.0.1", port), BurstMockHandler)
    actual_port = server.server_address[1]
    print(f"READY http://127.0.0.1:{actual_port}", flush=True)
    try:
        server.serve_forever()
    except KeyboardInterrupt:
        pass
    finally:
        server.server_close()


if __name__ == "__main__":
    main()
