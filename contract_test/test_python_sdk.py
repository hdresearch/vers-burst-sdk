#!/usr/bin/env python3
"""Contract test suite for the Python `vers-burst` SDK (and `vers_vmm` compat shim)."""
from __future__ import annotations

import os
import sys

BASE_URL = os.environ["MOCK_BURST_URL"]
API_KEY = "vsk_contract_test_key"


def main() -> None:
    # 1. Verify primary `vers_burst` package import
    from vers_burst import Burst, BurstError, VersShell, VersShellError

    assert BurstError is VersShellError

    # Verify env-var fallback in Burst()
    os.environ["VERS_BURST_URL"] = BASE_URL
    os.environ["VERS_API_KEY"] = API_KEY
    burst = Burst()
    assert burst.base_url == BASE_URL
    assert burst.api_key == API_KEY

    # 2. Healthz (router format normalized to ok=True)
    hz = burst.healthz()
    assert hz["ok"] is True, hz
    assert hz["status"] == "ok", hz
    assert hz["healthy_backends"] == 1

    # 3. Template lifecycle with async building -> ready polling
    tmpl = burst.ingest_template(
        "py312",
        "python:3.12-alpine",
        size_mib=512,
        wait=True,
        poll_interval=0.1,
        timeout=5.0,
    )
    assert tmpl["name"] == "py312"
    assert tmpl["status"] == "ready"
    names = [t["name"] for t in burst.list_templates()]
    assert "default" in names and "py312" in names
    assert burst.get_template("py312")["status"] == "ready"

    # 4. Session lifecycle + exec + stream + rpc + park + files + branches + services
    with burst.session(template="py312", env={"FOO": "bar"}, session_id="py-contract-1") as sh:
        assert sh.session_id == "py-contract-1"
        assert any(s["session_id"] == "py-contract-1" for s in burst.list_sessions())

        res = sh.exec("echo hi")
        assert res.ok and res.exit_code == 0
        assert "ran:echo hi|tmpl=py312|env=bar" in res.output

        # Streaming NDJSON
        stdout_chunks = []
        stderr_chunks = []
        sres = sh.exec_stream(
            "stream-cmd",
            on_stdout=stdout_chunks.append,
            on_stderr=stderr_chunks.append,
        )
        assert sres.ok and sres.exit_code == 0
        assert "".join(stdout_chunks) == "chunk1:stream-cmd\n"
        assert "".join(stderr_chunks) == "warn1\n"

        # Resident RPC + park
        rres = sh.rpc(code="1+1", hot_grace_ms=500)
        assert rres.ok and rres.output == "rpc:1+1"
        park_res = sh.park()
        assert park_res["parked"] is True

        # Binary file roundtrip + branch/checkout/undo
        binary_blob = bytes(range(256)) * 16
        wres = sh.write_file("bin/data.bin", binary_blob)
        assert wres["bytes"] == len(binary_blob)
        assert sh.read_file("bin/data.bin") == binary_blob

        sh.branch("snap1")
        sh.write_file("bin/data.bin", b"mutated")
        assert sh.read_file("bin/data.bin") == b"mutated"
        sh.checkout("snap1")
        assert sh.read_file("bin/data.bin") == binary_blob

        # Error normalization on 404 & 400
        try:
            sh.read_file("missing.txt")
            raise AssertionError("expected VersShellError on 404")
        except BurstError as exc:
            assert exc.status_code == 404, exc

        try:
            sh.write_file("../escape.txt", b"no")
            raise AssertionError("expected VersShellError on 400")
        except BurstError as exc:
            assert exc.status_code == 400, exc

        # Status, interrupt, services, stop_service, undo
        st = sh.status()
        assert st.session_id == "py-contract-1"
        assert "snap1" in st.branches
        assert sh.interrupt() is True
        svcs = sh.services()
        assert len(svcs) == 1 and svcs[0].port == 8080
        stopped = sh.stop_service(8080)
        assert stopped.stopped == 1
        undone = sh.undo()
        assert undone.reverted is True

        # OpenAI tool call helper (valid + invalid args)
        assert len(sh.openai_tools()) == 4
        tool_out = sh.handle_tool_call("shell_exec", {"command": "tool-test"})
        assert "ran:tool-test" in tool_out
        bad_json_out = sh.handle_tool_call("shell_exec", "{not-json")
        assert '"ok": false' in bad_json_out
        missing_arg_out = sh.handle_tool_call("shell_exec", {})
        assert '"ok": false' in missing_arg_out
        bad_timeout_out = sh.handle_tool_call(
            "shell_exec", {"command": "echo nope", "timeout_ms": "bad"}
        )
        assert '"ok": false' in bad_timeout_out

        # raise_for_error checks non-zero exit_code by default
        from vers_burst import ExecResult

        nonzero = ExecResult(ok=True, cwd="/work", exit_code=7, output="boom")
        assert nonzero.raise_for_error(check_exit_code=False) is nonzero
        try:
            nonzero.raise_for_error()
            raise AssertionError("expected VersShellError on non-zero exit_code")
        except BurstError as exc:
            assert "status 7" in str(exc), exc

    # Session closed on context exit
    assert not any(s["session_id"] == "py-contract-1" for s in burst.list_sessions())

    # Delete template
    del_res = burst.delete_template("py312")
    assert del_res["ok"] is True

    # 5. Unauthorized error returns status_code=401
    bad = Burst(api_key="wrong", base_url=BASE_URL)
    try:
        bad.list_sessions()
        raise AssertionError("expected 401")
    except BurstError as exc:
        assert exc.status_code == 401, exc

    assert VersShell is not None
    print("Python vers-burst contract tests: ALL PASSED")


if __name__ == "__main__":
    main()
