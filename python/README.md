# vers-burst (Python SDK)

Zero-dependency Python 3.9+ SDK for [Vers Burst](https://burst.vers.sh) (`vers-vmm`) sub-millisecond KVM microVM sandboxes.

- **Zero runtime dependencies** — pure Python standard library (`urllib`, `socket`, `json`).
- **Custom OCI images** — ingest any public or private Docker/OCI image with `ingest_template()` (zero cluster restarts).
- **Files, streaming & time travel** — binary `read_file`/`write_file`, live NDJSON `exec_stream`, O(1) CoW `branch`/`checkout`/`undo`, out-of-band `interrupt`, and OpenAI function-calling helpers.
- **Works with Burst Cloud and self-hosted `vers-vmm`** — supports HTTP (`https://burst.vers.sh` or local `--http`) and local Unix sockets (`--socket`).

## Install

```bash
pip install vers-burst
```

## Quickstart

Export your API key from [burst.vers.sh/console](https://burst.vers.sh/console):

```bash
export VERS_API_KEY="vsk_..."
```

```python
from vers_burst import Burst

burst = Burst()  # reads VERS_API_KEY and defaults to https://burst.vers.sh

with burst.session() as sh:
    sh.write_file("hello.py", "print(6 * 7)\n")
    res = sh.exec("python3 hello.py")
    print(res.output)        # 42
    print(res.summon_us)     # sub-millisecond microVM summon latency
```

## Custom OCI Images

Pull any Linux `amd64` OCI image (Docker Hub, GHCR, ECR, etc.) into your tenant template catalog and boot sessions from it:

```python
from vers_burst import Burst

burst = Burst()

# Ingest once (blocks until ready by default)
burst.ingest_template("py312", "python:3.12-alpine")

with burst.session(template="py312") as sh:
    print(sh.exec("python3 --version").output)
```

For private registries, pass `username=` and `password=`. To manage templates:

```python
burst.list_templates()
burst.get_template("py312")
burst.delete_template("py312")
```

## Streaming Output & Time Travel

```python
with burst.session() as sh:
    # Live stdout / stderr streaming
    sh.exec_stream(
        "for i in 1 2 3; do echo tick $i; sleep 0.2; done",
        on_stdout=lambda chunk: print(chunk, end="", flush=True),
    )

    # O(1) Copy-on-Write branching & rollback
    sh.write_file("state.txt", "v1\n")
    sh.branch("clean")

    sh.write_file("state.txt", "broken\n")
    sh.checkout("clean")
    assert sh.read_file("state.txt") == b"v1\n"
```

> **Tips for agents & automation:**
> - `ExecResult.ok` indicates the VM ran the command; check `res.exit_code == 0` or call `res.raise_for_error()` (which raises `BurstError` on non-zero exit codes).
> - Relative paths in `read_file()` / `write_file()` are always rooted at `/work` (independent of `cd` inside shell commands).
> - Prefer `read_file()` (zero history checkpoints) or explicit `branch()`/`checkout()` for deterministic rollback; shell inspection commands like `exec("cat ...")` advance undo history.

## Self-Hosted `vers-vmm`

Point `Burst` at your own router or `vers-vmm shell --http` endpoint, or connect directly over a Unix domain socket:

```python
from vers_burst import Burst, VersShell

local = Burst(base_url="http://127.0.0.1:8787", api_key=None)

# Or local Unix socket:
with VersShell.connect_socket("/tmp/vers-shell.sock") as sh:
    print(sh.exec("uname -a").output)
```

## License

Apache-2.0
