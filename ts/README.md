# vers-burst (TypeScript / JavaScript SDK)

Zero-dependency TypeScript / JavaScript SDK for [Vers Burst](https://burst.vers.sh) (`vers-vmm`) sub-millisecond KVM microVM sandboxes.

- **Zero runtime dependencies** — uses native `fetch` (works in Node 20+, Bun, Deno, Cloudflare Workers, Vercel Edge, and browsers; `node:net` is loaded lazily only if you use local Unix sockets).
- **Dual ESM + CommonJS** with full TypeScript declarations.
- **Custom OCI images** — ingest any public or private Docker/OCI image with `ingestTemplate()` (zero cluster restarts).
- **Files, streaming & time travel** — binary `readFile`/`writeFile`, live NDJSON `execStream`, O(1) CoW `branch`/`checkout`/`undo`, `interrupt`, `rpc`/`park`, and OpenAI function-calling helpers.

## Install

```bash
npm install vers-burst
```

## Quickstart

Export your API key from [burst.vers.sh/console](https://burst.vers.sh/console):

```bash
export VERS_API_KEY="vsk_..."
```

```ts
import { Burst } from "vers-burst";

const burst = new Burst(); // reads process.env.VERS_API_KEY, defaults to https://burst.vers.sh

const sh = await burst.session();
try {
  await sh.writeFile("hello.py", "print(6 * 7)\n");
  const res = await sh.exec("python3 hello.py");
  console.log(res.output);    // 42
  console.log(res.summon_us); // sub-millisecond microVM summon latency
} finally {
  await sh.close();
}
```

## Custom OCI Images

Pull any Linux `amd64` OCI image into your tenant template catalog and boot sessions from it:

```ts
import { Burst } from "vers-burst";

const burst = new Burst();

// Ingest once (polls until status === "ready" by default)
await burst.ingestTemplate({ name: "py312", image: "python:3.12-alpine" });

const sh = await burst.session({ template: "py312" });
try {
  console.log((await sh.exec("python3 --version")).output);
} finally {
  await sh.close();
}
```

For private registries, pass `auth: { username, password }`. To manage templates:

```ts
await burst.listTemplates();
await burst.getTemplate("py312");
await burst.deleteTemplate("py312");
```

## Streaming Output & Time Travel

```ts
const sh = await burst.session();
try {
  await sh.execStream("for i in 1 2 3; do echo tick $i; sleep 0.2; done", {
    onStdout: (chunk) => process.stdout.write(chunk),
  });

  await sh.writeFile("state.txt", "v1\n");
  await sh.branch("clean");

  await sh.writeFile("state.txt", "broken\n");
  await sh.checkout("clean");
  const bytes = await sh.readFile("state.txt");
  console.log(new TextDecoder().decode(bytes)); // v1
} finally {
  await sh.close();
}
```

> **Tips for agents & automation:**
> - `ExecResult.ok` indicates the VM ran the command; check `res.exit_code === 0` or wrap with `assertExecOk(res)` (which throws `BurstError` on non-zero exit codes).
> - Relative paths in `readFile()` / `writeFile()` are always rooted at `/work` (independent of `cd` inside shell commands).
> - Prefer `readFile()` (zero history checkpoints) or explicit `branch()`/`checkout()` for deterministic rollback; shell inspection commands like `exec("cat ...")` advance undo history.

## Self-Hosted `vers-vmm`

Point `Burst` at your own router or `vers-vmm shell --http` endpoint, or connect over a local Unix socket in Node:

```ts
import { Burst, VersShell } from "vers-burst";

const local = new Burst({ baseUrl: "http://127.0.0.1:8787" });

// Or local Unix socket (Node.js):
const sock = await VersShell.connectSocket("/tmp/vers-shell.sock");
```

## License

Apache-2.0
