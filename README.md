# Vers Burst SDKs

Official zero-dependency Python and TypeScript/JavaScript SDKs for [Vers Burst](https://burst.vers.sh) sub-millisecond KVM microVM sandboxes.

| Language | Package | Directory |
| --- | --- | --- |
| Python 3.9+ | `pip install vers-burst` | [`python/`](python/README.md) |
| TypeScript / JS | `npm install vers-burst` | [`ts/`](ts/README.md) |

## Features

- **Zero runtime dependencies** in both Python (`urllib` + `socket`) and TypeScript (native `fetch`, edge-runtime & browser safe).
- **Custom OCI images** — ingest any public or private Linux `amd64` Docker/OCI image via `ingest_template()` / `ingestTemplate()`.
- **Files, streaming & time travel** — binary `read_file`/`write_file`, live NDJSON `exec_stream`, O(1) CoW `branch`/`checkout`/`undo`, out-of-band `interrupt`, and OpenAI function-calling helpers.
- **Burst Cloud & self-hosted** — defaults to `https://burst.vers.sh` with `VERS_API_KEY`, or point `base_url` / `baseUrl` at any self-hosted `vers-vmm` instance.

## Quickstart

### Python

```python
from vers_burst import Burst

burst = Burst()  # reads VERS_API_KEY, defaults to https://burst.vers.sh
with burst.session() as sh:
    sh.write_file("hello.py", "print(6 * 7)\n")
    print(sh.exec("python3 hello.py").output)
```

### TypeScript / JavaScript

```ts
import { Burst } from "vers-burst";

const burst = new Burst(); // reads VERS_API_KEY, defaults to https://burst.vers.sh
const sh = await burst.session();
try {
  await sh.writeFile("hello.py", "print(6 * 7)\n");
  console.log((await sh.exec("python3 hello.py")).output);
} finally {
  await sh.close();
}
```

## Development & Contract Tests

Both SDKs are validated against a shared Burst HTTP contract test suite in [`contract_test/`](contract_test/):

```bash
cd ts && npm install && npm run build && cd ..
bash contract_test/run.sh
```

## Documentation

Full API reference and console: [burst.vers.sh/docs](https://burst.vers.sh/docs)

## License

[Apache-2.0](LICENSE)
