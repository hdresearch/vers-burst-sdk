import assert from "node:assert/strict";
import { createRequire } from "node:module";
import { Burst, BurstError, VersShell, VersShellError, assertExecOk } from "../ts/dist/esm/index.js";

const BASE_URL = process.env.MOCK_BURST_URL;
assert.ok(BASE_URL, "MOCK_BURST_URL must be set");
const API_KEY = "vsk_contract_test_key";

async function main() {
  assert.equal(BurstError, VersShellError);

  // Verify env-var fallback in new Burst()
  process.env.VERS_BURST_URL = BASE_URL;
  process.env.VERS_API_KEY = API_KEY;
  const burst = new Burst();
  assert.equal(burst.baseUrl, BASE_URL);
  assert.equal(burst.apiKey, API_KEY);

  // 1. Healthz (router format normalized to ok: true; active_sessions NOT fabricated as 0)
  const hz = await burst.healthz();
  assert.equal(hz.ok, true);
  assert.equal(hz.status, "ok");
  assert.equal(hz.healthy_backends, 1);
  assert.equal(hz.active_sessions, undefined);

  // 2. Template lifecycle with async building -> ready polling
  const tmpl = await burst.ingestTemplate({
    name: "node22",
    image: "node:22-alpine",
    sizeMib: 512,
    wait: true,
    pollIntervalMs: 100,
    timeoutMs: 5000,
  });
  assert.equal(tmpl.name, "node22");
  assert.equal(tmpl.status, "ready");
  const names = (await burst.listTemplates()).map((t) => t.name);
  assert.ok(names.includes("default") && names.includes("node22"));
  assert.equal((await burst.getTemplate("node22")).status, "ready");

  // 3. Session lifecycle + exec + stream + rpc + park + files + branches + services
  const sh = await burst.session({
    template: "node22",
    env: { FOO: "bar" },
    sessionId: "ts-contract-1",
  });
  try {
    assert.equal(sh.sessionId, "ts-contract-1");
    assert.ok((await burst.listSessions()).some((s) => s.session_id === "ts-contract-1"));

    const res = assertExecOk(await sh.exec("echo hi"));
    assert.equal(res.ok, true);
    assert.equal(res.exit_code, 0);
    assert.equal(typeof res.activation_epoch, "number");
    assert.equal(typeof res.wal_sync_us, "number");
    assert.ok(res.output.includes("ran:echo hi|tmpl=node22|env=bar"));

    assert.throws(
      () => assertExecOk({ ...res, exit_code: 7, output: "boom" }),
      (err) => err instanceof BurstError && err.message.includes("status 7")
    );
    assert.equal(
      assertExecOk({ ...res, exit_code: 7 }, { checkExitCode: false }).exit_code,
      7
    );

    // Streaming NDJSON
    const stdoutChunks = [];
    const stderrChunks = [];
    const sres = await sh.execStream("stream-cmd", {
      onStdout: (c) => stdoutChunks.push(c),
      onStderr: (c) => stderrChunks.push(c),
    });
    assert.equal(sres.ok, true);
    assert.equal(stdoutChunks.join(""), "chunk1:stream-cmd\n");
    assert.equal(stderrChunks.join(""), "warn1\n");

    // Resident RPC + park
    const rres = await sh.rpc({ code: "1+1", hotGraceMs: 500 });
    assert.equal(rres.ok, true);
    assert.equal(rres.output, "rpc:1+1");
    const parkRes = await sh.park();
    assert.equal(parkRes.parked, true);

    // Binary file roundtrip + branch/checkout/undo
    const binaryBlob = new Uint8Array(256 * 16);
    for (let i = 0; i < binaryBlob.length; i++) binaryBlob[i] = i & 0xff;
    const wres = await sh.writeFile("bin/data.bin", binaryBlob);
    assert.equal(wres.bytes, binaryBlob.length);
    const readBack = await sh.readFile("bin/data.bin");
    assert.deepEqual(readBack, binaryBlob);

    await sh.branch("snap1");
    await sh.writeFile("bin/data.bin", "mutated");
    assert.equal(new TextDecoder().decode(await sh.readFile("bin/data.bin")), "mutated");
    await sh.checkout("snap1");
    assert.deepEqual(await sh.readFile("bin/data.bin"), binaryBlob);

    // Error status codes on 404 & 400
    await assert.rejects(
      () => sh.readFile("missing.txt"),
      (err) => err instanceof BurstError && err.statusCode === 404
    );
    await assert.rejects(
      () => sh.writeFile("../escape.txt", "no"),
      (err) => err instanceof BurstError && err.statusCode === 400
    );

    // Status, interrupt, services, stopService, undo
    const st = await sh.status();
    assert.equal(st.session_id, "ts-contract-1");
    assert.ok(st.branches.includes("snap1"));
    assert.equal(await sh.interrupt(), true);
    const svcs = await sh.services();
    assert.equal(svcs.length, 1);
    assert.equal(svcs[0].port, 8080);
    const stopped = await sh.stopService(8080);
    assert.equal(stopped.stopped, 1);
    const undone = await sh.undo();
    assert.equal(undone.reverted, true);

    // OpenAI tool call helper (valid + invalid args)
    assert.equal(sh.openAITools().length, 4);
    const toolOut = await sh.handleToolCall("shell_exec", { command: "tool-test" });
    assert.ok(toolOut.includes("ran:tool-test"));
    const badJson = JSON.parse(await sh.handleToolCall("shell_exec", "{not-json"));
    assert.equal(badJson.ok, false);
    const missingArg = JSON.parse(await sh.handleToolCall("shell_exec", {}));
    assert.equal(missingArg.ok, false);
    const badTimeout = JSON.parse(
      await sh.handleToolCall("shell_exec", { command: "echo nope", timeout_ms: "bad" })
    );
    assert.equal(badTimeout.ok, false);
  } finally {
    await sh.close();
  }

  assert.ok(!(await burst.listSessions()).some((s) => s.session_id === "ts-contract-1"));

  const delRes = await burst.deleteTemplate("node22");
  assert.equal(delRes.ok, true);

  // 4. Unauthorized error returns statusCode=401
  const bad = new Burst({ apiKey: "wrong", baseUrl: BASE_URL });
  await assert.rejects(
    () => bad.listSessions(),
    (err) => err instanceof BurstError && err.statusCode === 401
  );

  // 5. Verify CommonJS bundle loads and exports Burst & VersShell cleanly
  const require = createRequire(import.meta.url);
  const cjs = require("../ts/dist/cjs/index.js");
  assert.equal(typeof cjs.Burst, "function");
  assert.equal(typeof cjs.VersShell, "function");
  assert.equal(cjs.BurstError, cjs.VersShellError);
  assert.equal(typeof VersShell, "function");

  console.log("TypeScript vers-burst contract tests (ESM + CJS): ALL PASSED");
}

main().catch((err) => {
  console.error(err);
  process.exit(1);
});
