/**
 * Zero-dependency Node 20+ / TypeScript Agent SDK for vers-vmm Disaggregated Computer sessions.
 *
 * Supports both HTTP/1.1 JSON (`vers-vmm shell --http 127.0.0.1:8787`) via global `fetch`
 * and Unix-domain sockets (`vers-vmm shell --socket PATH`) via `node:net`, with concurrent
 * per-session execution, out-of-band interrupt, O(1) branching/checkout, Wake-on-TCP
 * service inspection, and OpenAI function-calling tool helpers.
 */

import type * as Net from "node:net";

export const DEFAULT_BASE_URL = "https://burst.vers.sh";

function readEnv(name: string): string | undefined {
  const g = globalThis as { process?: { env?: Record<string, string | undefined> } };
  return g.process?.env?.[name];
}

export class VersShellError extends Error {
  public readonly statusCode?: number;

  constructor(message: string, statusCode?: number) {
    super(message);
    this.name = "VersShellError";
    this.statusCode = statusCode;
  }
}

export { VersShellError as BurstError };

export interface ExecResult {
  ok: boolean;
  cwd: string;
  exit_code: number;
  output: string;
  error: string | null;
  summon_us: number;
  exec_us: number;
  vanish_us: number;
  wal_sync_us: number;
  activation_epoch: number;
  disk_delta_kib: number;
  ram_delta_kib: number;
  transition: string | null;
  mode_label: string;
  llm_suspend_count: number;
  llm_suspended_us: number;
}

export interface AssertExecOkOptions {
  /** Also throw when `exit_code !== 0` (default: `true`). */
  checkExitCode?: boolean;
}

/**
 * Assert that an `ExecResult` succeeded (and, by default, exited with code 0),
 * throwing `VersShellError` otherwise.
 */
export function assertExecOk(res: ExecResult, options?: AssertExecOkOptions): ExecResult {
  if (!res.ok) {
    throw new VersShellError(res.error ?? "command execution failed");
  }
  const checkExit = options?.checkExitCode ?? true;
  if (checkExit && res.exit_code !== 0) {
    const snippet = res.output.trim();
    const detail = snippet ? `: ${snippet.slice(0, 200)}` : "";
    throw new VersShellError(`command exited with status ${res.exit_code}${detail}`);
  }
  return res;
}

export interface WriteFileResult {
  ok: boolean;
  path: string;
  bytes: number;
  vms_summoned?: number;
}

export interface ParkResult {
  ok: boolean;
  parked: boolean;
  elapsed_us: number;
  vms_alive: number;
}

export interface SessionSummary {
  session_id: string;
  template?: string;
  cwd?: string;
  mode?: string;
  owner?: string;
  [key: string]: unknown;
}

export interface DeleteSessionResult {
  ok: boolean;
  deleted?: string;
}

export interface ConnectHttpOptions {
  apiKey?: string;
  template?: string;
  env?: Record<string, string>;
  sessionId?: string;
}

export interface BurstOptions {
  apiKey?: string;
  baseUrl?: string;
}

export interface SessionOptions {
  template?: string;
  env?: Record<string, string>;
  sessionId?: string;
}

export interface RpcOptions {
  code?: string;
  payload?: string;
  timeoutMs?: number;
  env?: Record<string, string>;
  hotGraceMs?: number;
}

export interface ExecStreamOptions {
  timeoutMs?: number;
  onStdout?: (chunk: string) => void;
  onStderr?: (chunk: string) => void;
  env?: Record<string, string>;
}

export interface ServiceSummary {
  port: number;
  tap_port: number;
  bind_addr: string;
  label: string;
  ram_kib: number;
  disk_kib: number;
  wake_count: number;
  last_wake_us: number;
  last_sleep_us: number;
}

export interface SessionStatus {
  session_id: string;
  mode: string;
  cwd: string;
  env_vars: number;
  checkpoints: number;
  branches: string[];
  disk_delta_kib: number;
  ram_delta_kib: number;
  fs_disk: string | null;
  services_count: number;
  vms_alive: number;
}

export interface BranchResult {
  name: string;
  durable_fs: boolean;
  elapsed_us: number;
  cwd: string;
  mode: string;
  fs_disk: string | null;
}

export interface UndoResult {
  reverted: boolean;
  elapsed_us: number;
  cwd: string;
  mode: string;
  checkpoints_remaining: number;
}

export interface StopServiceResult {
  stopped: number;
  target: string;
  cwd: string;
}

export interface HealthzStatus {
  ok: boolean;
  active_sessions?: number;
  status?: string;
  healthy_backends?: number;
  total_backends?: number;
}

export interface TemplateRecord {
  name: string;
  image?: string;
  size_mib?: number;
  status?: "building" | "ready" | "failed";
  manifest_digest?: string | null;
  blob_sha256?: string | null;
  compressed_bytes?: number | null;
  working_dir?: string | null;
  env_count?: number;
  error?: string | null;
  sealed?: boolean;
  cached_on_backends?: string[];
  created_at_epoch?: number;
  updated_at_epoch?: number;
}

export interface IngestTemplateOptions {
  name: string;
  image: string;
  apiKey?: string;
  sizeMib?: number;
  auth?: { username: string; password: string };
  forceRebuild?: boolean;
  /** Poll until `status === "ready"` (default: `true`). */
  wait?: boolean;
  pollIntervalMs?: number;
  timeoutMs?: number;
}

export interface OpenAIToolDefinition {
  type: "function";
  function: {
    name: string;
    description: string;
    parameters: Record<string, unknown>;
  };
}

interface Transport {
  readonly sessionId: string;
  readonly initialCwd: string;
  readonly initialFsDisk: string | null;
  exec(command: string, timeoutMs: number, env?: Record<string, string>): Promise<Record<string, unknown>>;
  interrupt(): Promise<Record<string, unknown>>;
  branch(name: string): Promise<Record<string, unknown>>;
  checkout(name: string): Promise<Record<string, unknown>>;
  undo(): Promise<Record<string, unknown>>;
  services(): Promise<Record<string, unknown>>;
  stopService(port: number | "all"): Promise<Record<string, unknown>>;
  status(): Promise<Record<string, unknown>>;
  close(): Promise<void>;
}

interface PendingRequest {
  resolve: (value: Record<string, unknown>) => void;
  reject: (reason: Error) => void;
  timer?: ReturnType<typeof setTimeout>;
}

class SocketTransport implements Transport {
  public readonly sessionId: string;
  public readonly initialCwd: string = "/work";
  public readonly initialFsDisk: string | null;

  private readonly socket: Net.Socket;
  private readonly pending = new Map<number, PendingRequest>();
  private nextId = 1;
  private buffer = "";
  private closed = false;

  private constructor(
    socket: Net.Socket,
    sessionId: string,
    fsDisk: string | null,
    initialRemainder: string
  ) {
    this.socket = socket;
    this.sessionId = sessionId;
    this.initialFsDisk = fsDisk;
    this.buffer = initialRemainder;

    this.socket.on("data", (chunk: Uint8Array | string) => {
      this.buffer += typeof chunk === "string" ? chunk : new TextDecoder().decode(chunk);
      this.drainLines();
    });
    this.socket.on("error", (err: Error) => {
      this.failAll(new VersShellError(`Unix socket error: ${err.message}`));
    });
    this.socket.on("close", () => {
      this.closed = true;
      this.failAll(new VersShellError("vers-vmm Unix socket closed"));
    });
  }

  static async connect(socketPath: string): Promise<SocketTransport> {
    const net = await import("node:net");
    return new Promise((resolve, reject) => {
      const sock = net.createConnection({ path: socketPath });
      let acc = "";

      const onError = (err: Error) => {
        cleanup();
        reject(new VersShellError(`failed to connect to ${socketPath}: ${err.message}`));
      };
      const onClose = () => {
        cleanup();
        reject(new VersShellError("Unix socket closed before greeting"));
      };
      const onData = (chunk: Uint8Array | string) => {
        acc += typeof chunk === "string" ? chunk : new TextDecoder().decode(chunk);
        const nl = acc.indexOf("\n");
        if (nl === -1) return;
        const greetingLine = acc.slice(0, nl);
        const remainder = acc.slice(nl + 1);
        cleanup();
        try {
          const greeting = JSON.parse(greetingLine) as Record<string, unknown>;
          if (!greeting.ready) {
            sock.destroy();
            reject(new VersShellError(`unexpected greeting: ${greetingLine}`));
            return;
          }
          const sessionId = typeof greeting.session_id === "string" ? greeting.session_id : "";
          const fsDisk = typeof greeting.fs_disk === "string" ? greeting.fs_disk : null;
          resolve(new SocketTransport(sock, sessionId, fsDisk, remainder));
        } catch (e) {
          sock.destroy();
          reject(new VersShellError(`invalid greeting JSON: ${String(e)}`));
        }
      };

      const cleanup = () => {
        sock.off("error", onError);
        sock.off("close", onClose);
        sock.off("data", onData);
      };

      sock.on("error", onError);
      sock.on("close", onClose);
      sock.on("data", onData);
    });
  }

  private drainLines(): void {
    while (true) {
      const nl = this.buffer.indexOf("\n");
      if (nl === -1) break;
      const line = this.buffer.slice(0, nl);
      this.buffer = this.buffer.slice(nl + 1);
      if (!line.trim()) continue;
      let msg: Record<string, unknown>;
      try {
        msg = JSON.parse(line) as Record<string, unknown>;
      } catch (e) {
        this.failAll(new VersShellError(`invalid JSON from server: ${String(e)}`));
        return;
      }
      const id = msg.id;
      let entry: PendingRequest | undefined;
      if (typeof id === "number" && this.pending.has(id)) {
        entry = this.pending.get(id);
        this.pending.delete(id);
      } else {
        const firstKey = this.pending.keys().next().value;
        if (firstKey !== undefined) {
          entry = this.pending.get(firstKey);
          this.pending.delete(firstKey);
        }
      }
      if (entry) {
        if (entry.timer) clearTimeout(entry.timer);
        entry.resolve(msg);
      }
    }
  }

  private failAll(err: Error): void {
    for (const entry of this.pending.values()) {
      if (entry.timer) clearTimeout(entry.timer);
      entry.reject(err);
    }
    this.pending.clear();
  }

  private send(
    payload: Record<string, unknown>,
    waitTimeoutMs = 60_000
  ): Promise<Record<string, unknown>> {
    if (this.closed) {
      return Promise.reject(new VersShellError("session is closed"));
    }
    const id = this.nextId++;
    const wire = JSON.stringify({ ...payload, id }) + "\n";
    return new Promise((resolve, reject) => {
      const timer = setTimeout(() => {
        this.pending.delete(id);
        reject(new VersShellError(`request timed out after ${waitTimeoutMs}ms`));
      }, waitTimeoutMs);
      this.pending.set(id, { resolve, reject, timer });
      this.socket.write(wire, (err) => {
        if (err) {
          const entry = this.pending.get(id);
          if (entry) {
            if (entry.timer) clearTimeout(entry.timer);
            this.pending.delete(id);
            reject(new VersShellError(`socket write failed: ${err.message}`));
          }
        }
      });
    });
  }

  exec(command: string, timeoutMs: number): Promise<Record<string, unknown>> {
    return this.send(
      { op: "exec", command, timeout_ms: timeoutMs },
      Math.max(60_000, timeoutMs + 10_000)
    );
  }

  interrupt(): Promise<Record<string, unknown>> {
    return this.send({ op: "interrupt" }, 10_000);
  }

  branch(name: string): Promise<Record<string, unknown>> {
    return this.send({ op: "branch", name });
  }

  checkout(name: string): Promise<Record<string, unknown>> {
    return this.send({ op: "checkout", name });
  }

  undo(): Promise<Record<string, unknown>> {
    return this.send({ op: "undo" });
  }

  services(): Promise<Record<string, unknown>> {
    return this.send({ op: "services" });
  }

  stopService(port: number | "all"): Promise<Record<string, unknown>> {
    return this.send({ op: "stop_service", port });
  }

  status(): Promise<Record<string, unknown>> {
    return this.send({ op: "status" });
  }

  async close(): Promise<void> {
    if (this.closed) return;
    this.closed = true;
    this.socket.end();
    this.socket.destroy();
  }
}

class HttpTransport implements Transport {
  public readonly sessionId: string;
  public readonly initialCwd: string;
  public readonly initialFsDisk: string | null;

  public readonly baseUrl: string;
  public readonly apiKey?: string;
  private closed = false;

  private constructor(
    baseUrl: string,
    sessionId: string,
    cwd: string,
    fsDisk: string | null,
    apiKey?: string
  ) {
    this.baseUrl = baseUrl;
    this.sessionId = sessionId;
    this.initialCwd = cwd;
    this.initialFsDisk = fsDisk;
    this.apiKey = apiKey;
  }

  static normalizeBaseUrl(raw: string): string {
    const trimmed = raw.trim().replace(/\/+$/, "");
    return trimmed.includes("://") ? trimmed : `http://${trimmed}`;
  }

  static async connect(rawBaseUrl: string, options?: ConnectHttpOptions): Promise<HttpTransport> {
    const baseUrl = HttpTransport.normalizeBaseUrl(rawBaseUrl);
    const payload: Record<string, unknown> = {};
    if (options?.sessionId) payload.session_id = options.sessionId;
    if (options?.template) payload.template = options.template;
    if (options?.env) payload.env = options.env;
    const created = await HttpTransport.fetchJson(baseUrl, "POST", "/v1/sessions", payload, options?.apiKey);
    const sessionId = typeof created.session_id === "string" ? created.session_id : "";
    if (!sessionId) {
      throw new VersShellError(`failed to create HTTP session: ${JSON.stringify(created)}`);
    }
    const cwd = typeof created.cwd === "string" ? created.cwd : "/work";
    const fsDisk = typeof created.fs_disk === "string" ? created.fs_disk : null;
    return new HttpTransport(baseUrl, sessionId, cwd, fsDisk, options?.apiKey);
  }

  static async fetchJson(
    baseUrl: string,
    method: string,
    path: string,
    body?: Record<string, unknown>,
    apiKey?: string
  ): Promise<Record<string, unknown>> {
    const headers: Record<string, string> = { Accept: "application/json" };
    if (apiKey) headers["Authorization"] = `Bearer ${apiKey}`;
    let serialized: string | undefined;
    if (body !== undefined) {
      headers["Content-Type"] = "application/json";
      serialized = JSON.stringify(body);
    }
    const resp = await fetch(`${baseUrl}${path}`, {
      method,
      headers,
      body: serialized,
    });
    const text = await resp.text();
    let parsed: Record<string, unknown> = {};
    if (text) {
      try {
        parsed = JSON.parse(text) as Record<string, unknown>;
      } catch {
        parsed = { ok: false, error: text };
      }
    }
    if (!resp.ok) {
      const msg = typeof parsed.error === "string" ? parsed.error : `HTTP ${resp.status}`;
      throw new VersShellError(`HTTP ${resp.status} ${method} ${path}: ${msg}`, resp.status);
    }
    return parsed;
  }

  private sessionPath(suffix = ""): string {
    return `/v1/sessions/${encodeURIComponent(this.sessionId)}${suffix}`;
  }

  exec(command: string, timeoutMs: number, env?: Record<string, string>): Promise<Record<string, unknown>> {
    const body: Record<string, unknown> = { command, timeout_ms: timeoutMs };
    if (env) body.env = env;
    return HttpTransport.fetchJson(this.baseUrl, "POST", this.sessionPath("/exec"), body, this.apiKey);
  }

  interrupt(): Promise<Record<string, unknown>> {
    return HttpTransport.fetchJson(this.baseUrl, "POST", this.sessionPath("/interrupt"), {}, this.apiKey);
  }

  branch(name: string): Promise<Record<string, unknown>> {
    return HttpTransport.fetchJson(this.baseUrl, "POST", this.sessionPath("/branch"), { name }, this.apiKey);
  }

  checkout(name: string): Promise<Record<string, unknown>> {
    return HttpTransport.fetchJson(this.baseUrl, "POST", this.sessionPath("/checkout"), { name }, this.apiKey);
  }

  undo(): Promise<Record<string, unknown>> {
    return HttpTransport.fetchJson(this.baseUrl, "POST", this.sessionPath("/undo"), {}, this.apiKey);
  }

  services(): Promise<Record<string, unknown>> {
    return HttpTransport.fetchJson(this.baseUrl, "GET", this.sessionPath("/services"), undefined, this.apiKey);
  }

  stopService(port: number | "all"): Promise<Record<string, unknown>> {
    return HttpTransport.fetchJson(
      this.baseUrl,
      "DELETE",
      this.sessionPath(`/services/${encodeURIComponent(String(port))}`),
      undefined,
      this.apiKey
    );
  }

  status(): Promise<Record<string, unknown>> {
    return HttpTransport.fetchJson(this.baseUrl, "GET", this.sessionPath("/status"), undefined, this.apiKey);
  }

  async close(): Promise<void> {
    if (this.closed) return;
    this.closed = true;
    try {
      await HttpTransport.fetchJson(this.baseUrl, "DELETE", this.sessionPath(), undefined, this.apiKey);
    } catch {
      // Ignore cleanup errors on already-closed sessions.
    }
  }
}

export class VersShell {
  public readonly sessionId: string;
  public cwd: string;
  public fsDisk: string | null;

  private readonly transport: Transport;

  private constructor(transport: Transport) {
    this.transport = transport;
    this.sessionId = transport.sessionId;
    this.cwd = transport.initialCwd;
    this.fsDisk = transport.initialFsDisk;
  }

  static async connectHttp(baseUrl: string, options?: ConnectHttpOptions): Promise<VersShell> {
    const transport = await HttpTransport.connect(baseUrl, options);
    return new VersShell(transport);
  }

  static async connectSocket(socketPath: string): Promise<VersShell> {
    const transport = await SocketTransport.connect(socketPath);
    return new VersShell(transport);
  }

  static async httpHealthz(baseUrl: string): Promise<HealthzStatus> {
    const url = HttpTransport.normalizeBaseUrl(baseUrl);
    const data = await HttpTransport.fetchJson(url, "GET", "/healthz");
    const status = typeof data.status === "string" ? data.status : undefined;
    return {
      ok: typeof data.ok === "boolean" ? data.ok : status === "ok",
      ...(typeof data.active_sessions === "number"
        ? { active_sessions: data.active_sessions }
        : {}),
      ...(status !== undefined ? { status } : {}),
      ...(typeof data.healthy_backends === "number"
        ? { healthy_backends: data.healthy_backends }
        : {}),
      ...(typeof data.total_backends === "number" ? { total_backends: data.total_backends } : {}),
    };
  }

  static async listTemplates(baseUrl: string, apiKey?: string): Promise<TemplateRecord[]> {
    const url = HttpTransport.normalizeBaseUrl(baseUrl);
    const data = await HttpTransport.fetchJson(url, "GET", "/v1/templates", undefined, apiKey);
    return Array.isArray(data.templates) ? (data.templates as TemplateRecord[]) : [];
  }

  static async getTemplate(baseUrl: string, name: string, apiKey?: string): Promise<TemplateRecord> {
    const url = HttpTransport.normalizeBaseUrl(baseUrl);
    const data = await HttpTransport.fetchJson(
      url,
      "GET",
      `/v1/templates/${encodeURIComponent(name)}`,
      undefined,
      apiKey
    );
    return (data.template ?? data) as TemplateRecord;
  }

  static async ingestTemplate(
    baseUrl: string,
    options: IngestTemplateOptions
  ): Promise<TemplateRecord> {
    const url = HttpTransport.normalizeBaseUrl(baseUrl);
    const body: Record<string, unknown> = {
      name: options.name,
      image: options.image,
    };
    if (options.sizeMib !== undefined) body.size_mib = options.sizeMib;
    if (options.auth) body.auth = options.auth;
    if (options.forceRebuild) body.force_rebuild = true;

    const data = await HttpTransport.fetchJson(url, "POST", "/v1/templates", body, options.apiKey);
    let tmpl = (data.template ?? data) as TemplateRecord;
    const wait = options.wait ?? true;
    if (!wait || tmpl.status === "ready") {
      return tmpl;
    }

    const pollMs = Math.max(100, options.pollIntervalMs ?? 500);
    const deadline = Date.now() + (options.timeoutMs ?? 300_000);
    while (Date.now() < deadline) {
      await new Promise((r) => setTimeout(r, pollMs));
      tmpl = await VersShell.getTemplate(baseUrl, options.name, options.apiKey);
      if (tmpl.status === "ready") return tmpl;
      if (tmpl.status === "failed") {
        throw new VersShellError(
          `template '${options.name}' build failed: ${tmpl.error ?? "unknown error"}`
        );
      }
    }
    throw new VersShellError(`timed out waiting for template '${options.name}' to become ready`);
  }

  static async deleteTemplate(
    baseUrl: string,
    name: string,
    apiKey?: string
  ): Promise<{ ok: boolean; deleted: string }> {
    const url = HttpTransport.normalizeBaseUrl(baseUrl);
    const data = await HttpTransport.fetchJson(
      url,
      "DELETE",
      `/v1/templates/${encodeURIComponent(name)}`,
      undefined,
      apiKey
    );
    return {
      ok: Boolean(data.ok),
      deleted: String(data.deleted ?? name),
    };
  }

  static async listSessions(baseUrl: string, apiKey?: string): Promise<SessionSummary[]> {
    const url = HttpTransport.normalizeBaseUrl(baseUrl);
    const data = await HttpTransport.fetchJson(url, "GET", "/v1/sessions", undefined, apiKey);
    return Array.isArray(data.sessions) ? (data.sessions as SessionSummary[]) : [];
  }

  async close(): Promise<void> {
    await this.transport.close();
  }

  async exec(command: string, timeoutMs = 30_000, env?: Record<string, string>): Promise<ExecResult> {
    const reply = await this.transport.exec(command, timeoutMs, env);
    const ok = Boolean(reply.ok);
    const cwd = typeof reply.cwd === "string" ? reply.cwd : this.cwd;
    this.cwd = cwd;
    if (!ok) {
      return {
        ok: false,
        cwd,
        exit_code: -1,
        output: "",
        error: typeof reply.error === "string" ? reply.error : "unknown error",
        summon_us: 0,
        exec_us: 0,
        vanish_us: 0,
        wal_sync_us: 0,
        activation_epoch: 0,
        disk_delta_kib: 0,
        ram_delta_kib: 0,
        transition: null,
        mode_label: "",
        llm_suspend_count: 0,
        llm_suspended_us: 0,
      };
    }
    const res = (reply.result ?? {}) as Record<string, unknown>;
    return {
      ok: true,
      cwd,
      exit_code: Number(res.exit_code ?? 0),
      output: String(res.output ?? ""),
      error: null,
      summon_us: Number(res.summon_us ?? 0),
      exec_us: Number(res.exec_us ?? 0),
      vanish_us: Number(res.vanish_us ?? 0),
      wal_sync_us: Number(res.wal_sync_us ?? 0),
      activation_epoch: Number(res.activation_epoch ?? 0),
      disk_delta_kib: Number(res.disk_delta_kib ?? 0),
      ram_delta_kib: Number(res.ram_delta_kib ?? 0),
      transition: typeof res.transition === "string" ? res.transition : null,
      mode_label: String(res.mode_label ?? ""),
      llm_suspend_count: Number(res.llm_suspend_count ?? 0),
      llm_suspended_us: Number(res.llm_suspended_us ?? 0),
    };
  }

  async execStream(command: string, options?: ExecStreamOptions): Promise<ExecResult> {
    const timeoutMs = options?.timeoutMs ?? 30_000;
    if (!(this.transport instanceof HttpTransport)) {
      const res = await this.exec(command, timeoutMs);
      if (options?.onStdout && res.output) options.onStdout(res.output);
      return res;
    }
    const headers: Record<string, string> = {
      Accept: "application/x-ndjson",
      "Content-Type": "application/json",
    };
    if (this.transport.apiKey) headers["Authorization"] = `Bearer ${this.transport.apiKey}`;
    const resp = await fetch(
      `${this.transport.baseUrl}/v1/sessions/${encodeURIComponent(this.sessionId)}/exec/stream`,
      {
        method: "POST",
        headers,
        body: JSON.stringify(options?.env ? { command, timeout_ms: timeoutMs, env: options.env } : { command, timeout_ms: timeoutMs }),
      }
    );
    if (!resp.ok || !resp.body) {
      throw new VersShellError(`HTTP ${resp.status} streaming exec failed`, resp.status);
    }
    const reader = resp.body.getReader();
    const decoder = new TextDecoder();
    let buf = "";
    let finalReply: Record<string, unknown> = { ok: false, error: "stream ended without exit" };
    for (;;) {
      const { value, done } = await reader.read();
      if (done) break;
      buf += decoder.decode(value, { stream: true });
      let nl: number;
      while ((nl = buf.indexOf("\n")) >= 0) {
        const line = buf.slice(0, nl).trim();
        buf = buf.slice(nl + 1);
        if (!line) continue;
        const ev = JSON.parse(line) as Record<string, unknown>;
        if (ev.type === "stdout" && options?.onStdout) options.onStdout(String(ev.data ?? ""));
        else if (ev.type === "stderr" && options?.onStderr) options.onStderr(String(ev.data ?? ""));
        else if (ev.type === "exit") finalReply = ev;
      }
    }
    const res = (finalReply.result ?? {}) as Record<string, unknown>;
    const cwd = typeof finalReply.cwd === "string" ? finalReply.cwd : this.cwd;
    this.cwd = cwd;
    return {
      ok: Boolean(finalReply.ok),
      cwd,
      exit_code: Number(res.exit_code ?? (finalReply.ok ? 0 : -1)),
      output: String(res.output ?? ""),
      error: typeof finalReply.error === "string" ? finalReply.error : null,
      summon_us: Number(res.summon_us ?? 0),
      exec_us: Number(res.exec_us ?? 0),
      vanish_us: Number(res.vanish_us ?? 0),
      wal_sync_us: Number(res.wal_sync_us ?? 0),
      activation_epoch: Number(res.activation_epoch ?? 0),
      disk_delta_kib: Number(res.disk_delta_kib ?? 0),
      ram_delta_kib: Number(res.ram_delta_kib ?? 0),
      transition: typeof res.transition === "string" ? res.transition : null,
      mode_label: String(res.mode_label ?? ""),
      llm_suspend_count: Number(res.llm_suspend_count ?? 0),
      llm_suspended_us: Number(res.llm_suspended_us ?? 0),
    };
  }

  async rpc(options: RpcOptions): Promise<ExecResult> {
    if (!(this.transport instanceof HttpTransport)) {
      throw new VersShellError("resident /rpc is only supported over HTTP transport");
    }
    const body: Record<string, unknown> = {
      timeout_ms: options.timeoutMs ?? 30_000,
    };
    if (options.payload !== undefined) {
      body.payload = options.payload;
    } else if (options.code !== undefined) {
      body.code = options.code;
    } else {
      throw new VersShellError("rpc() requires either code or payload");
    }
    if (options.env) body.env = options.env;
    if (options.hotGraceMs !== undefined) body.hot_grace_ms = options.hotGraceMs;
    const reply = await HttpTransport.fetchJson(
      this.transport.baseUrl,
      "POST",
      `/v1/sessions/${encodeURIComponent(this.sessionId)}/rpc`,
      body,
      this.transport.apiKey
    );
    const ok = Boolean(reply.ok);
    const cwd = typeof reply.cwd === "string" ? reply.cwd : this.cwd;
    this.cwd = cwd;
    if (!ok) {
      return {
        ok: false,
        cwd,
        exit_code: -1,
        output: "",
        error: typeof reply.error === "string" ? reply.error : "unknown error",
        summon_us: 0,
        exec_us: 0,
        vanish_us: 0,
        wal_sync_us: 0,
        activation_epoch: 0,
        disk_delta_kib: 0,
        ram_delta_kib: 0,
        transition: null,
        mode_label: "",
        llm_suspend_count: 0,
        llm_suspended_us: 0,
      };
    }
    const res = (reply.result ?? {}) as Record<string, unknown>;
    return {
      ok: true,
      cwd,
      exit_code: Number(res.exit_code ?? 0),
      output: String(res.output ?? ""),
      error: null,
      summon_us: Number(res.summon_us ?? 0),
      exec_us: Number(res.exec_us ?? 0),
      vanish_us: Number(res.vanish_us ?? 0),
      wal_sync_us: Number(res.wal_sync_us ?? 0),
      activation_epoch: Number(res.activation_epoch ?? 0),
      disk_delta_kib: Number(res.disk_delta_kib ?? 0),
      ram_delta_kib: Number(res.ram_delta_kib ?? 0),
      transition: typeof res.transition === "string" ? res.transition : null,
      mode_label: String(res.mode_label ?? ""),
      llm_suspend_count: Number(res.llm_suspend_count ?? 0),
      llm_suspended_us: Number(res.llm_suspended_us ?? 0),
    };
  }

  async park(): Promise<ParkResult> {
    if (!(this.transport instanceof HttpTransport)) {
      throw new VersShellError("park() is only supported over HTTP transport");
    }
    const data = await HttpTransport.fetchJson(
      this.transport.baseUrl,
      "POST",
      `/v1/sessions/${encodeURIComponent(this.sessionId)}/park`,
      {},
      this.transport.apiKey
    );
    return {
      ok: Boolean(data.ok),
      parked: Boolean(data.parked),
      elapsed_us: Number(data.elapsed_us ?? 0),
      vms_alive: Number(data.vms_alive ?? 0),
    };
  }

  async writeFile(path: string, data: string | Uint8Array): Promise<WriteFileResult> {
    if (!(this.transport instanceof HttpTransport)) {
      throw new VersShellError("writeFile requires HTTP transport");
    }
    const headers: Record<string, string> = { "Content-Type": "application/octet-stream" };
    if (this.transport.apiKey) headers["Authorization"] = `Bearer ${this.transport.apiKey}`;
    const body =
      typeof data === "string" ? data : new Uint8Array(data.buffer, data.byteOffset, data.byteLength).slice();
    const resp = await fetch(
      `${this.transport.baseUrl}/v1/sessions/${encodeURIComponent(this.sessionId)}/files?path=${encodeURIComponent(path)}`,
      { method: "PUT", headers, body }
    );
    const text = await resp.text();
    let parsed: Record<string, unknown> = {};
    if (text) {
      try {
        parsed = JSON.parse(text) as Record<string, unknown>;
      } catch {
        parsed = { ok: false, error: text };
      }
    }
    if (!resp.ok) {
      const msg = typeof parsed.error === "string" ? parsed.error : `HTTP ${resp.status}`;
      throw new VersShellError(`HTTP ${resp.status} writeFile failed: ${msg}`, resp.status);
    }
    return {
      ok: Boolean(parsed.ok ?? true),
      path: String(parsed.path ?? path),
      bytes: Number(parsed.bytes ?? (typeof data === "string" ? new TextEncoder().encode(data).length : data.byteLength)),
      ...(typeof parsed.vms_summoned === "number" ? { vms_summoned: parsed.vms_summoned } : {}),
    };
  }

  async readFile(path: string): Promise<Uint8Array> {
    if (!(this.transport instanceof HttpTransport)) {
      throw new VersShellError("readFile requires HTTP transport");
    }
    const headers: Record<string, string> = {};
    if (this.transport.apiKey) headers["Authorization"] = `Bearer ${this.transport.apiKey}`;
    const resp = await fetch(
      `${this.transport.baseUrl}/v1/sessions/${encodeURIComponent(this.sessionId)}/files?path=${encodeURIComponent(path)}`,
      { method: "GET", headers }
    );
    if (!resp.ok) {
      const text = await resp.text();
      let msg = text || `HTTP ${resp.status}`;
      try {
        const parsed = JSON.parse(text) as Record<string, unknown>;
        if (typeof parsed.error === "string") msg = parsed.error;
      } catch {
        // non-JSON error body
      }
      throw new VersShellError(`HTTP ${resp.status} readFile failed: ${msg}`, resp.status);
    }
    return new Uint8Array(await resp.arrayBuffer());
  }

  async interrupt(): Promise<boolean> {
    const reply = await this.transport.interrupt();
    return Boolean(reply.interrupted);
  }

  async branch(name: string): Promise<BranchResult> {
    const reply = await this.transport.branch(name);
    if (!reply.ok) {
      throw new VersShellError(String(reply.error ?? `branch '${name}' failed`));
    }
    const b = (reply.branch ?? {}) as Record<string, unknown>;
    const out: BranchResult = {
      name: String(b.name ?? name),
      durable_fs: Boolean(b.durable_fs),
      elapsed_us: Number(b.elapsed_us ?? 0),
      cwd: String(b.cwd ?? this.cwd),
      mode: String(b.mode ?? ""),
      fs_disk: typeof b.fs_disk === "string" ? b.fs_disk : null,
    };
    this.cwd = out.cwd;
    this.fsDisk = out.fs_disk;
    return out;
  }

  async checkout(name: string): Promise<BranchResult> {
    const reply = await this.transport.checkout(name);
    if (!reply.ok) {
      throw new VersShellError(String(reply.error ?? `checkout '${name}' failed`));
    }
    const b = (reply.branch ?? {}) as Record<string, unknown>;
    const out: BranchResult = {
      name: String(b.name ?? name),
      durable_fs: Boolean(b.durable_fs),
      elapsed_us: Number(b.elapsed_us ?? 0),
      cwd: String(b.cwd ?? this.cwd),
      mode: String(b.mode ?? ""),
      fs_disk: typeof b.fs_disk === "string" ? b.fs_disk : null,
    };
    this.cwd = out.cwd;
    this.fsDisk = out.fs_disk;
    return out;
  }

  async undo(): Promise<UndoResult> {
    const reply = await this.transport.undo();
    if (!reply.ok) {
      throw new VersShellError(String(reply.error ?? "undo failed"));
    }
    const u = (reply.undo ?? {}) as Record<string, unknown>;
    const out: UndoResult = {
      reverted: Boolean(u.reverted),
      elapsed_us: Number(u.elapsed_us ?? 0),
      cwd: String(u.cwd ?? this.cwd),
      mode: String(u.mode ?? ""),
      checkpoints_remaining: Number(u.checkpoints_remaining ?? 0),
    };
    this.cwd = out.cwd;
    return out;
  }

  async services(): Promise<ServiceSummary[]> {
    const reply = await this.transport.services();
    if (!reply.ok) {
      throw new VersShellError(String(reply.error ?? "services query failed"));
    }
    const items = Array.isArray(reply.services) ? reply.services : [];
    return items.map((raw) => {
      const s = raw as Record<string, unknown>;
      return {
        port: Number(s.port ?? 0),
        tap_port: Number(s.tap_port ?? 0),
        bind_addr: String(s.bind_addr ?? ""),
        label: String(s.label ?? ""),
        ram_kib: Number(s.ram_kib ?? 0),
        disk_kib: Number(s.disk_kib ?? 0),
        wake_count: Number(s.wake_count ?? 0),
        last_wake_us: Number(s.last_wake_us ?? 0),
        last_sleep_us: Number(s.last_sleep_us ?? 0),
      };
    });
  }

  async stopService(port: number | "all"): Promise<StopServiceResult> {
    const reply = await this.transport.stopService(port);
    if (!reply.ok) {
      throw new VersShellError(String(reply.error ?? `stopService(${port}) failed`));
    }
    return {
      stopped: Number(reply.stopped ?? 0),
      target: String(reply.target ?? String(port)),
      cwd: String(reply.cwd ?? this.cwd),
    };
  }

  async status(): Promise<SessionStatus> {
    const reply = await this.transport.status();
    if (!reply.ok) {
      throw new VersShellError(String(reply.error ?? "status query failed"));
    }
    const st = (reply.status ?? {}) as Record<string, unknown>;
    const out: SessionStatus = {
      session_id: String(reply.session_id ?? this.sessionId),
      mode: String(st.mode ?? ""),
      cwd: String(st.cwd ?? this.cwd),
      env_vars: Number(st.env_vars ?? 0),
      checkpoints: Number(st.checkpoints ?? 0),
      branches: Array.isArray(st.branches) ? st.branches.map(String) : [],
      disk_delta_kib: Number(st.disk_delta_kib ?? 0),
      ram_delta_kib: Number(st.ram_delta_kib ?? 0),
      fs_disk: typeof st.fs_disk === "string" ? st.fs_disk : null,
      services_count: Number(st.services_count ?? 0),
      vms_alive: Number(st.vms_alive ?? 0),
    };
    this.cwd = out.cwd;
    this.fsDisk = out.fs_disk;
    return out;
  }

  openAITools(): OpenAIToolDefinition[] {
    return [
      {
        type: "function",
        function: {
          name: "shell_exec",
          description:
            "Execute a shell command inside an isolated sub-millisecond hardware micro-VM. " +
            "Filesystem changes, cwd, and environment variables persist across calls; background " +
            "TCP servers automatically become Wake-on-TCP disaggregated services.",
          parameters: {
            type: "object",
            properties: {
              command: {
                type: "string",
                description: "Shell command line to execute via /bin/sh -c.",
              },
              timeout_ms: {
                type: "integer",
                description: "Command timeout in milliseconds (default 30000).",
                default: 30000,
              },
            },
            required: ["command"],
          },
        },
      },
      {
        type: "function",
        function: {
          name: "shell_branch",
          description:
            "Create an O(1) Copy-on-Write checkpoint/branch of the entire filesystem, working " +
            "directory, and shell state before risky edits or experiments.",
          parameters: {
            type: "object",
            properties: {
              name: {
                type: "string",
                description: "Branch name to save.",
              },
            },
            required: ["name"],
          },
        },
      },
      {
        type: "function",
        function: {
          name: "shell_checkout",
          description:
            "Instantly switch the session back to a previously saved O(1) CoW branch.",
          parameters: {
            type: "object",
            properties: {
              name: {
                type: "string",
                description: "Branch name to restore.",
              },
            },
            required: ["name"],
          },
        },
      },
      {
        type: "function",
        function: {
          name: "shell_services",
          description:
            "List active Wake-on-TCP disaggregated micro-VM services running in this session.",
          parameters: {
            type: "object",
            properties: {},
          },
        },
      },
    ];
  }

  async handleToolCall(
    name: string,
    args?: string | Record<string, unknown>
  ): Promise<string> {
    let parsed: Record<string, unknown> = {};
    try {
      if (typeof args === "string") {
        const decoded: unknown = args.trim() ? JSON.parse(args) : {};
        if (!decoded || typeof decoded !== "object" || Array.isArray(decoded)) {
          return JSON.stringify({ ok: false, error: "tool arguments must be a JSON object" });
        }
        parsed = decoded as Record<string, unknown>;
      } else if (args && typeof args === "object" && !Array.isArray(args)) {
        parsed = args;
      } else if (args !== undefined) {
        return JSON.stringify({ ok: false, error: "tool arguments must be an object or JSON string" });
      }

      if (name === "shell_exec") {
        if (typeof parsed.command !== "string" || !parsed.command) {
          return JSON.stringify({ ok: false, error: "missing required string argument 'command'" });
        }
        let timeoutMs = 30_000;
        if (parsed.timeout_ms !== undefined) {
          if (
            typeof parsed.timeout_ms !== "number" ||
            !Number.isInteger(parsed.timeout_ms) ||
            parsed.timeout_ms <= 0
          ) {
            return JSON.stringify({
              ok: false,
              error: "invalid 'timeout_ms': expected positive integer",
            });
          }
          timeoutMs = parsed.timeout_ms;
        }
        const res = await this.exec(parsed.command, timeoutMs);
        return JSON.stringify(res);
      }
      if (name === "shell_branch") {
        if (typeof parsed.name !== "string" || !parsed.name) {
          return JSON.stringify({ ok: false, error: "missing required string argument 'name'" });
        }
        const res = await this.branch(parsed.name);
        return JSON.stringify({ ok: true, branch: res });
      }
      if (name === "shell_checkout") {
        if (typeof parsed.name !== "string" || !parsed.name) {
          return JSON.stringify({ ok: false, error: "missing required string argument 'name'" });
        }
        const res = await this.checkout(parsed.name);
        return JSON.stringify({ ok: true, branch: res });
      }
      if (name === "shell_services") {
        const svcs = await this.services();
        return JSON.stringify({ ok: true, services: svcs });
      }
      return JSON.stringify({ ok: false, error: `unknown tool: ${name}` });
    } catch (err) {
      const msg = err instanceof Error ? err.message : String(err);
      return JSON.stringify({ ok: false, error: msg });
    }
  }
}

// Attach Symbol.asyncDispose at runtime when the host runtime supports Explicit Resource
// Management, without referencing ESNext.Disposable in the emitted ES2022 .d.ts files.
const _asyncDisposeSym = (Symbol as { asyncDispose?: symbol }).asyncDispose;
if (typeof _asyncDisposeSym === "symbol") {
  Object.defineProperty(VersShell.prototype, _asyncDisposeSym, {
    value: function (this: VersShell): Promise<void> {
      return this.close();
    },
    configurable: true,
    writable: true,
  });
}

/**
 * High-level Vers Burst client holding `baseUrl` and `apiKey` defaults.
 *
 * Reads `VERS_API_KEY` and `VERS_BURST_URL` from `process.env` when available,
 * defaulting `baseUrl` to `https://burst.vers.sh`.
 */
export class Burst {
  public readonly baseUrl: string;
  public readonly apiKey?: string;

  constructor(options?: BurstOptions) {
    this.apiKey = options?.apiKey !== undefined ? options.apiKey : readEnv("VERS_API_KEY");
    const rawUrl = options?.baseUrl ?? readEnv("VERS_BURST_URL") ?? DEFAULT_BASE_URL;
    this.baseUrl = HttpTransport.normalizeBaseUrl(rawUrl);
  }

  healthz(): Promise<HealthzStatus> {
    return VersShell.httpHealthz(this.baseUrl);
  }

  session(options?: SessionOptions): Promise<VersShell> {
    return VersShell.connectHttp(this.baseUrl, {
      apiKey: this.apiKey,
      template: options?.template,
      env: options?.env,
      sessionId: options?.sessionId,
    });
  }

  listSessions(): Promise<SessionSummary[]> {
    return VersShell.listSessions(this.baseUrl, this.apiKey);
  }

  async deleteSession(sessionId: string): Promise<DeleteSessionResult> {
    const data = await HttpTransport.fetchJson(
      this.baseUrl,
      "DELETE",
      `/v1/sessions/${encodeURIComponent(sessionId)}`,
      undefined,
      this.apiKey
    );
    return {
      ok: Boolean(data.ok ?? true),
      ...(typeof data.deleted === "string" ? { deleted: data.deleted } : {}),
    };
  }

  listTemplates(): Promise<TemplateRecord[]> {
    return VersShell.listTemplates(this.baseUrl, this.apiKey);
  }

  getTemplate(name: string): Promise<TemplateRecord> {
    return VersShell.getTemplate(this.baseUrl, name, this.apiKey);
  }

  ingestTemplate(options: Omit<IngestTemplateOptions, "apiKey">): Promise<TemplateRecord> {
    return VersShell.ingestTemplate(this.baseUrl, {
      ...options,
      apiKey: this.apiKey,
    });
  }

  deleteTemplate(name: string): Promise<{ ok: boolean; deleted: string }> {
    return VersShell.deleteTemplate(this.baseUrl, name, this.apiKey);
  }
}
