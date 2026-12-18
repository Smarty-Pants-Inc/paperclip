import { execFileSync, spawn } from "node:child_process";
import { createHash, randomUUID } from "node:crypto";
import { existsSync } from "node:fs";
import { appendFile, chmod, copyFile, cp, link, mkdir, mkdtemp, readFile, rename, stat, writeFile } from "node:fs/promises";
import { createConnection, createServer as createNetServer, type Socket } from "node:net";
import { tmpdir } from "node:os";
import { dirname, join, matchesGlob, relative, resolve } from "node:path";
import * as tls from "node:tls";
import type { AdapterSandboxExecutionTarget } from "@paperclipai/adapter-utils/execution-target";
import type { CommandManagedRuntimeRunner } from "@paperclipai/adapter-utils/command-managed-runtime";
import type { SandboxSyncOperation, SandboxSyncResult } from "@paperclipai/adapter-utils/sandbox-managed-runtime";
import { PROVIDER_PACK_COMPATIBILITY } from "../../vendor/paperclip-runner/index.js";
import { canonicalProviderPackJson } from "../../services/native-runtime/remote-provider-pack-verification.js";
import { sha256DirectoryTree } from "../../services/native-runtime/native-session-executor.js";

/**
 * A sandbox box on this machine, for real-Runner integration cases: the executor's sandbox target runs every command for
 * real in the box's directory (stdin, timeouts and the detached Runner launch included), a real runnerd listens there, the
 * executor reaches it through a TLS ingress endpoint, and a Pi provider pack's proxy is the fake app server.
 *
 * - A box never writes into a file it may share: the runnerd and node binaries are hard links of this checkout's (copies across filesystems), and the executor's
 *   file transfers replace a target by name (a temporary file, then rename), so neither a Runner that is executing nor another box's link is ever opened for writing.
 * - The runnerd is the one built in this checkout (runner/target/debug), never the packaged dist/bin copy that
 *   defaultCapabilityRunnerdBinary() prefers: PAPERCLIP_LOCAL_BOX_RUNNERD overrides it. Its sha256 is in `runnerdSha256`.
 * - The Pi proxy keeps a version-3 Pi session file where Pi keeps it (PAPERCLIP_PI_RUNTIME_DIR/pi-sessions/<sha256 of the
 *   normalized session>/session.jsonl): it writes the header once and appends one line per proxy start, as Pi appends
 *   to a version-3 file on resume. The conversation itself is the fake app server's (its --call-log and --state-file).
 *   With finalAssistantReply the proxy also appends the model's final answer there, as Pi's assistant entry, as it files a result.
 * - The Runner listens where the executor tells it, except the port: the box's ingress maps the fixed provider port to a
 *   free local one, as a provider's ingress maps it into the sandbox.
 * - cut() kills every process of the box at once and stops the box: every command fails until restore(). It removes
 *   no file (the process marker and lineage files stay for the reap and the custody). The provider that starts again
 *   knows no active turn (a restarted Pi holds no in-memory turn); the thread and its turn history stay.
 * Synthetic names only.
 */

const repoRoot = resolve(import.meta.dirname, "../../../..");
const runnerTarget = join(repoRoot, "packages/paperclip-runner/runner/target/debug");
export const LOCAL_BOX_RUNNERD = process.env.PAPERCLIP_LOCAL_BOX_RUNNERD ?? join(runnerTarget, "paperclip-runnerd");
export const LOCAL_BOX_FAKE_PROVIDER = join(runnerTarget, "fake-codex-app-server");
/** The Pi session the box keeps is the provider's own thread: its header id is the thread id the fake reports (a Pi session id: a lowercase UUID). */
export const LOCAL_BOX_PI_SESSION_ID = "019a1b2c-3d4e-7f50-8a9b-0c1d2e3f4a5b";
/** Why a local box cannot run here, or null. A suite skips on it with the reason stated. */
export const localSandboxPiBoxUnavailable: string | null = process.platform !== "linux" ? "local sandbox box needs Linux /proc"
  : !existsSync(LOCAL_BOX_RUNNERD) ? `runnerd binary missing at ${LOCAL_BOX_RUNNERD} (cargo build --locked in packages/paperclip-runner/runner)`
  : !existsSync(LOCAL_BOX_FAKE_PROVIDER) ? `fake app server missing at ${LOCAL_BOX_FAKE_PROVIDER}`
  : null;

const sha256 = (value: string | Buffer) => createHash("sha256").update(value).digest("hex");
const quote = (value: string) => `'${value.replaceAll("'", "'\\''")}'`;

let trustedCertificate: Promise<{ key: Buffer; cert: Buffer }> | undefined;
/** One self-signed certificate for 127.0.0.1 per test process, added to this process's default trust. */
function localIngressCertificate() {
  trustedCertificate ??= (async () => {
    const directory = await mkdtemp(join(tmpdir(), "local-box-ingress-cert-"));
    execFileSync("openssl", ["req", "-x509", "-newkey", "ec", "-pkeyopt", "ec_paramgen_curve:prime256v1", "-nodes",
      "-keyout", join(directory, "key.pem"), "-out", join(directory, "cert.pem"), "-days", "1",
      "-subj", "/CN=127.0.0.1", "-addext", "subjectAltName=IP:127.0.0.1"], { stdio: "ignore" });
    const pair = { key: await readFile(join(directory, "key.pem")), cert: await readFile(join(directory, "cert.pem")) };
    tls.setDefaultCACertificates([...tls.getCACertificates("default"), pair.cert.toString("utf8")]);
    return pair;
  })();
  return trustedCertificate;
}

async function freeLocalPort(): Promise<number> {
  const server = createNetServer();
  await new Promise<void>(done => server.listen(0, "127.0.0.1", done));
  const address = server.address();
  await new Promise<void>(done => server.close(() => done()));
  if (!address || typeof address === "string") throw new Error("no free local port");
  return address.port;
}

export type LocalBoxCommand = { label: string; command: string; args: string[] };

export async function createLocalSandboxPiBox(input: {
  /** The workspace directory on the box (the target's remoteCwd). Default: a new directory. */
  remoteCwd?: string;
  /** Extra fake app server flags, e.g. --linger-after-turn-start. */
  providerFlags?: string[];
  /** The model's final answer, written into the Pi session file as an assistant entry just before a result is filed
   * (with --proxy-run-result-file): the file has it whenever the filed result is visible, and the Runner never sees it. */
  finalAssistantReply?: string;
}) {
  const unavailable = localSandboxPiBoxUnavailable;
  if (unavailable) throw new Error(unavailable);
  const root = await mkdtemp(join(tmpdir(), "local-sandbox-pi-box-"));
  const remoteCwd = input.remoteCwd ?? join(root, "workspace");
  const runtime = join(remoteCwd, ".paperclip-runtime", "paperclip-runner");
  const home = join(root, "home"), scratch = join(root, "tmp");
  const callLog = join(root, "provider-calls.log");
  for (const directory of [remoteCwd, home, scratch, join(runtime, "bin")]) await mkdir(directory, { recursive: true, mode: 0o700 });
  const place = async (source: string, target: string) => { await link(source, target).catch(() => copyFile(source, target)); };

  // The Runner the box runs: this checkout's build, already where the executor stages it.
  const runnerdSha256 = sha256(await readFile(LOCAL_BOX_RUNNERD));
  await place(LOCAL_BOX_RUNNERD, join(runtime, "bin", "paperclip-runnerd"));

  // A Pi-only provider pack: a real node, and a Pi proxy that is the fake app server.
  const pack = join(runtime, "provider-pack");
  for (const directory of ["dist/cli", "node_modules/node/bin", "pi-runtime"]) await mkdir(join(pack, directory), { recursive: true, mode: 0o700 });
  await place(process.execPath, join(pack, "node_modules/node/bin/node"));
  await writeFile(join(pack, "pnpm-lock.yaml"), "lockfileVersion: '9.0'\n", { mode: 0o600 });
  await writeFile(join(pack, "pi-runtime", "README"), "The fake app server stands in for Pi.\n", { mode: 0o600 });
  const providerState = join(root, "fake-provider-state.json");
  // A Pi proxy reports its session as the thread itself (--account-session-is-thread), the id its session file's header names.
  const providerArgs = ["--state-file", providerState, "--call-log", callLog, "--record-process-start", "--thread-id", LOCAL_BOX_PI_SESSION_ID,
    "--durable-turn-ids", "--account-session-is-thread", ...(input.providerFlags ?? []).filter(flag => flag !== "--account-session-is-thread")];
  await writeFile(join(pack, "dist", "cli", "pi-rpc-command.sh"), [
    "#!/bin/sh",
    "set -eu",
    'session_dir="$PAPERCLIP_PI_RUNTIME_DIR/pi-sessions/$(printf %s "$PAPERCLIP_NORMALIZED_SESSION_ID" | sha256sum | cut -d" " -f1)"',
    'mkdir -p "$session_dir"',
    'session_file="$session_dir/session.jsonl"',
    `[ -s "$session_file" ] || printf '%s\\n' ${quote(JSON.stringify({ type: "session", version: 3, id: LOCAL_BOX_PI_SESSION_ID, cwd: remoteCwd }))} > "$session_file"`,
    // A Pi entry like any other: an id (one per proxy start), and no parent.
    `printf '{"type":"custom","customType":"local-box-proxy-start","id":"start%s","parentId":null}\\n' "$$" >> "$session_file"`,
    `exec ${[LOCAL_BOX_FAKE_PROVIDER, ...providerArgs].map(quote).join(" ")}${input.finalAssistantReply === undefined ? ""
      : ` --pi-session-file "$session_file" --pi-session-final-reply ${quote(input.finalAssistantReply)}`}`,
    "",
  ].join("\n"), { mode: 0o700 });
  const runnerSourceRevision = (() => {
    try { return execFileSync("git", ["rev-parse", "HEAD"], { cwd: repoRoot, encoding: "utf8" }).trim(); } catch { return "0".repeat(40); }
  })();
  const payload = { target: { platform: process.platform, architecture: process.arch }, pins: { nodeMinimum: "24.11.0" }, runnerSourceRevision,
    compatibility: { pi_rpc: PROVIDER_PACK_COMPATIBILITY.pi_rpc },
    pi_rpc: { version: "0.0.0-local-box", runtime: { path: "pi-runtime", sha256: sha256DirectoryTree(join(pack, "pi-runtime")) },
      resources: { path: "dist", sha256: sha256DirectoryTree(join(pack, "dist")) } },
    distDigest: sha256DirectoryTree(join(pack, "dist")),
    artifacts: { nodeCommand: { path: "node_modules/node/bin/node", sha256: `sha256:${sha256(await readFile(process.execPath))}` },
      productionLock: { path: "pnpm-lock.yaml", sha256: `sha256:${sha256("lockfileVersion: '9.0'\n")}` } } };
  const packManifest = { schema: "paperclip-runner/remote-provider-pack/v1", payload, digest: `sha256:${sha256(canonicalProviderPackJson(payload))}` };
  await writeFile(join(pack, "provider-pack.json"), JSON.stringify(packManifest), { mode: 0o600 });

  // The ingress: TLS on a local port, forwarded to wherever the Runner of this box listens now.
  const certificate = await localIngressCertificate();
  let listenPort: number | null = null;
  const sockets = new Set<Socket>();
  // What a provider's ingress proxy can do to the WebSocket upgrade it forwards (switched on by setIngressFault, for connections after it): ask for another path
  // than the Runner listens on, add a query string, or add a sec-websocket-extensions header. The Runner's listener refuses each with 400.
  let ingressFault: "other_path" | "query" | "extensions" | null = null;
  const faultedRequestHead = (head: string): string => {
    if (ingressFault === "other_path") return head.replace(/^GET \S+/, `GET /api/runner/v1/connect/${randomUUID()}`);
    if (ingressFault === "query") return head.replace(/^GET (\S+)/, "GET $1?probe=1");
    if (ingressFault === "extensions") return head.replace("\r\n\r\n", "\r\nSec-WebSocket-Extensions: permessage-deflate\r\n\r\n");
    return head;
  };
  const ingress = tls.createServer({ key: certificate.key, cert: certificate.cert }, socket => {
    if (listenPort === null) { socket.destroy(); return; }
    const upstream = createConnection({ host: "127.0.0.1", port: listenPort });
    for (const connection of [socket, upstream]) {
      sockets.add(connection);
      connection.on("close", () => sockets.delete(connection));
      connection.on("error", () => { socket.destroy(); upstream.destroy(); });
    }
    upstream.pipe(socket);
    if (ingressFault === null) { socket.pipe(upstream); return; }
    // The first bytes are the upgrade request: rewrite its head, forward the rest untouched.
    socket.once("data", (chunk: Buffer) => {
      const text = chunk.toString("latin1"), end = text.indexOf("\r\n\r\n");
      if (end < 0) upstream.write(chunk);
      else { upstream.write(Buffer.from(faultedRequestHead(text.slice(0, end + 4)), "latin1")); upstream.write(chunk.subarray(end + 4)); }
      socket.pipe(upstream);
    });
  });
  await new Promise<void>(done => ingress.listen(0, "127.0.0.1", done));
  const ingressAddress = ingress.address();
  if (!ingressAddress || typeof ingressAddress === "string") throw new Error("local box ingress unavailable");

  let stopped = false;
  const sent: LocalBoxCommand[] = [];
  const execute: CommandManagedRuntimeRunner["execute"] = async request => {
    const args = [...(request.args ?? [])];
    sent.push({ label: args[2] ?? args[0] ?? "", command: request.command, args: [...args] });
    const startedAt = new Date().toISOString();
    if (stopped) return { exitCode: 255, signal: null, timedOut: false, stdout: "", stderr: "local box stopped", pid: null, startedAt };
    if (args[2] === "paperclip-runner-launch") {
      // runnerd listens on 0.0.0.0 only; the fixed provider port moves to a free one.
      const port = args.indexOf("--listen-port", 3);
      if (port > 0) {
        listenPort = await freeLocalPort();
        args[port + 1] = String(listenPort);
      }
    }
    const child = spawn(request.command, args, { cwd: request.cwd ?? remoteCwd, stdio: ["pipe", "pipe", "pipe"],
      env: { PATH: `${dirname(process.execPath)}:${process.env.PATH ?? "/usr/bin:/bin"}`, HOME: home, TMPDIR: scratch, ...request.env } });
    let stdout = "", stderr = "", timedOut = false;
    child.stdout.setEncoding("utf8").on("data", chunk => { stdout += chunk; void request.onLog?.("stdout", chunk); });
    child.stderr.setEncoding("utf8").on("data", chunk => { stderr += chunk; void request.onLog?.("stderr", chunk); });
    child.stdin.on("error", () => undefined);
    child.stdin.end(request.stdin);
    if (child.pid) await request.onSpawn?.({ pid: child.pid, startedAt });
    const timer = setTimeout(() => { timedOut = true; child.kill("SIGKILL"); }, request.timeoutMs ?? 30_000);
    try {
      return await new Promise((done, fail) => {
        child.on("error", fail);
        child.on("close", (exitCode, signal) => done({ exitCode, signal, timedOut, stdout, stderr, pid: child.pid ?? null, startedAt }));
      });
    } finally { clearTimeout(timer); }
  };

  // Native file transfer both ways: the box and this machine share one filesystem, so each mapping is a copy.
  const sync = (direction: "syncIn" | "syncOut") => async (operations: SandboxSyncOperation[]): Promise<SandboxSyncResult> => {
    const results: SandboxSyncResult["operations"] = [];
    for (const operation of operations) {
      sent.push({ label: direction, command: direction, args: operation.files.map(file => `${file.sourcePath} -> ${file.targetPath}`) });
      if (stopped) throw new Error("local box stopped");
      let filesTransferred = 0, bytesTransferred = 0;
      for (const file of operation.files) {
        await mkdir(dirname(file.targetPath), { recursive: true, mode: 0o700 });
        if (file.kind === "file") {
          // Never write into the target itself: it may be a Runner that is executing (ETXTBSY), or a hard link of the shared build (the same file as another box's).
          // The bytes go to a temporary name beside it and replace it by name (rename(2)); whatever runs the old file keeps running it.
          const staged = `${file.targetPath}.transfer-${process.pid}-${randomUUID()}`;
          await copyFile(file.sourcePath, staged);
          if (file.mode !== undefined) await chmod(staged, file.mode);
          await rename(staged, file.targetPath);
          bytesTransferred += (await stat(file.targetPath)).size;
        } else {
          const excluded = (source: string) => {
            const path = relative(file.sourcePath, source);
            return path !== "" && (file.exclude ?? []).some(pattern => path === pattern || matchesGlob(path, pattern));
          };
          await cp(file.sourcePath, file.targetPath, { recursive: true, force: true, dereference: file.followSymlinks === true,
            verbatimSymlinks: file.followSymlinks !== true, filter: source => !excluded(source) });
        }
        filesTransferred++;
      }
      for (const post of operation.postUploadCommands ?? []) {
        const result = await execute({ command: "sh", args: ["-c", post.command], cwd: post.cwd, timeoutMs: post.timeoutMs });
        if (result.exitCode !== 0 || result.timedOut) throw new Error(`local box post-upload command failed (exit ${result.exitCode})`);
      }
      results.push({ operationId: operation.operationId, filesTransferred, bytesTransferred });
    }
    return { operations: results };
  };

  const phases: string[] = [];
  // Every process of the box names the box's own directory or its workspace (the Runner's state lives under the workspace).
  const patterns = remoteCwd.startsWith(`${root}/`) ? [root] : [root, remoteCwd];
  const liveProcesses = (): number[] => [...new Set(patterns.flatMap(pattern => {
    try { return execFileSync("pgrep", ["-f", pattern]).toString().trim().split("\n").filter(Boolean).map(Number); }
    catch { return []; }
  }))].filter(pid => pid !== process.pid);
  const killAll = () => { for (const pattern of patterns) { try { execFileSync("pkill", ["-9", "-f", pattern]); } catch { /* none left */ } } };
  const box = {
    root, remoteCwd, runtime,
    /** For createRunnerdBackend / executePaperclipNativeSession: runnerRemoteBinaryPath and runnerRemoteProviderPackPath. */
    runnerBinary: LOCAL_BOX_RUNNERD, runnerdSha256, providerPackPath: pack,
    /** Every command the executor sent, in order, with its args as sent (the label is args[2]). */
    sent,
    target(lease: { environmentId: string; leaseId: string; providerLeaseId: string; outcome?: "created" | "resumed"; providerKey?: string }): AdapterSandboxExecutionTarget {
      return { kind: "remote", transport: "sandbox", remoteCwd, environmentId: lease.environmentId, leaseId: lease.leaseId,
        providerKey: lease.providerKey ?? "boat", sandboxLeaseAcquisition: { outcome: lease.outcome ?? "resumed", providerLeaseId: lease.providerLeaseId },
        effectiveCapabilities: { reusableLeases: true, nativeSyncIn: true, nativeSyncOut: true, persistentProcessSessions: false,
          independentControlCommands: true, incrementalSessionOutput: false, concurrentSyncOperations: false, duplexCommandStream: false,
          runnerWebSocketIngress: true },
        runner: { execute, syncIn: sync("syncIn"), syncOut: sync("syncOut") },
        getRunnerIngressEndpoint: async ({ path }: { path: string }) => {
          const endpoint = { kind: "authenticated_websocket" as const, websocketUrl: `wss://127.0.0.1:${ingressAddress.port}${path}`,
            secretHeaders: [], generation: lease.providerLeaseId, refresh: async () => endpoint, close: async () => undefined };
          return endpoint;
        },
      } as AdapterSandboxExecutionTarget;
    },
    /** Starts a named phase: provider calls after it count toward it. */
    async phase(name: string) { phases.push(name); await appendFile(callLog, `phase:${name}\n`); },
    /** The provider's calls of one method, by phase ("" before the first phase). */
    async calls(method: string): Promise<Record<string, number>> {
      const counts: Record<string, number> = {};
      let current = "";
      for (const line of (await readFile(callLog, "utf8").catch(() => "")).split(/\r?\n/)) {
        if (line.startsWith("phase:")) { current = line.slice("phase:".length); counts[current] ??= 0; continue; }
        if (line === method) counts[current] = (counts[current] ?? 0) + 1;
      }
      return counts;
    },
    /** The provider's calls of one method in each provider process, in start order (each Pi proxy start begins one). */
    async callsByProcess(method: string): Promise<number[]> {
      const counts: number[] = [];
      for (const line of (await readFile(callLog, "utf8").catch(() => "")).split(/\r?\n/)) {
        if (line === "process-start") counts.push(0);
        else if (line === method && counts.length > 0) counts[counts.length - 1] = (counts[counts.length - 1] ?? 0) + 1;
      }
      return counts;
    },
    async callLog(): Promise<string[]> { return (await readFile(callLog, "utf8").catch(() => "")).split(/\r?\n/).filter(Boolean); },
    liveProcesses,
    /** Every process of the box dies at once and the box stops: no command runs until restore(). No file is removed. */
    async cut() {
      stopped = true;
      for (let attempt = 0; attempt < 3 && liveProcesses().length > 0; attempt++) {
        killAll();
        await new Promise(done => setTimeout(done, 500));
      }
      if (liveProcesses().length > 0) throw new Error("local box processes survived the cut");
      // The provider process that starts again knows the thread and its history, not the turn it was running.
      const state = await readFile(providerState, "utf8").then(text => JSON.parse(text) as Record<string, unknown>, () => null);
      if (state) await writeFile(providerState, JSON.stringify({ ...state, activeTurnId: null }), { mode: 0o600 });
    },
    /** The box runs again (a new lease of the same box). */
    restore() { stopped = false; },
    /** From now on the box's ingress forwards each new upgrade request altered as a faulty provider proxy would (null: as sent). */
    setIngressFault(fault: "other_path" | "query" | "extensions" | null) { ingressFault = fault; },
    get stopped() { return stopped; },
    async close() {
      stopped = true;
      killAll();
      for (const socket of sockets) socket.destroy();
      await new Promise<void>(done => ingress.close(() => done()));
    },
  };
  return box;
}
export type LocalSandboxPiBox = Awaited<ReturnType<typeof createLocalSandboxPiBox>>;
