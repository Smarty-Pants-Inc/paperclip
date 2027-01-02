// Fork: a sandbox provider's edge can shut out every new connection from this server for about 65 s at a time. These
// cases put a made-up sandbox address in front of a real local Runner: a TLS edge that turns dials away for a whole
// shut-out and then forwards them. The real transport launches the Runner, and the real ingress loop dials it, on the
// real clock. The start must reach that same Runner on its first attempt, without hammering the edge.
import { execFileSync, spawn } from "node:child_process";
import { randomUUID } from "node:crypto";
import { existsSync } from "node:fs";
import { mkdir, mkdtemp, readFile, rm, writeFile } from "node:fs/promises";
import https from "node:https";
import { connect, createServer, type AddressInfo } from "node:net";
import { tmpdir } from "node:os";
import { join, resolve } from "node:path";
import type { Duplex } from "node:stream";
import { getCACertificates, setDefaultCACertificates } from "node:tls";
import { afterAll, beforeAll, describe, expect, it } from "vitest";
import { createCapabilityRunnerdCodexTransport } from "@paperclipai/paperclip-runner/live";
import type { CommandManagedRuntimeRunner } from "@paperclipai/adapter-utils/command-managed-runtime";
import type { RunnerIngressEndpoint } from "@paperclipai/adapter-utils/runner-connectivity";
import { createRemoteRunnerProcessLauncher } from "../services/native-runtime/native-session-executor.js";
import { createPluginRunnerTaskOwner } from "../services/native-runtime/plugin-runner-task.js";
import { connectRunnerPrpIngress, type RunnerPrpOutboundHandle } from "./runner-prp-outbound.js";

const debugDir = resolve(import.meta.dirname, "../../../packages/paperclip-runner/runner/target/debug");
const runnerBinary = join(debugDir, "paperclip-runnerd"), fakeCodex = join(debugDir, "fake-codex-app-server");
const SHUT_OUT_MS = 65_000;

type Edge = "rate_limited" | "retry_after" | "retry_late" | "retry_soon" | "retry_too_late" | "retry_far" | "retry_date" | "held" | "dripping" | "starting";
const RETRY_AFTER_S: Partial<Record<Edge, number>> = { retry_after: 7, retry_soon: 2, retry_late: 13, retry_too_late: 600, retry_far: 100_000 };
const retryAfter = (edge: Edge) => edge === "retry_date" ? new Date(Date.now() + 118_000).toUTCString() : RETRY_AFTER_S[edge];
type Dial = { at: number; outcome: "refused" | "held" | "forwarded" | "not_listening" | "not_found" };

describe.skipIf(!existsSync(runnerBinary) || !existsSync(fakeCodex))("runner dial through a provider shut-out", () => {
  let scratch: string, blind: string, key: Buffer, cert: Buffer, oldCAs: string[] = [], oldAgent = https.globalAgent;
  beforeAll(async () => {
    scratch = await mkdtemp(join(tmpdir(), "dial-window-"));
    // A slow sandbox whose search of the port table finds nothing.
    blind = join(scratch, "blind");
    await mkdir(blind);
    await writeFile(join(blind, "grep"), `#!/bin/sh\ncase "$*" in *" 0A "*) sleep 0.1; exit 1 ;; esac\nPATH=\${PATH#*:} exec grep "$@"\n`, { mode: 0o755 });
    const keyPath = join(scratch, "tls.key"), certPath = join(scratch, "tls.crt");
    execFileSync("openssl", ["req", "-x509", "-newkey", "rsa:2048", "-nodes", "-keyout", keyPath, "-out", certPath,
      "-days", "1", "-subj", "/CN=localhost", "-addext", "subjectAltName=IP:127.0.0.1,DNS:localhost"], { stdio: "ignore" });
    [key, cert] = await Promise.all([readFile(keyPath), readFile(certPath)]);
    oldCAs = getCACertificates("default"); oldAgent = https.globalAgent;
    const certificates = [...oldCAs, cert.toString("utf8")];
    setDefaultCACertificates(certificates); https.globalAgent = new https.Agent({ ca: certificates });
  });
  afterAll(async () => {
    https.globalAgent.destroy(); https.globalAgent = oldAgent; setDefaultCACertificates(oldCAs);
    await rm(scratch, { recursive: true, force: true });
  });

  async function freePort(): Promise<number> {
    const probe = createServer();
    await new Promise<void>(done => probe.listen(0, "127.0.0.1", done));
    const { port } = probe.address() as AddressInfo;
    await new Promise<void>(done => probe.close(() => done()));
    return port;
  }

  /** The sandbox's public address: it shuts out for `shutOutMs` from the first dial (or from `shut()`), then forwards to
   * the Runner's port, and answers 502 while nothing listens there yet. */
  async function sandboxAddress(edge: Edge, runnerPort: number, shutOutMs: number) {
    const dials: Dial[] = [], sockets = new Set<Duplex>();
    let openedAt: number | null = null, pass = "pass-0";
    const server = https.createServer({ key, cert });
    server.on("connection", socket => { sockets.add(socket); socket.once("close", () => sockets.delete(socket)); });
    server.on("upgrade", (request, socket, head) => {
      const at = Date.now();
      openedAt ??= at + shutOutMs;
      socket.on("error", () => undefined);
      // As a real provider's edge does: any pass but the present one gets a 404, never a 401.
      if (request.headers["x-fixture-pass"] !== undefined && request.headers["x-fixture-pass"] !== pass) {
        dials.push({ at, outcome: "not_found" });
        return void socket.end("HTTP/1.1 404 Not Found\r\nConnection: close\r\nContent-Length: 0\r\n\r\n");
      }
      if (at < openedAt) {
        const held = edge === "held" || edge === "dripping";
        dials.push({ at, outcome: held ? "held" : "refused" });
        if (edge === "dripping") {
          // Half an upgrade answer, one byte a second.
          let sent = 0;
          const answer = "HTTP/1.1 101 Switching Protocols\r\nUpgrade: websocket\r\nConnection: Upgrade\r\n";
          const drip = setInterval(() => { if (sent < answer.length) socket.write(answer[sent++]!); }, 1_000);
          socket.once("close", () => clearInterval(drip));
        }
        if (held) return;
        const status = edge === "starting" ? "502 Bad Gateway" : "429 Too Many Requests";
        socket.end(`HTTP/1.1 ${status}\r\n${retryAfter(edge) ? `Retry-After: ${retryAfter(edge)}\r\n` : ""}Connection: close\r\nContent-Length: 0\r\n\r\n`);
        return;
      }
      let connected = false;
      const upstream = connect(runnerPort, "127.0.0.1", () => {
        connected = true;
        dials.push({ at, outcome: "forwarded" });
        const headers = Object.entries(request.headers).map(([name, value]) => `${name}: ${String(value)}`);
        upstream.write(`GET ${request.url} HTTP/1.1\r\n${headers.join("\r\n")}\r\n\r\n`);
        if (head.length) upstream.write(head);
        socket.pipe(upstream).pipe(socket);
      });
      upstream.on("error", () => {
        if (connected) return void socket.destroy();
        dials.push({ at, outcome: "not_listening" });
        socket.end("HTTP/1.1 502 Bad Gateway\r\nConnection: close\r\nContent-Length: 0\r\n\r\n");
      });
      upstream.on("close", () => { if (connected) socket.destroy(); });
      socket.on("close", () => upstream.destroy());
    });
    await new Promise<void>(done => server.listen(0, "127.0.0.1", done));
    const { port } = server.address() as AddressInfo;
    return { dials, url: (path: string) => `wss://127.0.0.1:${port}${path}`,
      /** Drops every connection and shuts out again, from now. */
      openAt: (at: number) => { openedAt = at; },
      pass: () => pass,
      /** The port was closed and opened anew: the pass given out before is worth nothing now. */
      replacePass: () => { pass = `pass-${randomUUID()}`; },
      shut: () => { dials.length = 0; openedAt = Date.now() + shutOutMs; for (const socket of sockets) socket.destroy(); },
      close: async () => {
        for (const socket of sockets) socket.destroy();
        await new Promise<void>(done => server.close(() => done()));
      } };
  }

  function alive(pid: number): boolean {
    try { process.kill(pid, 0); return true; } catch { return false; }
  }

  /** The sandbox's command call: the launch command reaches the box after `arrivesAfterMs`. With `answers` false the call
   * never comes back, as with a provider that waits for the background process too. */
  type Box = { arrivesAfterMs: number; answers?: boolean; cannotSay?: boolean; launchMs?: number };
  const boxExecute = (box: Box): CommandManagedRuntimeRunner["execute"] => async request => {
    const sentAt = Date.now();
    const launch = request.args?.[2] === "paperclip-runner-launch";
    if (launch) await new Promise(done => setTimeout(done, box.arrivesAfterMs));
    const result = await new Promise<Awaited<ReturnType<CommandManagedRuntimeRunner["execute"]>>>(done => {
      const child = spawn(request.command, request.args ?? [], { cwd: request.cwd, env: { ...process.env, ...request.env,
        ...(launch && box.cannotSay ? { PATH: `${blind}:${process.env.PATH}` } : {}) }, stdio: ["ignore", "pipe", "pipe"] });
      let stdout = "", stderr = "";
      child.stdout.on("data", chunk => { stdout += String(chunk); }); child.stderr.on("data", chunk => { stderr += String(chunk); });
      child.once("close", (code, signal) => done({ exitCode: code, signal, timedOut: false, pid: child.pid ?? null, startedAt: null, stdout, stderr }));
    });
    if (launch) box.launchMs = Date.now() - sentAt;
    return launch && box.answers === false ? new Promise(() => undefined) : result;
  };

  type Tune = { box?: Box; stopAfterMs?: number; startupDeadlineMs?: number; recoveryGraceMs?: number; dropOnceLive?: boolean; listensAfterMs?: number;
    /** What a renewal brings once the pass was replaced: the present pass, or none that works because the port stays closed. */
    replacedPass?: "renewed" | "port_closed" };
  async function start(edge: Edge, shutOutMs: number, { box, stopAfterMs, dropOnceLive, listensAfterMs, replacedPass, ...waits }: Tune = {}) {
    const stateDirectory = await mkdtemp(join(scratch, "runner-"));
    const runnerPort = await freePort();
    const address = await sandboxAddress(edge, runnerPort, shutOutMs);
    const refusals: Array<{ httpStatus: number | null; refusals: number; redialInMs: number | null }> = [];
    const states: string[] = [];
    if (dropOnceLive) address.openAt(0);
    let outbound: RunnerPrpOutboundHandle | null = null, launches = 0, activatedAt = 0;
    // The Runner listens only on its own run's path, as the product's endpoint names it.
    const runId = randomUUID(), listenPath = `/api/runner/v1/connect/${runId}`;
    let renewals = 0;
    const endpointWith = (pass: string): RunnerIngressEndpoint => ({ kind: "authenticated_websocket", websocketUrl: address.url(listenPath),
      secretHeaders: replacedPass ? [{ name: "x-fixture-pass", value: pass }] : [], generation: "generation-1",
      refresh: async () => { renewals += 1; return endpointWith(replacedPass === "port_closed" ? pass : address.pass()); }, close: async () => undefined });
    const endpoint = endpointWith(address.pass());
    const runnerInstanceId = `runner-${randomUUID()}`;
    let started: () => void = () => undefined;
    const processStarted = box ? new Promise<void>(done => { started = done; }) : null;
    const { transport, evidence } = createCapabilityRunnerdCodexTransport({
      // The product's own launch command, run by a real shell; it starts the same real Runner.
      ...(box ? { runnerProcessLauncher: createRemoteRunnerProcessLauncher({
        target: { kind: "remote", transport: "sandbox", environmentId: "environment", leaseId: "lease", remoteCwd: stateDirectory },
        runner: { execute: boxExecute(box) }, remoteBinary: runnerBinary, stateDirectory,
        processIdentityPath: join(stateDirectory, "runner-process.identity"), diagnosticsDirectory: join(stateDirectory, "diagnostics"),
        runnerInstanceId, onRunnerProcessSpawned: () => started() }) } : {}),
      runnerBinary, codexCommand: fakeCodex, codexArgs: ["--state-file", join(stateDirectory, "fake-codex-state.json")],
      stateDirectory, lifecyclePolicy: { mode: "warm", idleTimeoutMs: 600_000 },
      prpIdentity: { runnerInstanceId, environmentLeaseId: "lease-1", runId,
        normalizedSessionId: `session-${randomUUID()}`, turnId: "turn-1", itemId: "item-1" },
      controlPlaneRegistration: async authority => {
        launches += 1;
        return {
          connection: { mode: "listen" as const, listenAddress: "127.0.0.1" as const, listenPort: runnerPort, listenPath },
          activate: () => {
            const dial = () => {
              outbound = connectRunnerPrpIngress({ authority, endpoint, ...waits, runnerJustLaunched: !box,
                onStateChange: state => { states.push(state); }, onDialRefused: refusal => { refusals.push(refusal); } });
              activatedAt = Date.now();
              if (listensAfterMs !== undefined) address.openAt(activatedAt + listensAfterMs);
            };
            // As the execution driver does: dial once the launch says so.
            if (processStarted) void processStarted.then(dial); else dial();
          },
          ready: async () => { await processStarted; await outbound!.ready; },
          get failure() { return outbound?.failure; },
          quiesce: () => { outbound?.quiesce(); },
          startupFailureCode: "runner_ingress_unavailable" as const,
          release: async () => { await outbound?.close(); },
        };
      },
    });
    const startedAt = Date.now();
    let stopMs: number | null = null, dialsAtStop = 0;
    const stopped = stopAfterMs === undefined ? Promise.resolve() : (async () => {
      while (address.dials.length === 0 || Date.now() - address.dials[0]!.at < stopAfterMs) await new Promise(done => setTimeout(done, 25));
      const from = Date.now();
      // A Runner that never signed in has no suspend receipt, so its close reports that; the stop still has to end.
      await transport.close().catch(() => undefined);
      stopMs = Date.now() - from; dialsAtStop = address.dials.length;
    })();
    const outcome = await transport.request("thread/start", { cwd: tmpdir() }).then(
      value => ({ thread: (value.thread as { id?: string }).id ?? null, error: null as string | null }),
      (error: unknown) => ({ thread: null, error: String((error as Error).message).split("\n")[0]! }));
    const elapsedMs = Date.now() - startedAt;
    let live: { thread: string | null; error: string | null; ms: number } | null = null;
    if (dropOnceLive) {
      const from = Date.now(), connected = states.filter(state => state === "authenticated").length;
      if (replacedPass) address.replacePass();
      address.shut();
      while (states.filter(state => state === "authenticated").length === connected && !states.includes("failed")
        && Date.now() - from < 40_000) await new Promise(done => setTimeout(done, 25));
      const ms = Date.now() - from;
      live = await transport.request("thread/read", {}).then(
        value => ({ thread: (value.thread as { id?: string }).id ?? null, error: null as string | null, ms }),
        (error: unknown) => ({ thread: null, error: String((error as Error).message).split("\n")[0]!, ms }));
    }
    await stopped;
    const runnerPid = evidence().runnerPid;
    // After a stop, one whole longest redial step must pass without another dial.
    if (stopAfterMs !== undefined) await new Promise(done => setTimeout(done, 10_500)); // test-budget:allow-sleep: the rule is that NO dial comes in one whole longest step.
    const dialsAfterStop = address.dials.length - dialsAtStop, runnerAlive = runnerPid !== null && alive(runnerPid);
    await transport.close().catch(() => undefined);
    await address.close();
    if (runnerPid) try { process.kill(runnerPid, "SIGKILL"); } catch { /* It already exited. */ }
    const first = address.dials[0]?.at ?? startedAt;
    return { ...outcome, elapsedMs, stopMs, dialsAfterStop, runnerAlive, live, states, launches, refusals, renewals,
      firstDialMs: first - activatedAt, reachedMs: (address.dials.find(dial => dial.outcome === "forwarded")?.at ?? NaN) - activatedAt, dials: address.dials.map(dial => ({ ...dial, at: dial.at - first })) };
  }

  it("reaches the same Runner on the first attempt after a 65 s shut-out answered 429, with few dials", async () => {
    const o = await start("rate_limited", SHUT_OUT_MS);
    expect(o).toMatchObject({ error: null, thread: "codex-thread-1", launches: 1 });
    expect(o.elapsedMs).toBeGreaterThanOrEqual(SHUT_OUT_MS);
    // It is back within one redial step of the end, and never dials faster than its steps.
    expect(o.elapsedMs).toBeLessThan(SHUT_OUT_MS + 20_000);
    expect(o.dials.filter(dial => dial.at < 5_000).length).toBeLessThanOrEqual(4);
    expect(o.dials.length).toBeLessThanOrEqual(15);
    expect(o.dials.filter(dial => dial.outcome === "forwarded")).toHaveLength(1);
    // Every refusal is reported with its status, for the run log. (The Runner reopens its port now and then, so a dial
    // after the shut-out can meet a 502 first; that is no refusal.)
    expect(o.refusals.map(refusal => refusal.httpStatus)).toEqual(o.dials.filter(dial => dial.outcome === "refused").map(() => 429));
  }, 150_000);

  it("reaches the same Runner on the first attempt after a 65 s shut-out that holds every dial", async () => {
    const o = await start("held", SHUT_OUT_MS);
    expect(o).toMatchObject({ error: null, thread: "codex-thread-1", launches: 1 });
    expect(o.dials.length).toBeLessThanOrEqual(12);
    expect(o.refusals.every(refusal => refusal.httpStatus === null)).toBe(true);
  }, 150_000);

  it("waits at least the Retry-After the edge asks for", async () => {
    const o = await start("retry_after", 10_000);
    expect(o).toMatchObject({ error: null, thread: "codex-thread-1", launches: 1 });
    const waits = o.dials.slice(1).flatMap((dial, index) => o.dials[index]!.outcome === "refused" ? [dial.at - o.dials[index]!.at] : []);
    expect(waits.length).toBeGreaterThanOrEqual(2);
    expect(Math.min(...waits)).toBeGreaterThanOrEqual(7_000);
  }, 60_000);

  it.each(["rate_limited", "held"] as const)("ends the start when it is stopped inside a shut-out, with no dial and no Runner left (%s)", async edge => {
    // 9 s in, the loop is inside a long redial step, or inside a dial that the edge holds.
    const o = await start(edge, SHUT_OUT_MS, { stopAfterMs: 9_000 });
    expect(o.thread).toBeNull();
    expect(o.error).not.toBeNull();
    // The transport waits up to 10 s for a suspend receipt, as before; the shut-out must not add to that.
    expect(o.stopMs!).toBeLessThan(13_000);
    expect(o).toMatchObject({ launches: 1, dialsAfterStop: 0, runnerAlive: false });
  }, 60_000);

  it.each([["600 s", "retry_too_late"], ["100,000 s", "retry_far"], ["a date 118 s ahead", "retry_date"]] as const)(
    "ends the start at once, with no early dial, when the Retry-After outlasts the wait (%s)", async (_name, edge) => {
    const o = await start(edge, 5_000, { startupDeadlineMs: 16_000 });
    expect(o.thread).toBeNull();
    expect(o.error).toContain("runner_ingress_unavailable");
    expect(o.dials.map(dial => dial.outcome)).toEqual(["refused"]);
    expect(o.refusals).toEqual([{ httpStatus: 429, refusals: 1, redialInMs: null }]);
    expect(o.elapsedMs).toBeLessThan(5_000);
  }, 60_000);

  it.each(["held", "dripping"] as const)("cuts a handshake off at the start's own deadline (%s)", async edge => {
    const o = await start(edge, SHUT_OUT_MS, { startupDeadlineMs: 16_000 });
    expect(o.thread).toBeNull();
    expect(o.error).toContain("runner_ingress_unavailable");
    expect(o.elapsedMs).toBeGreaterThanOrEqual(15_900);
    expect(o.elapsedMs).toBeLessThan(18_000);
    expect(o.refusals.at(-1)).toMatchObject({ httpStatus: null, redialInMs: null });
  }, 120_000);

  it("obeys a Retry-After that ends inside the wait's last part", async () => {
    // Asked for 13 s of a 16 s wait, whose last dial would otherwise start at 12 s, still inside the shut-out.
    const o = await start("retry_late", 12_800, { startupDeadlineMs: 16_000 });
    expect(o).toMatchObject({ error: null, thread: "codex-thread-1", launches: 1 });
    expect(o.dials.filter(dial => dial.outcome === "refused")).toHaveLength(1);
    expect(o.dials[1]!.at).toBeGreaterThanOrEqual(12_950);
  }, 60_000);

  it("ends with the shut-out's own error when the last dial is refused too", async () => {
    // Steps of about 2 s and 4 s: the third dial is the one a quarter of the wait before the deadline, and the last.
    const o = await start("rate_limited", SHUT_OUT_MS, { startupDeadlineMs: 4_000 });
    expect(o.thread).toBeNull();
    expect(o.error).toContain("runner_ingress_unavailable");
    expect(o.dials.map(dial => dial.outcome)).toEqual(["refused", "refused", "refused"]);
    // Every refusal is in the run log's report, the one that ended the wait too.
    expect(o.refusals).toHaveLength(o.dials.length);
    expect(o.refusals.at(-1)).toEqual({ httpStatus: 429, refusals: o.dials.length, redialInMs: null });
  }, 60_000);

  it("brings a live run back to the same Runner when the edge asks for a short wait, twice", async () => {
    const o = await start("retry_soon", 3_500, { recoveryGraceMs: 16_000, dropOnceLive: true });
    expect(o).toMatchObject({ error: null, thread: "codex-thread-1", launches: 1, live: { error: null, thread: "codex-thread-1" } });
    expect(o.dials.filter(dial => dial.outcome === "refused").length).toBeGreaterThanOrEqual(1);
  }, 90_000);

  it("brings a live run back to the same Runner when its pass was replaced, with one renewal", async () => {
    const o = await start("starting", 0, { recoveryGraceMs: 12_000, dropOnceLive: true, replacedPass: "renewed" });
    expect(o).toMatchObject({ error: null, thread: "codex-thread-1", launches: 1, renewals: 1, live: { error: null, thread: "codex-thread-1" } });
    expect(o.dials.map(dial => dial.outcome)).toEqual(["not_found", "forwarded"]);
  }, 60_000);

  it("asks for a new pass only once while the port stays closed, and still ends at its deadline", async () => {
    const o = await start("starting", 0, { recoveryGraceMs: 6_000, dropOnceLive: true, replacedPass: "port_closed" });
    expect(o).toMatchObject({ error: null, launches: 1, renewals: 1 });
    expect(o.states).toContain("failed");
    // The dial after the renewal comes at once; the others keep the ordinary, growing waits.
    expect(o.dials.length).toBeGreaterThanOrEqual(3);
    expect(o.dials.length).toBeLessThanOrEqual(8);
    expect(o.dials.every(dial => dial.outcome === "not_found")).toBe(true);
  }, 60_000);

  it("reports a refused dial as reconnecting, so an owner checks whether the Runner is still there", async () => {
    const address = await sandboxAddress("rate_limited", await freePort(), 60_000);
    let exited = false;
    const identity = { runnerInstanceId: "runner", environmentLeaseId: "lease", runId: "run", normalizedSessionId: "session",
      turnId: "turn", itemId: "item" };
    // The provider's own answers for one made-up task: its Runner was launched, then exits after the first refused dial.
    const task = async (operation: { kind: string; provider?: string; configurationId?: string }): Promise<unknown> => {
      if (operation.kind === "check_project_auth") return { kind: "project_auth", taskId: "task", allowed: true,
        provider: operation.provider, configurationId: operation.configurationId };
      if (operation.kind === "prepare") return { kind: "prepared", taskId: "task", launch: { configurationId: "configuration",
        requirementsDigest: `sha256:${"a".repeat(64)}`, provider: { kind: "codex" } } };
      if (operation.kind === "connection") return { kind: "connection", taskId: "task", endpoint: { kind: "authenticated_websocket",
        websocketUrl: address.url("/connect"), generation: "fixture", secretHeaders: [] } };
      if (operation.kind === "status") return exited
        ? { kind: "status", taskId: "task", phase: "failed", exitCode: 137, executionStopped: true, sessionStateAvailable: false }
        : { kind: "status", taskId: "task", phase: "running", executionStopped: false, sessionStateAvailable: false };
      return { kind: "accepted", taskId: "task" };
    };
    const refused: Array<number | null> = [];
    const input = { taskId: "task", projectAuthCheckVersion: 1 as const, task: task as never, projectIds: [], harness: "codex", pollMs: 1 };
    const owner = createPluginRunnerTaskOwner({ ...input,
      onDialRefused: refusal => { refused.push(refusal.httpStatus); exited = true; } });
    await owner.driver.prepareLaunch!({ schema: "paperclip.runner.launch-requirements.v1", identity, provider: "codex", model: "fixture",
      instructions: "Core policy", runtimeContext: null, settings: {}, approvalPolicy: "never", readOnly: false,
      preparedConversation: false, includeCollaborationModeInstructions: false } as never);
    const registration = await owner.registration({} as never, "run");
    void registration.failure.catch(() => undefined);
    try {
      const handle = owner.launcher({ command: "unused", args: [], cwd: "/unused", environment: {}, nativeRunner: { identity,
        ticket: "synthetic-ticket", diagnosticsDirectory: "/controller/private/diagnostics", stateDirectory: "/state",
        runnerVersion: "fixture", runnerDigest: `sha256:${"a".repeat(64)}`, maxOutboxBytes: 262_144, p0ReserveBytes: 65_536,
        lifecyclePolicy: { mode: "per_turn", idleTimeoutMs: null } } } as never);
      const from = Date.now();
      registration.activate();
      let limit: ReturnType<typeof setTimeout> | undefined;
      const seen = await Promise.race([handle.completion, new Promise<null>(done => {
        limit = setTimeout(() => done(null), 12_000); // test-budget:allow-sleep: an upper limit, cleared once the exit is seen.
      })]).finally(() => clearTimeout(limit));
      expect(seen).toMatchObject({ code: 137 });
      expect(Date.now() - from).toBeLessThan(12_000);
      expect(refused[0]).toBe(429);
    } finally {
      await registration.release().catch(() => undefined);
      await address.close();
    }
  }, 60_000);

  it("reports a kept plug-in Runner's refused dial to the run that holds it now", async () => {
    const address = await sandboxAddress("rate_limited", await freePort(), 60_000);
    const identity = { runnerInstanceId: "runner", environmentLeaseId: "lease", runId: "first", normalizedSessionId: "session",
      turnId: "turn", itemId: "item" };
    const task = async (operation: { kind: string }): Promise<unknown> => operation.kind === "connection"
      ? { kind: "connection", taskId: "task", endpoint: { kind: "authenticated_websocket", websocketUrl: address.url("/connect"),
        generation: "fixture", secretHeaders: [] } }
      : operation.kind === "status" ? { kind: "status", taskId: "task", phase: "running", executionStopped: false, sessionStateAvailable: false }
        : operation.kind === "read_state" ? { kind: "state", taskId: "task", state: { schema: "paperclip.runner.durable.state.v1", ...identity, lifecycle: "running" } }
          : { kind: "accepted", taskId: "task" };
    const input = { taskId: "task", task: task as never, projectIds: [], harness: "codex", pollMs: 1, adoptIdentity: identity };
    const heard: string[] = [];
    const owner = createPluginRunnerTaskOwner({ ...input, onDialRefused: () => { heard.push("first run"); } });
    const registration = await owner.registration({ identity } as never, "first");
    void registration.failure.catch(() => undefined);
    try {
      registration.activate();
      owner.rebind({ ...input, onDialRefused: () => { heard.push("second run"); } });
      const refused = (async () => { while (heard.length === 0) await new Promise(done => setTimeout(done, 25)); })();
      await Promise.race([refused, registration.ready()]);
      expect(heard[0]).toBe("second run");
    } finally {
      await registration.release().catch(() => undefined);
      await address.close();
    }
  }, 60_000);

  it("reaches a Runner that listens 300 ms after its launch with at most one wasted dial", async () => {
    const o = await start("starting", 0, { listensAfterMs: 300 });
    expect(o).toMatchObject({ error: null, thread: "codex-thread-1", launches: 1, refusals: [] });
    expect(o.firstDialMs).toBeGreaterThanOrEqual(290);
    expect(o.dials.length).toBeLessThanOrEqual(2);
    expect(o.reachedMs).toBeLessThan(900);
  }, 60_000);

  it("still redials fast while the Runner behind an open edge is only starting", async () => {
    const o = await start("starting", 1_000);
    expect(o).toMatchObject({ error: null, thread: "codex-thread-1", launches: 1, refusals: [] });
    // Never more than one fast step behind the Runner: a 502 says it is starting, not that the edge turned us away.
    const gaps = o.dials.slice(1).map((dial, index) => dial.at - o.dials[index]!.at);
    expect(o.dials.length).toBeGreaterThanOrEqual(3);
    expect(gaps.sort((a, b) => a - b)[Math.floor(gaps.length / 2)]!).toBeLessThan(600);
  }, 60_000);

  it.each([["a quick box", 50], ["a slow box", 1_200]] as const)("never dials a Runner before it listens on %s", async (_name, arrivesAfterMs) => {
    const o = await start("starting", 0, { box: { arrivesAfterMs } });
    expect(o).toMatchObject({ error: null, thread: "codex-thread-1", launches: 1, refusals: [] });
    expect(o.dials.map(dial => dial.outcome)).toEqual(["forwarded"]);
  }, 60_000);

  it("still reaches the Runner when the box never answers the launch command", async () => {
    const o = await start("starting", 0, { box: { arrivesAfterMs: 50, answers: false } });
    expect(o).toMatchObject({ error: null, thread: "codex-thread-1", launches: 1, refusals: [] });
    expect(o.elapsedMs).toBeLessThan(10_000);
  }, 60_000);

  it("dials about 2 s after the launch when the box can't say whether the Runner listens", async () => {
    const box: Box = { arrivesAfterMs: 50, cannotSay: true };
    const o = await start("starting", 0, { box });
    expect(o).toMatchObject({ error: null, thread: "codex-thread-1", launches: 1, refusals: [] });
    expect(o.dials.map(dial => dial.outcome)).toEqual(["forwarded"]);
    expect(box.launchMs!).toBeGreaterThanOrEqual(1_900);
    expect(box.launchMs!).toBeLessThan(4_500);
  }, 60_000);
});
