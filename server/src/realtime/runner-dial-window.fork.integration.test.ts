// Fork: a sandbox provider's edge can shut out every new connection from this server for about 65 s at a time. These
// cases put a made-up sandbox address in front of a real local Runner: a TLS edge that turns dials away for a whole
// shut-out and then forwards them. The real transport launches the Runner, and the real ingress loop dials it, on the
// real clock. The start must reach that same Runner on its first attempt, without hammering the edge.
import { execFileSync } from "node:child_process";
import { randomUUID } from "node:crypto";
import { existsSync } from "node:fs";
import { mkdtemp, readFile, rm } from "node:fs/promises";
import https from "node:https";
import { connect, createServer, type AddressInfo, type Socket } from "node:net";
import { tmpdir } from "node:os";
import { join, resolve } from "node:path";
import { getCACertificates, setDefaultCACertificates } from "node:tls";
import { afterAll, beforeAll, describe, expect, it } from "vitest";
import { createCapabilityRunnerdCodexTransport } from "@paperclipai/paperclip-runner/live";
import { connectRunnerPrpIngress, type RunnerPrpOutboundHandle } from "./runner-prp-outbound.js";

const debugDir = resolve(import.meta.dirname, "../../../packages/paperclip-runner/runner/target/debug");
const runnerBinary = join(debugDir, "paperclip-runnerd"), fakeCodex = join(debugDir, "fake-codex-app-server");
const SHUT_OUT_MS = 65_000;

type Edge = "rate_limited" | "retry_after" | "held" | "starting";
type Dial = { at: number; outcome: "refused" | "held" | "forwarded" | "not_listening" };

describe.skipIf(!existsSync(runnerBinary) || !existsSync(fakeCodex))("runner dial through a provider shut-out", () => {
  let scratch: string, key: Buffer, cert: Buffer, oldCAs: string[] = [], oldAgent = https.globalAgent;
  beforeAll(async () => {
    scratch = await mkdtemp(join(tmpdir(), "dial-window-"));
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

  /** The sandbox's public address: it shuts out for `shutOutMs` from the first dial, then forwards to the Runner's port,
   * and answers 502 while nothing listens there yet. */
  async function sandboxAddress(edge: Edge, runnerPort: number, shutOutMs: number) {
    const dials: Dial[] = [], sockets = new Set<Socket>();
    let openedAt: number | null = null;
    const server = https.createServer({ key, cert });
    server.on("connection", socket => { sockets.add(socket); socket.once("close", () => sockets.delete(socket)); });
    server.on("upgrade", (request, socket, head) => {
      const at = Date.now();
      openedAt ??= at + shutOutMs;
      socket.on("error", () => undefined);
      if (at < openedAt) {
        dials.push({ at, outcome: edge === "held" ? "held" : "refused" });
        if (edge === "held") return;
        const status = edge === "starting" ? "502 Bad Gateway" : "429 Too Many Requests";
        socket.end(`HTTP/1.1 ${status}\r\n${edge === "retry_after" ? "Retry-After: 7\r\n" : ""}Connection: close\r\nContent-Length: 0\r\n\r\n`);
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
      close: async () => {
        for (const socket of sockets) socket.destroy();
        await new Promise<void>(done => server.close(() => done()));
      } };
  }

  function alive(pid: number): boolean {
    try { process.kill(pid, 0); return true; } catch { return false; }
  }

  async function start(edge: Edge, shutOutMs: number, stopAfterMs?: number) {
    const stateDirectory = await mkdtemp(join(scratch, "runner-"));
    const runnerPort = await freePort();
    const address = await sandboxAddress(edge, runnerPort, shutOutMs);
    const refusals: Array<{ httpStatus: number | null; refusals: number; redialInMs: number }> = [];
    let outbound: RunnerPrpOutboundHandle | null = null, launches = 0;
    // The Runner listens only on its own run's path, as the product's endpoint names it.
    const runId = randomUUID(), listenPath = `/api/runner/v1/connect/${runId}`;
    const endpoint = { kind: "authenticated_websocket" as const, websocketUrl: address.url(listenPath), secretHeaders: [],
      generation: "generation-1", refresh: async () => endpoint, close: async () => undefined };
    const { transport, evidence } = createCapabilityRunnerdCodexTransport({
      runnerBinary, codexCommand: fakeCodex, codexArgs: ["--state-file", join(stateDirectory, "fake-codex-state.json")],
      stateDirectory, lifecyclePolicy: { mode: "warm", idleTimeoutMs: 600_000 },
      prpIdentity: { runnerInstanceId: `runner-${randomUUID()}`, environmentLeaseId: "lease-1", runId,
        normalizedSessionId: `session-${randomUUID()}`, turnId: "turn-1", itemId: "item-1" },
      controlPlaneRegistration: async authority => {
        launches += 1;
        return {
          connection: { mode: "listen" as const, listenAddress: "127.0.0.1" as const, listenPort: runnerPort, listenPath },
          activate: () => {
            outbound = connectRunnerPrpIngress({ authority, endpoint, onDialRefused: refusal => { refusals.push(refusal); } });
          },
          ready: async () => { await outbound!.ready; },
          get failure() { return outbound?.failure; },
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
    await stopped;
    const runnerPid = evidence().runnerPid;
    // After a stop, one whole longest redial step must pass without another dial.
    if (stopAfterMs !== undefined) await new Promise(done => setTimeout(done, 10_500));
    const dialsAfterStop = address.dials.length - dialsAtStop, runnerAlive = runnerPid !== null && alive(runnerPid);
    await transport.close().catch(() => undefined);
    await address.close();
    if (runnerPid) try { process.kill(runnerPid, "SIGKILL"); } catch { /* It already exited. */ }
    const first = address.dials[0]?.at ?? startedAt;
    return { ...outcome, elapsedMs, stopMs, dialsAfterStop, runnerAlive, launches, refusals, dials: address.dials.map(dial => ({ ...dial, at: dial.at - first })) };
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
    const o = await start(edge, SHUT_OUT_MS, 9_000);
    expect(o.thread).toBeNull();
    expect(o.error).not.toBeNull();
    // The transport waits up to 10 s for a suspend receipt, as before; the shut-out must not add to that.
    expect(o.stopMs!).toBeLessThan(13_000);
    expect(o).toMatchObject({ launches: 1, dialsAfterStop: 0, runnerAlive: false });
  }, 60_000);

  it("still redials fast while the Runner behind an open edge is only starting", async () => {
    const o = await start("starting", 1_000);
    expect(o).toMatchObject({ error: null, thread: "codex-thread-1", launches: 1, refusals: [] });
    // Never more than one fast step behind the Runner: a 502 says it is starting, not that the edge turned us away.
    const gaps = o.dials.slice(1).map((dial, index) => dial.at - o.dials[index]!.at);
    expect(o.dials.length).toBeGreaterThanOrEqual(3);
    expect(gaps.sort((a, b) => a - b)[Math.floor(gaps.length / 2)]!).toBeLessThan(600);
  }, 60_000);
});
