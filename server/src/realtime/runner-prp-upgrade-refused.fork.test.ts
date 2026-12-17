import { execFileSync } from "node:child_process";
import { createServer, type Server } from "node:https";
import { mkdtemp, readFile } from "node:fs/promises";
import { tmpdir } from "node:os";
import { join } from "node:path";
import tls from "node:tls";
import { createServer as createNetServer } from "node:net";
import type { Duplex } from "node:stream";
import { afterAll, beforeAll, describe, expect, it, vi } from "vitest";
import type { RunnerIngressEndpoint } from "@paperclipai/adapter-utils/runner-connectivity";
import { logger } from "../middleware/logger.js";
import { connectRunnerPrpIngress } from "./runner-prp-outbound.js";

// A real TLS server that answers every WebSocket upgrade as the Runner's listener does for a path it does not listen on: 400 Bad Request. The authority is never reached (no upgrade ever opens).
const PATH = "/api/runner/v1/connect/run-listened-on-elsewhere";
let server: Server;
let port = 0;
let upgrades = 0;
const sockets = new Set<Duplex>();

beforeAll(async () => {
  const directory = await mkdtemp(join(tmpdir(), "upgrade-refused-cert-"));
  execFileSync("openssl", ["req", "-x509", "-newkey", "ec", "-pkeyopt", "ec_paramgen_curve:prime256v1", "-nodes", "-keyout", join(directory, "key.pem"), "-out", join(directory, "cert.pem"),
    "-days", "1", "-subj", "/CN=127.0.0.1", "-addext", "subjectAltName=IP:127.0.0.1"], { stdio: "ignore" });
  const cert = await readFile(join(directory, "cert.pem"));
  tls.setDefaultCACertificates([...tls.getCACertificates("default"), cert.toString("utf8")]);
  server = createServer({ key: await readFile(join(directory, "key.pem")), cert });
  server.on("upgrade", (_request, socket) => {
    upgrades += 1;
    socket.end("HTTP/1.1 400 Bad Request\r\nContent-Length: 0\r\nConnection: close\r\n\r\n");
  });
  server.on("connection", socket => { sockets.add(socket); socket.on("close", () => sockets.delete(socket)); });
  await new Promise<void>(done => server.listen(0, "127.0.0.1", done));
  port = (server.address() as { port: number }).port;
});
afterAll(async () => { for (const socket of sockets) socket.destroy(); await new Promise<void>(done => server.close(() => done())); });

describe("a runner ingress that refuses the WebSocket upgrade", () => {
  const endpointFor = (pathname: string): RunnerIngressEndpoint => {
    const endpoint = { kind: "authenticated_websocket", websocketUrl: `wss://127.0.0.1:${port}${pathname}`,
      secretHeaders: [Object.freeze({ name: "x-box-token", value: "credential-value-that-must-not-appear", toJSON: () => ({ name: "x-box-token", value: "[REDACTED]" as const }) })],
      generation: "g1", refresh: async () => endpoint, close: async () => undefined } as unknown as RunnerIngressEndpoint;
    return endpoint;
  };
  const dial = async (pathname: string, expectedPath: string | undefined) => {
    const warn = vi.spyOn(logger, "warn").mockImplementation((() => undefined) as never);
    const rejections: Array<{ statusCode: number; route: string }> = [];
    const states: string[] = [];
    try {
      const handle = connectRunnerPrpIngress({ authority: {} as never, endpoint: endpointFor(pathname), ...(expectedPath ? { expectedPath } : {}), startupDeadlineMs: 1_500, random: () => 0.5,
        onStateChange: (state, code) => states.push(`${state}${code ? `:${code}` : ""}`), onUpgradeRejected: rejection => rejections.push(rejection) });
      await expect(handle.ready).rejects.toMatchObject({ code: "runner_ingress_unavailable" });
      await handle.close();
      return { rejections, states, lines: warn.mock.calls.filter(call => String(call[1]).includes("refused the WebSocket upgrade")) };
    } finally { warn.mockRestore(); }
  };

  it("names the status and whether the dialed path was the one the server built, ONCE per distinct status however many redials it takes, and never the host, a path, a query or a credential", async () => {
    upgrades = 0;
    const { rejections, states, lines } = await dial(PATH, PATH);
    expect(upgrades, "the listener was dialed many times").toBeGreaterThan(3);
    expect(rejections).toEqual([{ statusCode: 400, route: "expected" }]);
    expect(lines).toHaveLength(1);
    expect(lines[0]![0]).toMatchObject({ statusCode: 400, route: "expected" });
    expect(JSON.stringify(lines[0])).not.toMatch(/127\.0\.0\.1|credential-value|x-box-token|api\/runner/);
    expect(states).toContain("failed:runner_ingress_unavailable");
  }, 30_000);

  it("never logs a provider-supplied path: a bearer inside the path reaches neither the server log nor the callback (the run log's source), only 'other'", async () => {
    const PRIVATE = "/preview/private-bearer-0f3a9c/runner";
    const { rejections, lines } = await dial(PRIVATE, PATH);
    expect(rejections).toEqual([{ statusCode: 400, route: "other" }]);
    expect(lines).toHaveLength(1);
    expect(lines[0]![0]).toMatchObject({ statusCode: 400, route: "other" });
    expect(JSON.stringify([rejections, lines])).not.toMatch(/private-bearer|preview|runner"/);
  }, 30_000);

  it("without the expected path to compare with, it says 'other' (never the path)", async () => {
    const { rejections } = await dial(PATH, undefined);
    expect(rejections).toEqual([{ statusCode: 400, route: "other" }]);
  }, 30_000);

  it("reports nothing for a dial that never got an HTTP answer (a refused connection is not a refused upgrade, and there is no status 0)", async () => {
    const closed = createNetServer();
    await new Promise<void>(done => closed.listen(0, "127.0.0.1", done));
    const closedPort = (closed.address() as { port: number }).port;
    await new Promise<void>(done => closed.close(() => done()));
    const endpoint = { kind: "authenticated_websocket", websocketUrl: `wss://127.0.0.1:${closedPort}${PATH}`, secretHeaders: [], generation: "g1", refresh: async () => endpoint,
      close: async () => undefined } as unknown as RunnerIngressEndpoint;
    const warn = vi.spyOn(logger, "warn").mockImplementation((() => undefined) as never);
    const rejections: unknown[] = [];
    try {
      const handle = connectRunnerPrpIngress({ authority: {} as never, endpoint, expectedPath: PATH, startupDeadlineMs: 800, random: () => 0.5, onUpgradeRejected: rejection => rejections.push(rejection) });
      await expect(handle.ready).rejects.toMatchObject({ code: "runner_ingress_unavailable" });
      await handle.close();
      expect(rejections).toEqual([]);
      expect(warn.mock.calls.filter(call => String(call[1]).includes("refused the WebSocket upgrade"))).toEqual([]);
    } finally { warn.mockRestore(); }
  }, 30_000);
});
