import { randomUUID } from "node:crypto";
import { once } from "node:events";
import { execFileSync } from "node:child_process";
import https from "node:https";
import { getCACertificates, setDefaultCACertificates } from "node:tls";
import { mkdtemp, readFile, rm } from "node:fs/promises";
import { createServer } from "node:http";
import { connect, type AddressInfo } from "node:net";
import { tmpdir } from "node:os";
import { join } from "node:path";
import type { Duplex } from "node:stream";
import { describe, expect, it } from "vitest";
import type { RunnerIngressEndpoint } from "@paperclipai/adapter-utils/runner-connectivity";
import { createCapabilityRunnerdCodexTransport } from "@paperclipai/paperclip-runner/live";
import { defaultCapabilityRunnerdBinary } from "../../vendor/paperclip-runner/index.js";
import { fakeCodexAppServer, stopOwnedProcessGroup } from "../../__tests__/helpers/native-restart-fixture.js";
import { createNativeRunnerExecutionDriver } from "./native-runner-execution-driver.js";

async function connection(refused: boolean) {
  const root = await mkdtemp(join(tmpdir(), "runner-loss-"));
  const runId = randomUUID();
  const probe = createServer().listen(0, "127.0.0.1");
  await once(probe, "listening");
  const port = (probe.address() as AddressInfo).port;
  await new Promise<void>(resolve => probe.close(() => resolve()));
  const sockets = new Set<Duplex>();
  const key = join(root, "edge.key"), cert = join(root, "edge.crt");
  execFileSync("openssl", ["req", "-x509", "-newkey", "rsa:2048", "-nodes", "-keyout", key, "-out", cert,
    "-days", "1", "-subj", "/CN=localhost", "-addext", "subjectAltName=IP:127.0.0.1"], { stdio: "ignore" });
  const certificate = await readFile(cert, "utf8");
  const previous = getCACertificates("default"), agent = https.globalAgent;
  setDefaultCACertificates([...previous, certificate]);
  https.globalAgent = new https.Agent({ ca: [...previous, certificate] });
  const edge = https.createServer({ key: await readFile(key), cert: certificate });
  edge.on("upgrade", (request, socket, head) => {
    if (refused) {
      socket.end("HTTP/1.1 429 Too Many Requests\r\nRetry-After: 600\r\nConnection: close\r\nContent-Length: 0\r\n\r\n");
      return;
    }
    const runner = connect(port, "127.0.0.1");
    for (const peer of [socket, runner]) {
      sockets.add(peer);
      peer.on("error", () => peer.destroy());
      peer.on("close", () => { sockets.delete(peer); socket.destroy(); runner.destroy(); });
    }
    runner.write(`GET ${request.url} HTTP/1.1\r\n`);
    for (let i = 0; i < request.rawHeaders.length; i += 2) runner.write(`${request.rawHeaders[i]}: ${request.rawHeaders[i + 1]}\r\n`);
    runner.write("\r\n");
    runner.write(head);
    socket.pipe(runner).pipe(socket);
  });
  edge.listen(0, "127.0.0.1");
  await once(edge, "listening");
  const endpoint: RunnerIngressEndpoint = {
    kind: "authenticated_websocket", secretHeaders: [], generation: "1",
    websocketUrl: `wss://127.0.0.1:${(edge.address() as AddressInfo).port}/api/runner/v1/connect/${runId}`,
    refresh: async () => endpoint, close: async () => {},
  };
  let started!: () => void;
  const driver = createNativeRunnerExecutionDriver({
    target: { kind: "remote", transport: "sandbox", remoteCwd: root, leaseId: "lease",
      effectiveCapabilities: {
        reusableLeases: false, nativeSyncIn: false, nativeSyncOut: false, persistentProcessSessions: false,
        independentControlCommands: false, incrementalSessionOutput: false, concurrentSyncOperations: false,
        duplexCommandStream: false, runnerWebSocketIngress: true,
      },
      getRunnerIngressEndpoint: async () => endpoint },
    binding: { companyId: "company", issueId: "issue", agentId: "agent", runId }, runnerIngressAuthorized: true,
    prepareRemote: async () => {}, processStarted: new Promise<void>(resolve => { started = resolve; }),
  });
  const heard: string[] = [];
  const { transport, evidence } = createCapabilityRunnerdCodexTransport({
    runnerBinary: defaultCapabilityRunnerdBinary(), codexCommand: fakeCodexAppServer, codexArgs: ["--state-file", join(root, "provider.json")],
    stateDirectory: root, lifecyclePolicy: { mode: "warm", idleTimeoutMs: 600_000 },
    prpIdentity: { runnerInstanceId: randomUUID(), environmentLeaseId: "lease", runId,
      normalizedSessionId: randomUUID(), turnId: "turn-1", itemId: "item-1" },
    controlPlaneRegistration: async authority => {
      const registration = await driver.controlPlaneRegistration!(authority);
      return {
        ...registration,
        connection: { mode: "listen", listenAddress: "127.0.0.1", listenPort: port, listenPath: new URL(endpoint.websocketUrl).pathname },
        activate: async () => {
          await registration.activate!();
          void registration.failure?.catch((error: Error) => heard.push(error.message));
          started();
        },
      };
    },
  });
  const disconnect = () => { refused = true; for (const socket of sockets) socket.destroy(); };
  return {
    heard, disconnect, start: () => transport.request("thread/start", { cwd: root }),
    close: async () => {
      disconnect();
      https.globalAgent.destroy();
      https.globalAgent = agent;
      setDefaultCACertificates(previous);
      await transport.close().catch(() => undefined);
      await stopOwnedProcessGroup(evidence().runnerPid, root);
      await new Promise<void>(resolve => edge.close(() => resolve()));
      await rm(root, { recursive: true, force: true });
    },
  };
}

const reason = "runner_ingress_unavailable: Runner ingress connection failed.";
describe("the connection to a sandbox's Runner", () => {
  it("tells the turn when it is lost for good after the Runner had signed in", async () => {
    const t = await connection(false);
    try {
      await t.start();
      expect(t.heard).toEqual([]);
      t.disconnect();
      await expect.poll(() => t.heard).toEqual([reason]);
    } finally { await t.close(); }
  });

  it("reports a Runner that never signed in only as a start that failed", async () => {
    const t = await connection(true);
    try {
      await expect(t.start()).rejects.toThrow(reason);
      expect(t.heard).toEqual([]);
    } finally { await t.close(); }
  });
});
