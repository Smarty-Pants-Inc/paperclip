import { spawn, spawnSync, type ChildProcess } from "node:child_process";
import { randomUUID } from "node:crypto";
import { cp, mkdir, mkdtemp, readFile, rename, rm, symlink, writeFile } from "node:fs/promises";
import { connect, createServer, type Server } from "node:net";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { createInterface } from "node:readline";
import { fileURLToPath } from "node:url";
import { afterAll, beforeAll, describe, expect, it } from "vitest";

// The host broker as its own process: its real socket, the kernel's word on who is calling, its real registry file.
// Only the Tailscale program is a stand-in; it keeps its table in a file.
// Changing one of these runs this file on a pull request (scripts/ci/near-suites.mjs reads the paths):
// "../../../packages/tailscale-https-broker/src/authorization.ts"
// "../../../packages/tailscale-https-broker/src/broker-core.ts"
// "../../../packages/tailscale-https-broker/src/main.ts"
const packageRoot = fileURLToPath(new URL("../../../packages/tailscale-https-broker", import.meta.url));
const tsx = fileURLToPath(new URL("../../node_modules/tsx/dist/loader.mjs", import.meta.url));
const FAKE_TAILSCALE = `
import { readFileSync, writeFileSync } from "node:fs";
const [file, command, first, second] = process.argv.slice(2);
const ports = JSON.parse(readFileSync(file, "utf8"));
if (command !== "serve") process.exit(2);
if (first === "status") {
  const TCP = {}, Web = {};
  for (const [port, Proxy] of Object.entries(ports)) { TCP[port] = { HTTPS: true }; Web["host.example.ts.net:" + port] = { Handlers: { "/": { Proxy } } }; }
  process.stdout.write(JSON.stringify({ TCP, Web }));
} else if (first === "--bg") {
  const port = second.replace("--https=", ""); ports[port] = "http://127.0.0.1:" + port; writeFileSync(file, JSON.stringify(ports));
} else if (second === "off") { delete ports[first.replace("--https=", "")]; writeFileSync(file, JSON.stringify(ports)); } else process.exit(2);
`;

type Answer = Record<string, unknown> & { ok: boolean; handle: string; code: string };

describe.skipIf(process.platform !== "linux")("who may end a lease of the HTTPS broker", () => {
  const children: ChildProcess[] = [];
  const listeners: Server[] = [];
  let root: string;
  let table: string;
  let port: number;

  /** A broker that serves the given account. */
  async function broker(name: string, serviceUid: number) {
    const home = join(root, name);
    await mkdir(home, { mode: 0o700 });
    const socketPath = join(home, "broker.sock"), registryPath = join(home, "registry.json");
    const child = spawn(process.execPath, ["--import", tsx, join(root, "broker/src/main.ts")], { stdio: ["ignore", "ignore", "pipe"], env: {
      PATH: process.env.PATH, HOME: home, BROKER_SOCKET_PATH: socketPath, BROKER_REGISTRY_PATH: registryPath, BROKER_AUDIT_PATH: join(home, "audit.log"),
      BROKER_TAILSCALE_BIN: join(root, "tailscale"), BROKER_NODE_IDENTITY: "test-node", BROKER_SERVICE_UID: String(serviceUid),
      BROKER_SERVICE_GID: String(process.getgid!()), BROKER_RUNTIME_UID: String(process.getuid!()) } });
    children.push(child);
    await new Promise<void>((resolve, reject) => {
      const lines: string[] = [];
      createInterface({ input: child.stderr! }).on("line", (line) => { lines.push(line); if (line.includes("listening on")) resolve(); });
      child.once("exit", () => reject(new Error(`The broker did not start:\n${lines.join("\n")}`)));
    });
    const ask = (request: Record<string, unknown>) => new Promise<Answer>((resolve, reject) => {
      const body = Buffer.from(JSON.stringify({ v: 1, requestId: randomUUID(), ...request }));
      const length = Buffer.alloc(4);
      length.writeUInt32BE(body.length);
      const chunks: Buffer[] = [];
      const socket = connect(socketPath, () => socket.write(Buffer.concat([length, body])));
      socket.on("data", chunk => chunks.push(chunk)).on("error", reject)
        .on("end", () => resolve(JSON.parse(Buffer.concat(chunks).subarray(4).toString("utf8")) as Answer));
    });
    return { ask, registryPath };
  }
  const published = async () => Object.keys(JSON.parse(await readFile(table, "utf8")) as object).map(Number).sort((a, b) => a - b);

  beforeAll(async () => {
    root = await mkdtemp(join(tmpdir(), "https-broker-"));
    // The reader of a caller's identity is a small C addon; it's built beside a copy of the sources.
    await cp(packageRoot, join(root, "broker"), { recursive: true, filter: source => !/\/(?:node_modules|dist)$/.test(source) });
    await symlink(join(packageRoot, "node_modules"), join(root, "broker/node_modules"));
    const built = spawnSync(process.execPath, [join(root, "broker/scripts/build-native.mjs")], { encoding: "utf8" });
    expect(built.status, built.stderr).toBe(0);
    await rename(join(root, "broker/dist/peercred-native.node"), join(root, "broker/src/peercred-native.node"));
    table = join(root, "table.json");
    await writeFile(table, JSON.stringify({ 443: "http://127.0.0.1:3100" }));
    await writeFile(join(root, "tailscale.mjs"), FAKE_TAILSCALE);
    await writeFile(join(root, "tailscale"), `#!/bin/sh\nexec '${process.execPath}' '${join(root, "tailscale.mjs")}' '${table}' "$@"\n`, { mode: 0o755 });
    // Two free neighbors in the broker's own range.
    for (port = 42_100; listeners.length < 2; port += 1) {
      const listener = createServer();
      const free = await new Promise<boolean>(resolve => listener.once("error", () => resolve(false)).listen(port, "127.0.0.1", () => resolve(true)));
      if (free) listeners.push(listener);
      else for (const taken of listeners.splice(0)) taken.close();
    }
    port -= 2;
  }, 60_000);
  afterAll(async () => {
    for (const child of children) {
      if (child.exitCode !== null) continue;
      const gone = new Promise(resolve => child.once("exit", resolve));
      child.kill("SIGTERM");
      await gone;
    }
    for (const listener of listeners) listener.close();
    await rm(root, { recursive: true, force: true });
  });

  it("lets nobody but the owner take an address away", async () => {
    const { ask, registryPath } = await broker("ours", process.getuid!());
    const mine = randomUUID(), other = randomUUID();
    const lease = async (runtimeId: string, at: number) => {
      const reserved = await ask({ op: "reserve", runtimeId, listeners: [{ purpose: "app", port: at }] });
      expect(reserved).toMatchObject({ ok: true });
      expect(await ask({ op: "expose", runtimeId, handle: reserved.handle })).toMatchObject({ ok: true });
      return reserved.handle;
    };
    const handle = await lease(mine, port), otherHandle = await lease(other, port + 1);
    expect(await published()).toEqual([443, port, port + 1]);
    expect(JSON.stringify(await ask({ op: "list" }))).not.toContain(handle);

    expect(await ask({ op: "remove", runtimeId: other, handle })).toMatchObject({ ok: false, code: "listener_ownership_mismatch" });
    expect(await ask({ op: "remove", runtimeId: other, handle: "guessed-handle-00000000" })).toMatchObject({ ok: false, code: "invalid_handle" });
    expect(await published()).toEqual([443, port, port + 1]);

    expect(await ask({ op: "remove", runtimeId: mine, handle })).toMatchObject({ ok: true });
    expect(await ask({ op: "remove", runtimeId: mine, handle })).toMatchObject({ ok: false, code: "invalid_handle" });
    expect(await published()).toEqual([443, port + 1]);

    // The same lease, made by another account of this computer.
    const registry = JSON.parse(await readFile(registryPath, "utf8")) as { leases: { peerUid: number }[] };
    registry.leases[0]!.peerUid += 1;
    await writeFile(registryPath, JSON.stringify(registry), { mode: 0o600 });
    expect(await ask({ op: "remove", runtimeId: other, handle: otherHandle })).toMatchObject({ ok: false, code: "listener_ownership_mismatch" });
    expect(await published()).toEqual([443, port + 1]);
  }, 60_000);

  it("refuses every request of an account it doesn't serve", async () => {
    const { ask } = await broker("theirs", process.getuid!() + 1);
    const before = await published();
    for (const request of [{ op: "list" }, { op: "reserve", runtimeId: randomUUID(), listeners: [{ purpose: "app", port: port + 2 }] },
      { op: "remove", runtimeId: randomUUID(), handle: "guessed-handle-00000000" }])
      expect(await ask(request)).toMatchObject({ ok: false, code: "unauthorized_peer" });
    expect(await published()).toEqual(before);
  }, 60_000);
});
