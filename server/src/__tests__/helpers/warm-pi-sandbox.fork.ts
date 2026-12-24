import { execFileSync, spawn } from "node:child_process";
import { createHash } from "node:crypto";
import { chmod, cp, mkdir, readFile, readdir, stat, writeFile } from "node:fs/promises";
import https from "node:https";
import { createServer } from "node:net";
import { dirname, join } from "node:path";
import { getCACertificates, setDefaultCACertificates } from "node:tls";
import type { CommandManagedRuntimeRunner } from "@paperclipai/adapter-utils/command-managed-runtime";
import { sha256DirectoryTreeStreamed, sha256FileStreamed } from "../../services/native-runtime/off-loop-file-work.js";
import { canonicalProviderPackJson } from "../../services/native-runtime/remote-provider-pack-verification.js";
import { PROVIDER_PACK_COMPATIBILITY } from "../../vendor/paperclip-runner/index.js";
import { createRunnerTestTlsTunnel } from "./docker-command-runner.js";
import { fakeCodexAppServer } from "./native-restart.js";

// Fork. A local stand-in for a sandbox with a warm Pi session: the real Runner daemon, reached over TLS.
export const hash = (value: string) => createHash("sha256").update(value).digest("hex");

// The Runner speaks the app-server protocol to the Pi facade. Only that external process is a fixture.
export async function installProvider(pack: string, workspace: string, history: string, mapped: boolean, turnOption: string) {
  const nodePath = "node_modules/node/bin/node", lock = "pnpm-lock.yaml";
  await mkdir(join(pack, "dist/cli"), { recursive: true });
  await mkdir(dirname(join(pack, nodePath)), { recursive: true });
  await cp(process.execPath, join(pack, nodePath));
  await writeFile(join(pack, lock), "test\n");
  await writeFile(join(pack, "dist/cli/pi-rpc-command.sh"),
    `#!/bin/sh\nset -eu\nmkdir -p '${dirname(history)}'\nprintf '%s\\n' '{"turn":1}' > '${history}'\n` +
    `cd '${dirname(history)}'\nmkdir -p empty\nchmod 600 session.jsonl\nln -sf session.jsonl latest\ncd - >/dev/null\n` +
    (mapped ? `chmod 755 '${dirname(history)}/empty'\nprintf 'fixture' > '${dirname(history)}/notes'\nchmod 644 '${dirname(history)}/notes'\n` : "") +
    `exec '${fakeCodexAppServer}' --state-file '${workspace}/provider.json' --terminal-result-file '${workspace}/result.json' --durable-turn-ids${turnOption}\n`, { mode: 0o755 });
  const artifact = async (path: string) => ({ path, sha256: await sha256FileStreamed(join(pack, path)) });
  const distDigest = await sha256DirectoryTreeStreamed(join(pack, "dist"), path => new Error(path));
  const dist = { path: "dist", sha256: distDigest };
  const payload = { target: { platform: process.platform, architecture: process.arch }, runnerSourceRevision: "0".repeat(40),
    pins: { nodeMinimum: "24.11.0" }, compatibility: { pi_rpc: PROVIDER_PACK_COMPATIBILITY.pi_rpc },
    pi_rpc: { runtime: dist, resources: dist }, distDigest,
    artifacts: { nodeCommand: await artifact(nodePath), productionLock: await artifact(lock) } };
  await writeFile(join(pack, "provider-pack.json"), JSON.stringify({ schema: "paperclip-runner/remote-provider-pack/v1",
    payload, digest: `sha256:${hash(canonicalProviderPackJson(payload))}` }));
}

export async function ingress(root: string, port: number) {
  const key = join(root, "test.key"), cert = join(root, "test.crt");
  execFileSync("openssl", ["req", "-x509", "-newkey", "rsa:2048", "-nodes", "-keyout", key, "-out", cert,
    "-days", "1", "-subj", "/CN=localhost", "-addext", "subjectAltName=IP:127.0.0.1,DNS:localhost"], { stdio: "ignore" });
  const probe = createServer();
  await new Promise<void>((resolve, reject) => probe.once("error", reject).listen(port, "127.0.0.1", resolve));
  const address = probe.address();
  if (!address || typeof address === "string") throw new Error("No runner port");
  const tunnel = await createRunnerTestTlsTunnel({ key, cert, port: address.port });
  await new Promise<void>(resolve => probe.close(() => resolve()));
  const previous = getCACertificates("default"), agent = https.globalAgent;
  const ca = [...previous, await readFile(cert, "utf8")];
  setDefaultCACertificates(ca);
  https.globalAgent = new https.Agent({ ca });
  return { runnerPort: address.port, url: `wss://127.0.0.1:${tunnel.port}`, async close() {
    https.globalAgent.destroy(); https.globalAgent = agent; setDefaultCACertificates(previous);
    await tunnel.close();
  } };
}

/** The Runner seals its runtime-context directories. Boat maps every mode to 0700, and the fixture cleanup needs it too. */
export async function unseal(root: string) {
  for (const item of await readdir(root, { recursive: true, withFileTypes: true })) {
    if (item.isDirectory()) await chmod(join(item.parentPath, item.name), 0o700);
  }
}

export async function treeBytes(root: string) {
  let bytes = 0;
  for (const file of await readdir(root, { recursive: true, withFileTypes: true })) {
    if (file.isFile()) bytes += (await stat(join(file.parentPath, file.name))).size;
  }
  return bytes;
}

export function sandbox(runnerPort: number, refuseChecksum: boolean, applyFileMode: boolean, gone: () => boolean,
  copied: (target: string) => Promise<void>, reserve: (source: string) => Promise<void>): CommandManagedRuntimeRunner {
  const sync: NonNullable<CommandManagedRuntimeRunner["syncOut"]> = async operations => {
    const results = [];
    for (const { operationId, files } of operations) {
      let bytesTransferred = 0;
      for (const file of files) {
        if (operationId.startsWith("runner-checkpoint-dir-")) await reserve(file.sourcePath);
        await mkdir(dirname(file.targetPath), { recursive: true });
        // The Runner replaces its journal through a short-lived temporary file, which can be gone when the copy gets to it.
        await cp(file.sourcePath, file.targetPath, { recursive: file.kind === "directory", verbatimSymlinks: true,
          filter: path => !/\/\.runner-state\.json\.\d+\.\d+\.tmp$/u.test(path) });
        if (file.mode) await chmod(file.targetPath, file.mode);
        if (file.kind === "file") bytesTransferred += (await stat(file.targetPath)).size;
        if (file.kind === "directory" && operationId.startsWith("runner-checkpoint-dir-")) {
          // Boat applies the requested mapping mode to every regular file, not just the root.
          if (applyFileMode && file.mode !== undefined) {
            for (const entry of await readdir(file.targetPath, { withFileTypes: true, recursive: true })) {
              if (entry.isFile()) await chmod(join(entry.parentPath, entry.name), file.mode);
            }
          }
          await copied(file.targetPath);
        }
      }
      results.push({ operationId, filesTransferred: files.length, bytesTransferred });
    }
    return { operations: results };
  };
  return { syncIn: sync, syncOut: sync, async execute({ command, args = [], cwd, env, stdin, timeoutMs }) {
    const startedAt = new Date().toISOString();
    if (gone()) throw new Error("sandbox is not running");
    if (refuseChecksum && args[2] === "paperclip-handover-checksum") throw new Error("checksum command unavailable");
    // Each sandbox has its own ingress port. Give this local one an unused loopback port.
    if (args[2] === "paperclip-runner-launch") args = args.map((value, i) => args[i - 1] === "--listen-port" ? String(runnerPort) : value);
    const child = spawn(command, args, { cwd, env: { ...process.env, ...env }, stdio: ["pipe", "pipe", "pipe"] });
    let stdout = "", stderr = "", timedOut = false;
    child.stdout.setEncoding("utf8").on("data", chunk => { stdout += chunk; });
    child.stderr.setEncoding("utf8").on("data", chunk => { stderr += chunk; });
    child.stdin.on("error", () => undefined);
    child.stdin.end(stdin);
    const timer = setTimeout(() => { timedOut = true; child.kill("SIGKILL"); }, timeoutMs ?? 30_000);
    try {
      return await new Promise<Awaited<ReturnType<CommandManagedRuntimeRunner["execute"]>>>((resolve, reject) => {
        child.once("error", reject);
        child.once("close", (exitCode, signal) => resolve({ exitCode, signal, stdout, stderr, timedOut, startedAt, pid: child.pid ?? null }));
      });
    } finally { clearTimeout(timer); }
  } };
}
