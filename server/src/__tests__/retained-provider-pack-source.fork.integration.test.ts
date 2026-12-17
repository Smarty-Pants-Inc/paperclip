// Fork: a kept session admitted on pack P resumes on a fresh box after the server's environment map moved to pack Q.
// The server's own pack is Q, and P was built from a fork revision the public registry never published (HTTP 404).
// The server's digest-keyed pack store (PAPERCLIP_RUNNER_PROVIDER_PACK_STORE) still holds P: it is sourced from there
// through the real uploader, with real pack files, real archives and real symlinks, and with no registry read.
// The registry is a local HTTP server that has no image (every manifest read is HTTP 404).
import { execFile } from "node:child_process";
import { createHash } from "node:crypto";
import { createServer } from "node:http";
import { promises as fs } from "node:fs";
import os from "node:os";
import path from "node:path";
import { promisify } from "node:util";
import { pathToFileURL } from "node:url";
import { afterEach, expect, it, vi } from "vitest";
import { canonicalProviderPackJson } from "../services/native-runtime/remote-provider-pack-verification.js";
import { uploadVerifiedProviderPack } from "../services/native-runtime/provider-pack-upload.js";

const archiveScript = pathToFileURL(path.resolve(import.meta.dirname, "../../../scripts/create-provider-pack-archive.mjs")).href;
const { createProviderPackLayers } = await import(archiveScript);
const { PROVIDER_PACK_SCHEMA } = await import(pathToFileURL(path.resolve(import.meta.dirname, "../../../scripts/runner-image-layout.mjs")).href);
const exec = promisify(execFile);
const hash = (value: string | Buffer) => createHash("sha256").update(value).digest("hex");
const roots: string[] = [];
const servers: ReturnType<typeof createServer>[] = [];
const actualFetch = globalThis.fetch;

afterEach(async () => {
  vi.unstubAllGlobals();
  vi.unstubAllEnvs();
  await Promise.all(servers.splice(0).map(server => new Promise<void>((done, reject) => {
    server.close(error => error ? reject(error) : done());
    server.closeAllConnections();
  })));
  await Promise.all(roots.splice(0).map(root => fs.rm(root, { recursive: true, force: true })));
});

type Pack = { pack: string; manifest: { schema: string; payload: Record<string, unknown>; digest: string } };
const beside = (pack: string) => [pack, `${pack}.archive.json`, `${pack}.archives`];

async function setup() {
  const root = await fs.mkdtemp(path.join(os.tmpdir(), "kept-pack-store-"));
  roots.push(root);
  const temporary = path.join(root, "tmp");
  await fs.mkdir(temporary);
  vi.stubEnv("TMPDIR", temporary);
  const makePack = async (name: string, tool: string, source: string): Promise<Pack> => {
    const pack = path.join(root, name);
    await fs.mkdir(path.join(pack, "bin"), { recursive: true });
    const artifact = { path: "bin/tool", sha256: `sha256:${hash(tool)}` };
    const payload = { pins: { opencode: "1.18.34" }, target: { platform: "linux", architecture: "x64" }, runnerSourceRevision: source,
      contractDigest: `sha256:${hash(tool)}`, artifacts: { nodeCommand: artifact, opencodeCommand: artifact, opencodeProxy: artifact } };
    const manifest = { schema: PROVIDER_PACK_SCHEMA as string, payload, digest: `sha256:${hash(canonicalProviderPackJson(payload))}` };
    await fs.writeFile(path.join(pack, "provider-pack.json"), JSON.stringify(manifest));
    await fs.writeFile(path.join(pack, "bin/tool"), tool, { mode: 0o755 });
    await fs.writeFile(path.join(pack, "bin/large"), Buffer.alloc(1024 * 1024, 42), { mode: 0o755 });
    await createProviderPackLayers(pack);
    return { pack, manifest };
  };
  // P: the pack the kept session admitted. Q: the pack the environment's map now points at.
  const kept = await makePack("kept", "kept session's provider code", "a".repeat(40));
  const mapped = await makePack("mapped", "current mapped provider code", "b".repeat(40));
  const store = path.join(root, "store");
  await fs.mkdir(store);
  const requests: string[] = [];
  const server = createServer((request, response) => {
    const route = new URL(request.url!, "http://registry").pathname;
    requests.push(route);
    const bytes = route === "/token" ? Buffer.from(JSON.stringify({ token: "public-code-fixture-token" })) : undefined;
    response.writeHead(bytes ? 200 : 404, { "content-length": bytes?.length ?? 0 });
    response.end(bytes);
  });
  servers.push(server);
  await new Promise<void>(done => server.listen(0, "127.0.0.1", done));
  const address = server.address();
  if (!address || typeof address === "string") throw Error("registry fixture unavailable");
  vi.stubGlobal("fetch", (input: string | URL | Request, init?: RequestInit) => {
    const url = new URL(typeof input === "string" || input instanceof URL ? input : input.url);
    expect(url.hostname).toBe("ghcr.io");
    return actualFetch(`http://127.0.0.1:${address.port}${url.pathname}${url.search}`, init);
  });
  const bin = path.join(root, "commands");
  await fs.mkdir(bin);
  await fs.symlink((await exec("sh", ["-c", "command -v gtar || command -v tar"])).stdout.trim(), path.join(bin, "tar"));
  const runner = {
    execute: async (input: { command: string; args?: string[] }) => {
      try {
        const result = await exec(input.command, input.args ?? [], { env: { ...process.env, PATH: `${bin}:${process.env.PATH}` } });
        return { exitCode: 0, timedOut: false, stdout: result.stdout, stderr: result.stderr };
      } catch (error) { return { exitCode: 1, timedOut: false, stdout: "", stderr: String(error) }; }
    },
    syncIn: async (operations: Array<{ files: Array<{ sourcePath: string; targetPath: string }> }>) => {
      for (const operation of operations) for (const file of operation.files) {
        await fs.mkdir(path.dirname(file.targetPath), { recursive: true });
        await fs.copyFile(file.sourcePath, file.targetPath);
      }
      return { operations: [] };
    },
  };
  const targetPath = path.join(root, "box", "provider-pack");
  await fs.mkdir(targetPath, { recursive: true });
  await fs.writeFile(path.join(targetPath, "marker"), "untouched");
  /** Copy a pack and its archive receipt and archives to `directory/name`. */
  const install = async (pack: Pack, directory: string, name: string) => {
    for (const [from, to] of beside(pack.pack).map((from, index) => [from, beside(path.join(directory, name))[index]!])) {
      await fs.cp(from, to!, { recursive: true, preserveTimestamps: true });
    }
    return path.join(directory, name);
  };
  const resume = async (verifyUploaded: () => Promise<void> = async () => {}) => {
    vi.stubEnv("PAPERCLIP_RUNNER_PROVIDER_PACK_STORE", store);
    return uploadVerifiedProviderPack({ root: mapped.pack, sourceDigest: mapped.manifest.digest, expectedDigest: kept.manifest.digest,
      manifest: kept.manifest, runner, cwd: root, targetPath, reuseRoots: [],
      verifyDirectory: () => { throw Error("current_directory_fallback_forbidden"); },
      stageDirectory: async () => { throw Error("current_directory_fallback_forbidden"); }, verifyUploaded,
    } as unknown as Parameters<typeof uploadVerifiedProviderPack>[0]);
  };
  const untouched = async () => expect(await fs.readFile(path.join(targetPath, "marker"), "utf8")).toBe("untouched");
  return { root, store, kept, mapped, requests, targetPath, install, resume, untouched, hex: kept.manifest.digest.slice(7) };
}

const installedKept = (input: Awaited<ReturnType<typeof setup>>) => async () => {
  expect(await fs.readFile(path.join(input.targetPath, "bin/tool"), "utf8")).toBe("kept session's provider code");
  expect(JSON.parse(await fs.readFile(path.join(input.targetPath, "provider-pack.json"), "utf8"))).toEqual(input.kept.manifest);
};

it("installs a kept session's unpublished pack from the store's pinned entry after its environment moved to another pack", async () => {
  const input = await setup();
  await input.install(input.kept, input.store, `pinned-${input.hex}`);
  const verifyUploaded = vi.fn(installedKept(input));
  await input.resume(verifyUploaded);
  expect(verifyUploaded).toHaveBeenCalledOnce();
  expect(input.requests).toEqual([]);
});

it("follows a digest-named link that resolves inside the store", async () => {
  const input = await setup();
  await fs.mkdir(path.join(input.store, "packs"));
  await input.install(input.kept, path.join(input.store, "packs"), "kept");
  await fs.symlink(path.join("packs", "kept"), path.join(input.store, input.hex));
  const verifyUploaded = vi.fn(installedKept(input));
  await input.resume(verifyUploaded);
  expect(verifyUploaded).toHaveBeenCalledOnce();
  expect(input.requests).toEqual([]);
});

it("fails as before, at the registry, when the store does not hold the kept session's pack", async () => {
  const input = await setup();
  await input.install(input.mapped, input.store, `pinned-${input.mapped.manifest.digest.slice(7)}`);
  await expect(input.resume()).rejects.toThrow("runner_remote_provider_source_unavailable: HTTP 404");
  expect(input.requests.length).toBeGreaterThan(0);
  await input.untouched();
});

it("refuses a store entry that is another pack", async () => {
  const input = await setup();
  await input.install(input.mapped, input.store, input.hex);
  await expect(input.resume()).rejects.toThrow("runner_remote_provider_source_invalid");
  expect(input.requests).toEqual([]);
  await input.untouched();
});

it("refuses a store link that leaves the store, even to the admitted pack", async () => {
  const input = await setup();
  const outside = await input.install(input.kept, input.root, "outside");
  await fs.symlink(outside, path.join(input.store, input.hex));
  await expect(input.resume()).rejects.toThrow("runner_remote_provider_source_invalid");
  expect(input.requests).toEqual([]);
  await input.untouched();
});

it("refuses a store link that names the store itself", async () => {
  const input = await setup();
  await fs.symlink(".", path.join(input.store, `pinned-${input.hex}`));
  await expect(input.resume()).rejects.toThrow("runner_remote_provider_source_invalid");
  expect(input.requests).toEqual([]);
  await input.untouched();
});

it("refuses a dangling store link instead of treating it as absent", async () => {
  const input = await setup();
  await fs.symlink(path.join("packs", "gone"), path.join(input.store, input.hex));
  await expect(input.resume()).rejects.toThrow("runner_remote_provider_source_invalid");
  expect(input.requests).toEqual([]);
  await input.untouched();
});

it("refuses an entry whose archive receipt beside it is a link out of the store", async () => {
  const input = await setup();
  const entry = await input.install(input.kept, input.store, `pinned-${input.hex}`);
  const receipt = path.join(input.root, "receipt.json");
  await fs.rename(`${entry}.archive.json`, receipt);
  await fs.symlink(receipt, `${entry}.archive.json`);
  await expect(input.resume()).rejects.toThrow("runner_remote_provider_source_invalid");
  expect(input.requests).toEqual([]);
  await input.untouched();
});
