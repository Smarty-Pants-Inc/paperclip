// Fork-only. Google's Antigravity CLI turns its self-update off only for AGY_CLI_DISABLE_AUTO_UPDATE=true
// (https://antigravity.google/docs/cli/troubleshooting#resolve-self-updater-locks-and-failures, read 2026-12-21).
// Each case starts a stand-in `agy` through the Runner's own launcher and reads the switch from the
// environment that process actually received: the setup environment used by Google sign-in and model
// discovery, the pinned CLI launch the swarm route uses, and the metadata probe.
import { createHash } from "node:crypto";
import { copyFile, mkdir, mkdtemp, readFile, realpath, writeFile } from "node:fs/promises";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { pathToFileURL } from "node:url";
import { describe, expect, it, vi } from "vitest";
import { fixture, output, roots, unsealAndRemove, useNativeStoreFixtures } from "./native-distribution-integrity.test-support.js";
import type { NativeAcpxDistributionInput } from "./native-distribution-integrity.js";

const setup = vi.hoisted(() => {
  // Prints the switch its process received.
  const cliScript = '#!/bin/sh\nprintf "%s" "${AGY_CLI_DISABLE_AUTO_UPDATE-unset}"\n';
  return { cliScript, target: `${process.platform}-${process.arch}`, declaration: null as NativeAcpxDistributionInput | null };
});

// Only the pinned closure is replaced, so the stand-in can pass the launcher's checks; the pinned
// version, arguments and environment are the real ones.
vi.mock("./antigravity-cli-pins.js", async original => {
  const actual = await original<typeof import("./antigravity-cli-pins.js")>();
  const entries = [{ path: "agy", sha256: createHash("sha256").update(setup.cliScript).digest("hex"), size: Buffer.byteLength(setup.cliScript), executable: true }];
  return { ANTIGRAVITY_CLI_DISTRIBUTION: { ...actual.ANTIGRAVITY_CLI_DISTRIBUTION,
    platforms: { [setup.target]: { executable: "agy", closureSha256: createHash("sha256").update(JSON.stringify(entries)).digest("hex"), entries } } } };
});
vi.mock("./antigravity-installation.js", async original => ({
  ...await original<typeof import("./antigravity-installation.js")>(),
  antigravityNativeDistributionSpec: () => setup.declaration,
}));

const { ANTIGRAVITY_CLI_DISTRIBUTION } = await import("./antigravity-cli-pins.js");
const { antigravitySwarmLaunchEnvironment, verifyAntigravitySwarmInstallation } = await import("./antigravity-swarm-route.js");
const { discoverAntigravityModels } = await import("./antigravity-models.js");
const { ANTIGRAVITY_RUNTIME_VERSION } = await import("./generated-profiles.js");

useNativeStoreFixtures();

const scriptsDirectory = new URL("../../../scripts/", import.meta.url);
const sha256 = (value: string | Buffer) => createHash("sha256").update(value).digest("hex");
const sha512 = (value: string | Buffer) => createHash("sha512").update(value).digest("hex");

async function temporaryDirectory(prefix: string) {
  const directory = await realpath(await mkdtemp(join(tmpdir(), prefix)));
  roots.push(directory);
  return directory;
}

describe("AGY_CLI_DISABLE_AUTO_UPDATE on every Runner-started agy", () => {
  it("is true in the agy that Google sign-in and model discovery start from the setup environment", async () => {
    const home = await temporaryDirectory("antigravity-switch-setup-");
    const peer = join(home, "peer.cjs");
    await writeFile(peer, `
const reply=(id,result)=>process.stdout.write(JSON.stringify({jsonrpc:'2.0',id,result})+'\\n');
require('node:readline').createInterface({input:process.stdin}).on('line',line=>{
  const request=JSON.parse(line);
  if(request.method==='initialize')return reply(request.id,{protocolVersion:1,agentInfo:{name:'Antigravity ACP Server',version:${JSON.stringify(ANTIGRAVITY_RUNTIME_VERSION)}},authMethods:[{id:'oauth-personal'}]});
  if(request.method==='session/new')return reply(request.id,{sessionId:'s',models:{availableModels:[{modelId:'gemini-4-neon-high',name:'Gemini 4 Neon (High)'}],currentModelId:'gemini-4-neon-high'}});
});
`);
    // The stand-in records the switch it was started with, then answers as agy would.
    setup.declaration = await fixture({ script: `#!/bin/sh\nprintf "%s" "\${AGY_CLI_DISABLE_AUTO_UPDATE-unset}" > "$GEMINI_HOME/recorded-switch"\nexec ${JSON.stringify(process.execPath)} ${JSON.stringify(peer)}\n` });
    await expect(discoverAntigravityModels(home)).resolves.toMatchObject({ defaultModelId: "gemini-4-neon-high" });
    expect(await readFile(join(home, "recorded-switch"), "utf8")).toBe("true");
  }, 30_000);

  it("is true in the pinned CLI the swarm route starts", async () => {
    const home = await temporaryDirectory("antigravity-switch-swarm-");
    const pin = (ANTIGRAVITY_CLI_DISTRIBUTION.platforms as Record<string, { closureSha256: string; entries: unknown }>)[setup.target]!;
    const installed = join(home, ".paperclip/runtimes/antigravity-cli", setup.target, pin.closureSha256);
    await mkdir(installed, { recursive: true, mode: 0o700 });
    await writeFile(join(installed, "agy"), setup.cliScript, { mode: 0o500 });
    await writeFile(join(installed, ".paperclip-antigravity-cli-closure.json"), JSON.stringify({ schema: "paperclip.antigravity_cli_closure.v1", entries: pin.entries }), { mode: 0o400 });
    const state = join(home, "swarm-state");
    await mkdir(state, { mode: 0o700 });
    const installation = await verifyAntigravitySwarmInstallation(() => state, { home });
    const lease = await installation.openCommand();
    try {
      // The sandbox's own value must not survive into the launch.
      const env = antigravitySwarmLaunchEnvironment({ PATH: "/usr/bin:/bin", AGY_CLI_DISABLE_AUTO_UPDATE: "0" }, { agentHomeDirectory: home });
      const result = await output(lease.spawn([], { env }));
      expect(result).toEqual({ text: "true", error: "", code: 0 });
    } finally { await lease.close(); }
  }, 30_000);

  it("is true in the agy the metadata probe starts", async () => {
    const root = await temporaryDirectory("antigravity-switch-probe-");
    const scripts = join(root, "scripts");
    await mkdir(scripts);
    for (const name of ["materialize-antigravity-distribution.mjs", "antigravity-provisioner-layout.mjs", "probe-antigravity-metadata.mjs"]) {
      await copyFile(new URL(name, scriptsDirectory), join(scripts, name));
    }
    const recorded = join(root, "recorded-switch");
    const content = Buffer.from(`#!${process.execPath}
const fs=require('node:fs');
fs.writeFileSync(${JSON.stringify(recorded)},String(process.env.AGY_CLI_DISABLE_AUTO_UPDATE));
process.stdin.once('data',()=>process.stdout.write(JSON.stringify({jsonrpc:'2.0',id:1,result:{protocolVersion:1,
  agentInfo:{name:'Antigravity ACP Server',version:'1.5.19'},agentCapabilities:{_meta:{antigravity:{systemPrompt:{append:true}}}},
  authMethods:[{id:'oauth-personal',name:'Google'}]}})+'\\n'));
process.stdin.on('end',()=>process.exit(0));
`);
    const target = "darwin-arm64";
    const entries = [{ path: "agy", sha256: sha256(content), size: content.length, executable: true }];
    const closureSha256 = sha256(JSON.stringify(entries));
    const item = {
      url: `https://storage.googleapis.com/antigravity-public/antigravity-cli/1.5.19-4821414830800896/${target}/fixture.tar.gz`,
      archiveFormat: "tar.gz", archiveSize: 1024, archiveSha256: "a".repeat(64), archiveSha512: "b".repeat(128),
      archiveMember: "antigravity", executable: "agy", executableSha512: sha512(content), closureSha256,
      provisioning: "verified-closure", args: ["acp"], entries,
    };
    await writeFile(join(root, "antigravity-distributions.json"), JSON.stringify({
      schema: "paperclip.antigravity_distribution.v1", version: "1.5.19", build: "1.5.19-4821414830800896",
      environment: { AGY_CLI_DISABLE_AUTO_UPDATE: "1", AGY_CLI_FORCE_FILE_TOKEN_STORAGE: "1" }, platforms: { [target]: item },
    }));
    const home = join(root, "operator-home");
    const runtime = join(home, ".paperclip/runtimes/antigravity", target, closureSha256);
    await mkdir(runtime, { recursive: true, mode: 0o700 });
    await writeFile(join(runtime, "agy"), content, { mode: 0o500 });
    await writeFile(join(runtime, ".paperclip-antigravity-closure.json"), JSON.stringify({
      schema: "paperclip.antigravity_closure.v1", version: "1.5.19", build: "1.5.19-4821414830800896",
      archiveSha256: item.archiveSha256, archiveSha512: item.archiveSha512, closureSha256, entries,
    }), { mode: 0o400 });
    const probe = await import(pathToFileURL(join(scripts, "probe-antigravity-metadata.mjs")).href) as {
      probeAntigravityMetadata(options: Record<string, unknown>): Promise<{ shutdown: { exitCode: number | null } }>;
    };
    try {
      const result = await probe.probeAntigravityMetadata({ home, platform: "darwin", architecture: "arm64",
        startupTimeoutMs: 5_000, eofTimeoutMs: 1_000, terminateTimeoutMs: 1_000, killTimeoutMs: 1_000 });
      expect(result.shutdown.exitCode).toBe(0);
      expect(await readFile(recorded, "utf8")).toBe("true");
    } finally { await unsealAndRemove(root); }
  }, 30_000);
});
