import { createHash } from "node:crypto";
import { existsSync } from "node:fs";
import { copyFile, mkdir, readFile, symlink, writeFile } from "node:fs/promises";
import { userInfo } from "node:os";
import { basename, dirname, join, resolve } from "node:path";
import { pathToFileURL } from "node:url";
import { build } from "esbuild";
import { shellQuote, startSshEnvLabFixture } from "@paperclipai/adapter-utils/ssh";
import { QUALIFIED_ACPX_PROFILES as profiles, QUALIFIED_ACPX_VERSION } from "../../vendor/paperclip-runner/index.js";
import { sha256DirectoryTree } from "../../services/native-runtime/native-session-executor.js";
import { canonicalProviderPackJson } from "../../services/native-runtime/remote-provider-pack-verification.js";
import { sha256FileStreamed } from "../../services/native-runtime/off-loop-file-work.js";

/** env-lab runs sshd under the caller's UID. Give only that daemon a private
 * passwd database and home. Changing HOME alone does not change os.userInfo(). */
export async function startAgyHost(root: string) {
  const { uid, gid, username } = userInfo();
  const home = join(root, "account");
  const runtime = join(root, "runtime");
  const passwd = join(root, "passwd");
  await mkdir(home);
  await mkdir(join(runtime, String(uid)), { recursive: true });
  await writeFile(passwd, `${username}:x:${uid}:${gid}:Fixture:${home}:/bin/sh\n`);
  const args = ["--die-with-parent", "--unshare-pid", "--ro-bind", "/", "/", "--dev", "/dev", "--proc", "/proc",
    "--tmpfs", "/home", "--tmpfs", "/tmp", "--bind", root, root, "--bind", runtime, "/run/user",
    "--ro-bind", passwd, "/etc/passwd", "--setenv", "HOME", home, "--", "/usr/sbin/sshd"];
  await writeFile(join(root, "sshd"), `#!/bin/sh\nexec /usr/bin/bwrap ${args.map(shellQuote).join(" ")} "$@"\n`, { mode: 0o700 });
  const path = process.env.PATH;
  try {
    process.env.PATH = `${root}:${path}`;
    const sshd = await startSshEnvLabFixture({ statePath: join(root, "lab", "state.json") });
    return { sshd, bus: join(runtime, String(uid), "bus") };
  } finally { process.env.PATH = path; }
}

const runner = resolve(import.meta.dirname, "../../../../packages/paperclip-runner");
const hash = (text: string) => `sha256:${createHash("sha256").update(text).digest("hex")}`;

/** A local provider pack with the installed package versions and real executable
 * files. The controller gets only the manifest. The target must verify the tree. */
export async function installAgyPack(home: string, controller: string) {
  const pack = join(home, ".local/share/paperclip-runner/provider-pack");
  const modules = join(pack, "node_modules");
  const dist = join(pack, "dist");
  const bins = join(dist, "cli");
  await mkdir(bins, { recursive: true });
  await mkdir(join(dist, "providers/grok"), { recursive: true });
  await mkdir(join(modules, "node/bin"), { recursive: true });
  await mkdir(join(modules, ".bin"));
  // The daemon cannot see the checkout when it is under /home or /tmp.
  await copyFile(process.execPath, join(modules, "node/bin/node"));
  for (const file of ["opencode-ai/package.json", "opencode-ai/bin/opencode.exe", "acpx/package.json",
    "@agentclientprotocol/claude-agent-acp/package.json", "@agentclientprotocol/codex-acp/package.json"]) {
    await mkdir(dirname(join(modules, file)), { recursive: true });
    await copyFile(join(runner, "node_modules", file), join(modules, file));
  }
  await symlink("../opencode-ai/bin/opencode.exe", join(modules, ".bin/opencode"));
  await copyFile(join(runner, "../../pnpm-lock.yaml"), join(pack, "pnpm-lock.yaml"));
  await copyFile(join(runner, "src/providers/grok/launcher.cjs"), join(dist, "providers/grok/launcher.cjs"));
  // A server-only test checkout need not have a runner dist. Use the runner's
  // own bundler without writing into another package's build output.
  const script = pathToFileURL(join(runner, "scripts/build-verified-provider-entrypoints.mjs")).href;
  const { bundleVerifiedProviderEntrypoints } = await import(script);
  for (const { verifiedResult } of await bundleVerifiedProviderEntrypoints({ write: false })) {
    for (const file of verifiedResult.outputFiles) await writeFile(join(bins, basename(file.path)), file.contents);
  }
  const entryPoints = ["agy-usage", "agy-login"].map(name => join(runner, `src/cli/${name}.ts`)).filter(file => existsSync(file));
  await build({ entryPoints, outdir: bins, bundle: true, platform: "node", format: "esm", target: "node24",
    banner: { js: 'import {createRequire} from "node:module";const require = createRequire(import.meta.url);' } });
  await writeFile(join(pack, "package.json"), JSON.stringify({ type: "module" }));
  const artifact = async (path: string) => ({ path, sha256: await sha256FileStreamed(join(pack, path)) });
  const artifacts = {
    nodeCommand: await artifact("node_modules/node/bin/node"), productionLock: await artifact("pnpm-lock.yaml"),
    opencodeCommand: await artifact("node_modules/.bin/opencode"), opencodeExecutable: await artifact("node_modules/opencode-ai/bin/opencode.exe"),
    opencodeProxy: await artifact("dist/cli/opencode-app-server-proxy.cjs"), acpxSidecar: await artifact("dist/cli/acpx-runtime-sidecar.cjs"),
    grokLauncher: await artifact("dist/providers/grok/launcher.cjs"),
  };
  const distDigest = sha256DirectoryTree(dist);
  const payload = {
    pins: { nodeMinimum: "24.11.0", codex: profiles.codex.agentRuntimeVersion, acpx: QUALIFIED_ACPX_VERSION,
      opencode: JSON.parse(await readFile(join(modules, "opencode-ai/package.json"), "utf8")).version,
      claudeAcp: profiles.claude.agentServerVersion, codexAcp: profiles.codex.agentServerVersion, grok: profiles.grok.agentRuntimeVersion },
    target: { platform: process.platform, architecture: process.arch }, runnerSourceRevision: "0".repeat(40),
    acpxProfileDigests: { grok: profiles.grok.commandDigest, claude: profiles.claude.commandDigest, codex: profiles.codex.commandDigest },
    distDigest, artifacts, bridgeDigest: hash([artifacts.opencodeProxy.sha256, artifacts.acpxSidecar.sha256, distDigest].join("\n")),
  };
  const manifest = { schema: "paperclip-runner/remote-provider-pack/v1", payload, digest: hash(canonicalProviderPackJson(payload)) };
  await mkdir(controller);
  for (const dir of [controller, pack]) await writeFile(join(dir, "provider-pack.json"), JSON.stringify(manifest));
  return pack;
}
