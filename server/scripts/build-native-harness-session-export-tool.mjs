// Build the native harness session export as one complete, self-contained
// tool: a single ES module with every dependency bundled, so it runs on the
// serving image's own Node in a one-off container without using or changing
// the serving build. See doc/native-harness-session-export.md.
//
//   node server/scripts/build-native-harness-session-export-tool.mjs [OUT_DIR]
//
// Writes OUT_DIR (default server/dist-tools/native-harness-session-export):
//   native-harness-session-export.mjs  the tool
//   BUILD.json                         source commit, inputs and their SHA-256
//   SHA256SUMS                         for both files
import { execFileSync } from "node:child_process";
import { createHash } from "node:crypto";
import { mkdir, readFile, rm, writeFile } from "node:fs/promises";
import { dirname, join, relative } from "node:path";
import { fileURLToPath, pathToFileURL } from "node:url";
import { build, version as esbuildVersion } from "esbuild";

const scriptDir = dirname(fileURLToPath(import.meta.url));
const serverDir = join(scriptDir, "..");
const repoDir = join(serverDir, "..");
export const SESSION_EXPORT_TOOL = "native-harness-session-export.mjs";

// The tool must not load the server's configuration (dotenv, worktree repair,
// subprocesses) nor the restore, publication or key-to-environment paths.
export const FORBIDDEN_TOOL_INPUTS = [
  "server/src/config.ts", "server/src/config-file.ts", "server/src/worktree-config.ts", "server/src/storage/index.ts",
  "server/src/storage/config.ts", "server/src/services/native-runtime/native-harness-backup-storage.ts",
  "server/src/services/native-runtime/native-harness-backup-publication.ts",
  "server/src/services/native-runtime/native-provider-artifacts.ts",
  "server/src/maintenance/native-harness-prestage-runtime.ts",
];

const REQUIRE_SHIM = "import { createRequire as __paperclipCreateRequire } from 'node:module'; const require = __paperclipCreateRequire(import.meta.url);";
const sha256 = bytes => createHash("sha256").update(bytes).digest("hex");

function sourceCommit() {
  try {
    const commit = execFileSync("git", ["-C", repoDir, "rev-parse", "HEAD"], { encoding: "utf8" }).trim();
    const dirty = execFileSync("git", ["-C", repoDir, "status", "--porcelain", "--untracked-files=no", "--", "server", "packages"],
      { encoding: "utf8" }).trim().length > 0;
    return { commit, dirty };
  } catch { return { commit: null, dirty: true }; }
}

/** @param {{ outdir?: string, entry?: string }} [options] */
export async function buildSessionExportTool({ outdir = join(serverDir, "dist-tools", "native-harness-session-export"),
  entry = join(serverDir, "src", "maintenance", "native-harness-session-export.ts") } = {}) {
  await rm(outdir, { recursive: true, force: true });
  await mkdir(outdir, { recursive: true, mode: 0o755 });
  const result = await build({
    absWorkingDir: serverDir,
    entryPoints: [entry],
    outfile: join(outdir, SESSION_EXPORT_TOOL),
    bundle: true,
    format: "esm",
    platform: "node",
    target: "node24",
    mainFields: ["module", "main"],
    conditions: ["node", "import"],
    banner: { js: REQUIRE_SHIM },
    legalComments: "none",
    metafile: true,
    logLevel: "error",
    write: true,
  });
  const inputs = Object.keys(result.metafile.inputs).map(path => join(serverDir, path)).sort();
  const relativeInputs = inputs.map(path => relative(repoDir, path).split("\\").join("/"));
  const forbidden = relativeInputs.filter(path => FORBIDDEN_TOOL_INPUTS.includes(path));
  if (forbidden.length) throw new Error(`session export tool must not include ${forbidden.join(", ")}`);
  const tool = await readFile(join(outdir, SESSION_EXPORT_TOOL));
  const manifest = {
    schema: "paperclip.native-harness-session-export-tool.v1",
    tool: SESSION_EXPORT_TOOL,
    toolSha256: sha256(tool),
    toolBytes: tool.length,
    source: sourceCommit(),
    node: "24",
    esbuild: esbuildVersion,
    inputs: await Promise.all(inputs.map(async (path, index) => ({ path: relativeInputs[index], sha256: sha256(await readFile(path)) }))),
  };
  const buildJson = Buffer.from(`${JSON.stringify(manifest, null, 2)}\n`);
  await writeFile(join(outdir, "BUILD.json"), buildJson, { mode: 0o644 });
  await writeFile(join(outdir, "SHA256SUMS"), `${manifest.toolSha256}  ${SESSION_EXPORT_TOOL}\n${sha256(buildJson)}  BUILD.json\n`, { mode: 0o644 });
  return { outdir, tool: join(outdir, SESSION_EXPORT_TOOL), toolSha256: manifest.toolSha256, inputs: relativeInputs };
}

if (process.argv[1] && pathToFileURL(process.argv[1]).href === import.meta.url) {
  const summary = await buildSessionExportTool(process.argv[2] ? { outdir: process.argv[2] } : {});
  console.log(`[session-export-tool] ${summary.inputs.length} inputs -> ${summary.tool} sha256 ${summary.toolSha256}`);
}
