import { execFileSync } from "node:child_process";
import { existsSync } from "node:fs";
import path from "node:path";

// The in-process stack imports the server from source, and the server imports two workspace packages through
// their built output. Build them once when they are missing (the same steps the dev runner takes), so every lane
// runs the same single command. Nothing is rebuilt when the output is already there.
const repoRoot = path.resolve(import.meta.dirname, "../../..");
const run = (command: string, args: string[]) => execFileSync(command, args, { cwd: repoRoot, stdio: "inherit", env: { ...process.env, NODE_OPTIONS: "" } }); // not the fixture preload

export default async function globalSetup() {
  if (!existsSync(path.join(repoRoot, "packages/plugins/sdk/dist/index.js")) || !existsSync(path.join(repoRoot, "packages/shared/dist/index.js")))
    run(process.execPath, ["scripts/agent-preflight.mjs", "--deps-only"]);
  if (!existsSync(path.join(repoRoot, "packages/paperclip-runner/dist/index.js")))
    run("pnpm", ["--filter", "@paperclipai/paperclip-runner", "run", "build:typescript"]);
}
