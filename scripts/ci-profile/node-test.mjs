import { spawnSync } from "node:child_process";
import { fileURLToPath } from "node:url";
import { invocationEnv } from "./record.mjs";
import { ciNodeTestArgs, ciUnitGateEnabled } from "../ci/unit-gate.mjs";

const args = ["--test"];
if (process.env.PAPERCLIP_CI_PROFILE === "true") {
  args.push("--test-reporter=spec", "--test-reporter-destination=stdout",
    `--test-reporter=${fileURLToPath(new URL("./node-reporter.mjs", import.meta.url))}`,
    "--test-reporter-destination=stdout");
}
const testArgs = ciNodeTestArgs(process.argv.slice(2));
if (ciUnitGateEnabled() && !testArgs.some(arg => !arg.startsWith("-"))) {
  // ciNodeTestArgs has already reported and approved this exact empty selection.
  process.exit(0);
}
const result = spawnSync(process.execPath, [...args, ...testArgs], {
  stdio: "inherit", env: invocationEnv("node"),
});
if (result.error) console.error(result.error.message);
if (result.signal) process.kill(process.pid, result.signal);
else process.exitCode = result.status ?? 1;
