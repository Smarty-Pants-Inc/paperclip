import assert from "node:assert/strict";
import { execFileSync, spawnSync } from "node:child_process";
import { cpSync, mkdtempSync, readFileSync, rmSync, writeFileSync } from "node:fs";
import { tmpdir } from "node:os";
import { join } from "node:path";

const image = process.argv[2];
assert(image, "Pass the production image tag");
const cli = "/opt/paperclip-cli";
const localLock = readFileSync("docker/server-cli/package-lock.json", "utf8");
for (const user of ["node", "24680:24680"]) {
  const run = (entrypoint, ...args) => execFileSync("docker", [
    "run", "--rm", "--network=none", "--user", user, "--tmpfs", "/paperclip:mode=1777",
    "-e", "HOME=/paperclip", "--entrypoint", entrypoint, image, ...args,
  ], { encoding: "utf8" });
  assert.equal(run("cat", `${cli}/package-lock.json`), localLock);
  assert(run("cat", "/usr/local/share/paperclip-image-packages.txt").trim());
  console.log(user, run("node", `${cli}/verify-versions.mjs`));
}

const context = mkdtempSync(join(tmpdir(), "cli-lock-test-"));
try {
  const dir = join(context, "docker/server-cli");
  cpSync("docker/server-cli", dir, { recursive: true });
  const lockPath = join(dir, "package-lock.json");
  function reject(lock, reason) {
    writeFileSync(lockPath, JSON.stringify(lock));
    const result = spawnSync("docker", [
      "build", "--progress=plain", "--target", "server-cli-cache", "-f", "Dockerfile", context,
    ], { encoding: "utf8" });
    assert.equal(result.status, 1, result.stderr);
    assert.match(result.stderr, reason);
    console.log("Build refused:", reason.source);
  }
  const wrongSum = JSON.parse(localLock);
  wrongSum.packages["node_modules/@openai/codex"].integrity = "sha512-" + "A".repeat(86) + "==";
  reject(wrongSum, /Wrong sum for @openai\/codex/);
  const missing = JSON.parse(localLock);
  missing.packages["node_modules/@openai/codex-linux-x64"].resolved += ".missing";
  reject(missing, /Wrong tarball for @openai\/codex/);
  const manifest = JSON.parse(readFileSync(join(dir, "package.json"), "utf8"));
  manifest.dependencies["@openai/codex"] = "0.0.0";
  writeFileSync(join(dir, "package.json"), JSON.stringify(manifest));
  reject(JSON.parse(localLock), /CLI manifest and lock disagree/);
} finally {
  rmSync(context, { recursive: true, force: true });
}
