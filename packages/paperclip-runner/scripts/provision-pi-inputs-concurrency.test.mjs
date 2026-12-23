import assert from "node:assert/strict";
import { mkdir, mkdtemp, readFile, readdir, realpath, rm, writeFile } from "node:fs/promises";
import { tmpdir } from "node:os";
import { dirname, join, resolve } from "node:path";
import { fileURLToPath } from "node:url";
import test from "node:test";
import { bundlePiProvisioner } from "./build-verified-provider-entrypoints.mjs";
import piSource from "./pi-distribution/source.json" with { type: "json" };

const packageRoot = resolve(dirname(fileURLToPath(import.meta.url)), "..");
const lockedTarballs = piSource.packages.filter(item => item.local).map(item => item.local.slice("tarballs/".length)).sort();
const inputNames = ["package-lock.json", "package.json", "pi-acp-runtime.ts", "pi-acp.patch", "pi-runtime-extension.ts", "tarballs"];

async function assertOneLockedPackageSet(root) {
  const inputs = join(root, "pi-provision-inputs");
  assert.deepEqual((await readdir(inputs)).sort(), inputNames);
  assert.deepEqual((await readdir(join(inputs, "tarballs"))).sort(), lockedTarballs);
  for (const name of lockedTarballs) {
    assert.deepEqual(await readFile(join(inputs, "tarballs", name)), await readFile(join(packageRoot, "scripts/pi-distribution/tarballs", name)));
  }
}

test("concurrent Runner preparations into one output root each publish the one locked Pi package set", async () => {
  // Parallel test workers build into the same dist/cli. Race two real builds
  // into one fresh root repeatedly; neither may fail or leave a partial set.
  for (let attempt = 0; attempt < 10; attempt++) {
    const root = await realpath(await mkdtemp(join(tmpdir(), "paperclip-pi-concurrent-inputs-")));
    try {
      // Settle both builds before cleanup: a build that rejects first must not
      // let the finally block remove the root under its still-running sibling,
      // which hides the first error behind the cleanup's own.
      const builds = await Promise.allSettled([bundlePiProvisioner({ outputRoot: root }), bundlePiProvisioner({ outputRoot: root })]);
      const failures = builds.flatMap((build, index) => build.status === "rejected"
        ? [`attempt ${attempt + 1}, build ${index + 1}: ${build.reason?.stack ?? build.reason}`]
        : []);
      assert.deepEqual(failures, []);
      await assertOneLockedPackageSet(root);
    } finally {
      await rm(root, { recursive: true, force: true });
    }
  }
});

test("an incremental Runner preparation drops a previous Pi package set", async t => {
  const root = await realpath(await mkdtemp(join(tmpdir(), "paperclip-pi-incremental-inputs-")));
  t.after(() => rm(root, { recursive: true, force: true }));
  const previous = join(root, "pi-provision-inputs/tarballs");
  await mkdir(join(previous, "stale-directory"), { recursive: true });
  await writeFile(join(previous, "earendil-works-pi-coding-agent-1.9.0-000000000000.tgz"), "previous package set");
  await bundlePiProvisioner({ outputRoot: root });
  await assertOneLockedPackageSet(root);
});
