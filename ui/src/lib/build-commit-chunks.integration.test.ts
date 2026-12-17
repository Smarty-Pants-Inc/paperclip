import { mkdtemp, rm } from "node:fs/promises";
import os from "node:os";
import path from "node:path";
import { afterAll, describe, expect, it } from "vitest";
import { build, type Rollup } from "vite";

// Two real production builds of this UI, from the same sources, for two different install commits. A browser
// that already holds the first build's chunks must not have to download or compile any of them again for the
// second: an install that does not change ui/ must not rename the board's code.
const uiRoot = path.resolve(import.meta.dirname, "../..");
const FIRST_COMMIT = "a".repeat(40);
const SECOND_COMMIT = "b".repeat(40);

describe("chunk names across installs of the same UI sources", () => {
  const roots: string[] = [];
  afterAll(async () => { await Promise.all(roots.map((root) => rm(root, { recursive: true, force: true }))); });

  async function chunkNames(commit: string) {
    const outDir = await mkdtemp(path.join(os.tmpdir(), "paperclip-ui-build-"));
    roots.push(outDir);
    const previous = process.env.PAPERCLIP_BUILD_COMMIT;
    process.env.PAPERCLIP_BUILD_COMMIT = commit;
    try {
      const result = await build({
        configFile: path.join(uiRoot, "vite.config.ts"),
        root: uiRoot,
        mode: "production",
        logLevel: "silent",
        build: { outDir, emptyOutDir: true },
      });
      const outputs = (Array.isArray(result) ? result : [result]) as Rollup.RollupOutput[];
      return outputs.flatMap((output) => output.output.map((item) => item.fileName))
        .filter((name) => /\.(js|css)$/.test(name)).sort();
    } finally {
      if (previous === undefined) delete process.env.PAPERCLIP_BUILD_COMMIT;
      else process.env.PAPERCLIP_BUILD_COMMIT = previous;
    }
  }

  it("emits the same chunk file names for two install commits", async () => {
    const first = await chunkNames(FIRST_COMMIT);
    const second = await chunkNames(SECOND_COMMIT);
    expect(first.length).toBeGreaterThan(10);
    const renamed = first.filter((name) => !second.includes(name));
    expect({ renamed: renamed.length, of: first.length }).toEqual({ renamed: 0, of: first.length });
  }, 900_000);
});
