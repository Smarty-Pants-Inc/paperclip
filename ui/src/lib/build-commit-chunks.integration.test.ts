import { mkdtemp, readdir, readFile, rm } from "node:fs/promises";
import os from "node:os";
import path from "node:path";
import { afterAll, afterEach, describe, expect, it, vi } from "vitest";
import { build, type Rollup } from "vite";
import { browserBuildCommit } from "./build-commit";

// Two real production builds of this UI, from the same sources, for two different install commits. A browser
// that already holds the first build's chunks must not have to download or compile any of them again for the
// second: an install that does not change ui/ must not rename the board's code.
const uiRoot = path.resolve(import.meta.dirname, "../..");
const FIRST_COMMIT = "a".repeat(40);
const SECOND_COMMIT = "b".repeat(40);

describe("chunk names across installs of the same UI sources", () => {
  const roots: string[] = [];
  const builds = new Map<string, string>();
  afterAll(async () => { await Promise.all(roots.map((root) => rm(root, { recursive: true, force: true }))); });
  afterEach(() => { vi.unstubAllGlobals(); });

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
      builds.set(commit, outDir);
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

  // The page the server serves for each install carries that install's commit, and the persisted read cache's
  // key (main.tsx: buildId: browserBuildCommit()) still changes with it: a saved cache from another build is
  // not restored (persisted-query-cache.test.ts, "build").
  it("still gives each install's page its own commit, and the read cache a key per commit", async () => {
    const outDir = builds.get(FIRST_COMMIT) ?? (await chunkNames(FIRST_COMMIT), builds.get(FIRST_COMMIT)!);
    const { readBrandedStaticIndexHtml } = await import("../../../server/src/static-index-html");
    const served = (commit: string) => {
      vi.stubEnv("PAPERCLIP_BUILD_COMMIT", commit);
      try { return readBrandedStaticIndexHtml(outDir); } finally { vi.unstubAllEnvs(); }
    };
    // Only the browser boundary stands in: a page document answering the one query the helper makes.
    const loadPage = (html: string) => vi.stubGlobal("document", {
      querySelector: (selector: string) => {
        const content = html.match(/<meta name="paperclip-build-commit" content="([^"]*)"/)?.[1];
        return selector === 'meta[name="paperclip-build-commit"]' && content !== undefined ? { content } : null;
      },
    });
    for (const commit of [FIRST_COMMIT, SECOND_COMMIT]) {
      const html = served(commit);
      expect(html).toContain(`<meta name="paperclip-build-commit" content="${commit}" />`);
      loadPage(html);
      expect(browserBuildCommit()).toBe(commit);
    }
    const firstJs = (await readdir(path.join(outDir, "assets"))).filter((name) => name.endsWith(".js"));
    const compiled = await Promise.all(firstJs.map((name) => readFile(path.join(outDir, "assets", name), "utf8")));
    expect(compiled.some((source) => source.includes(FIRST_COMMIT))).toBe(false);
  }, 900_000);
});
