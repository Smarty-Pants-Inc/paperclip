import { randomBytes } from "node:crypto";
import { chmodSync, existsSync, mkdirSync, mkdtempSync, readFileSync, ReadStream, rmSync, writeFileSync } from "node:fs";
import { tmpdir } from "node:os";
import path from "node:path";
import { afterEach, beforeEach, describe, expect, it, vi } from "vitest";
import { createProviderPackLayers } from "../../../scripts/create-provider-pack-archive.mjs";
import { checkProviderPackArchives, PROVIDER_PACK_SCHEMA } from "../../../scripts/runner-image-layout.mjs";

describe("transport archive round trip", () => {
  const idleMs = 400;
  let out: string;
  let cleanup: (() => void) | undefined;

  beforeEach(async () => {
    out = mkdtempSync(path.join(tmpdir(), "runner-archive-timeout-"));
    const pack = path.join(out, "provider-pack");
    mkdirSync(pack);
    writeFileSync(path.join(pack, "provider-pack.json"), JSON.stringify({
      schema: PROVIDER_PACK_SCHEMA, digest: `sha256:${"a".repeat(64)}`,
    }));
    // More than a pipe buffer, and incompressible so it takes many reads.
    writeFileSync(path.join(pack, "payload"), randomBytes(2 * 1024 * 1024));
    for (const file of ["provider-pack.json", "payload"]) chmodSync(path.join(pack, file), 0o644);
    await createProviderPackLayers(pack);
  });

  afterEach(() => {
    cleanup?.();
    cleanup = undefined;
    vi.unstubAllEnvs();
    vi.restoreAllMocks();
    rmSync(out, { recursive: true, force: true });
  });

  // Pause partway through a layer or pace successive reads. The file,
  // zstd decoder and tar stream are real in both cases.
  function paceReads(mode: "stall" | "slow" | "normal") {
    const read = ReadStream.prototype._read;
    let delays = 0;
    let source: ReadStream | undefined;
    vi.spyOn(ReadStream.prototype, "_read").mockImplementation(function (this: ReadStream, size) {
      if (this.path === path.join(out, "provider-pack.archives/0.tar.zst") && this.bytesRead > 0) {
        source = this;
        if (mode === "stall" && this.bytesRead >= 512 * 1024) return;
        if (mode === "slow" && delays++ < 3) {
          setTimeout(() => read.call(this, size), 260);
          return;
        }
      }
      read.call(this, size);
    });
    return () => source;
  }

  it.each([
    ["the archive stops mid-stream", "stall", "exec cat >/dev/null", /0\.tar\.zst stalled for 400 ms after 524288 bytes read/],
    ["tar stops reading", "normal", "kill -STOP $$", /0\.tar\.zst stalled for 400 ms after [1-9]\d* bytes read/],
    ["tar stops after EOF", "normal", "cat >/dev/null; kill -STOP $$", /tar did not exit within 400 ms.*overlay\.tar\.zst.*[1-9]\d* bytes read/],
  ] as const)("cleans up when %s", async (_name, mode, action, expected) => {
    const tar = path.join(out, "tar");
    writeFileSync(tar, `#!/bin/sh
if [ "$1" = --version ]; then echo 'GNU tar'; exit; fi
for destination do :; done
echo "$$" > "$0.pid"
echo "$destination" > "$0.dir"
${action}
`, { mode: 0o755 });
    vi.stubEnv("PATH", `${out}:${process.env.PATH}`);
    const source = paceReads(mode);
    const pid = () => Number(readFileSync(`${tar}.pid`, "utf8"));
    cleanup = () => {
      source()?.destroy();
      if (existsSync(`${tar}.pid`) && pid() > 1) {
        try { process.kill(pid(), "SIGKILL"); } catch { /* already reaped */ }
      }
    };
    const result = await checkProviderPackArchives(out, idleMs);
    expect(result.problems).toEqual([expect.stringMatching(expected)]);
    expect(source()?.closed).toBe(true);
    expect(existsSync(readFileSync(`${tar}.dir`, "utf8").trim())).toBe(false);
    expect(() => process.kill(pid(), 0)).toThrow(/ESRCH/);
    cleanup = undefined;
  });

  it("allows a slow extraction that keeps making progress", async () => {
    const source = paceReads("slow");
    const start = Date.now();
    expect((await checkProviderPackArchives(out, idleMs)).problems).toEqual([]);
    expect(source()?.closed).toBe(true);
    expect(Date.now() - start).toBeGreaterThan(idleMs);
  });
});
