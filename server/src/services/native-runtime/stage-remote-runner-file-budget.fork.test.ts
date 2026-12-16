// Fork guard (Smarty-Pants-Inc/paperclip): 616dcf1c gave sandbox sync-in steps
// a size-based time budget. After the upstream merge a runner file small enough
// for the default budget is staged with upstream's single-argument syncIn call;
// a large one must still carry its size-based minimum timeout.
import { mkdtemp, rm, truncate, writeFile } from "node:fs/promises";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { describe, expect, it, vi } from "vitest";
import { stageRemoteRunnerFile } from "./native-session-executor.js";

describe("stageRemoteRunnerFile sync budget", () => {
  it("keeps upstream's default call for a small file and a size-based budget for a large one", async () => {
    const root = await mkdtemp(join(tmpdir(), "runner-stage-budget-"));
    try {
      const small = join(root, "runtime-context.json");
      await writeFile(small, "{}");
      const large = join(root, "provider-pack.tar");
      await writeFile(large, "");
      // Sparse: stat reports 300 MiB without writing it.
      await truncate(large, 300 * 1024 ** 2);
      const syncIn = vi.fn(async () => undefined);
      const target = { kind: "remote", transport: "sandbox", remoteCwd: root } as never;
      await stageRemoteRunnerFile({ target, runner: { execute: vi.fn(), syncIn } as never,
        sourcePath: small, targetPath: "/workspace/runtime-context.json", mode: 0o600 });
      await stageRemoteRunnerFile({ target, runner: { execute: vi.fn(), syncIn } as never,
        sourcePath: large, targetPath: "/workspace/provider-pack.tar", mode: 0o600 });
      expect(syncIn).toHaveBeenCalledTimes(2);
      expect(syncIn.mock.calls[0]).toEqual([[expect.objectContaining({
        files: [expect.objectContaining({ sourcePath: small, kind: "file" })] })]]);
      expect(syncIn.mock.calls[1]).toEqual([[expect.objectContaining({
        files: [expect.objectContaining({ sourcePath: large, kind: "file" })] })],
      { minimumTimeoutMs: 60_000 + 300 * 1_000 }]);
    } finally {
      await rm(root, { recursive: true, force: true });
    }
  });
});
