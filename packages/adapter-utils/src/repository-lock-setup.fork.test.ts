import { promises as fs } from "node:fs";
import os from "node:os";
import path from "node:path";
import { afterEach, beforeEach, describe, expect, it, vi } from "vitest";
import { withRepositoriesInUse } from "./repository-lock.js";

// Fork guard for the repository lock: preparing the lock file and its SQLite database is not another
// operation holding the repository, so a free repository whose setup outlasts waitMs is not reported busy.
const wait = (ms: number) => new Promise((resolve) => setTimeout(resolve, ms));
let home: string;

beforeEach(async () => {
  home = await fs.mkdtemp(path.join(os.tmpdir(), "repository-lock-setup-"));
  vi.stubEnv("PAPERCLIP_HOME", home);
  vi.stubEnv("PAPERCLIP_INSTANCE_ID", "default");
});
afterEach(async () => {
  vi.unstubAllEnvs();
  await fs.rm(home, { recursive: true, force: true });
});

describe("repository lock setup", () => {
  it("does not call a free repository busy when preparing its lock takes longer than the wait", async () => {
    const mkdir = fs.mkdir;
    const spy = vi.spyOn(fs, "mkdir").mockImplementation((async (...args: never[]) => {
      await wait(120);
      return await (mkdir as (...given: never[]) => Promise<unknown>)(...args);
    }) as never);
    try {
      expect(await withRepositoriesInUse(["/a"], async () => "done", { waitMs: 40 })).toBe("done");
    } finally {
      spy.mockRestore();
    }
  });
});
