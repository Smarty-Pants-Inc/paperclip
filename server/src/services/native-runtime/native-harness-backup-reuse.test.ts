import { mkdir, mkdtemp, rm, writeFile } from "node:fs/promises";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { afterEach, describe, expect, it } from "vitest";
import type { NativeExecutionInput } from "../../vendor/paperclip-runner/index.js";
import {
  buildNativeHarnessBackupManifestStreamed,
  nativeHarnessBackupReuse,
  verifyNativeHarnessBackupStreamed,
} from "./native-session-executor.js";

const execution = {
  provider: { kind: "codex", model: "gpt-5.6-sol", approvalPolicy: "never" },
  binding: { companyId: "company", runId: "run", issueId: "issue", agentId: "agent", executionWorkspaceId: "workspace" },
  workspace: { cwd: "/workspace", repoUrl: "https://example.test/repo.git", repoRef: "main", branchName: "paperclip/test" },
  session: { normalizedSessionId: "native-session", driverKind: "codex_app_server", protocolVersion: 1, lifecyclePolicy: { mode: "per_turn", idleTimeoutMs: null } },
} as unknown as NativeExecutionInput;

const roots: string[] = [];
afterEach(async () => {
  nativeHarnessBackupReuse.settleMs = 2_000;
  await Promise.all(roots.splice(0).map(root => rm(root, { recursive: true, force: true })));
});

async function backupFixture(files = 40) {
  const root = await mkdtemp(join(tmpdir(), "paperclip-backup-reuse-"));
  roots.push(root);
  const current = join(root, "failover-backups", "current");
  await mkdir(join(current, "runner"), { recursive: true });
  await mkdir(join(current, "codex-home", "sessions"), { recursive: true });
  await writeFile(join(current, "runner", "runner-state.json"), "runner-state");
  for (let index = 0; index < files; index += 1) await writeFile(join(current, "codex-home", "sessions", `thread-${index}.jsonl`), `thread-state-${index}`);
  const manifest = await buildNativeHarnessBackupManifestStreamed({
    backupRoot: current, execution, runnerInstanceId: "runner-1",
    providerSessionIdentity: { providerSessionId: "thread-1", providerBackendSessionId: "session-1", providerSessionIdentity: null },
    sourceProviderLeaseId: "sandbox-1", completedAt: "2026-08-26T00:00:00.000Z",
  });
  await writeFile(join(current, "manifest.json"), JSON.stringify(manifest));
  return { root, current };
}

const verify = async (root: string, reuseUnchanged = true) => {
  let work: Parameters<NonNullable<Parameters<typeof verifyNativeHarnessBackupStreamed>[0]["onWork"]>>[0] | undefined;
  const backup = await verifyNativeHarnessBackupStreamed({ root, execution, runnerInstanceId: "runner-1", reuseUnchanged, onWork: next => { work = next; } });
  return { backup, work: work! };
};

describe("a run start does not hash an unchanged local backup again", () => {
  it("reads no file the second time, and still returns the same verified backup", async () => {
    nativeHarnessBackupReuse.settleMs = 0;
    const { root } = await backupFixture();
    const first = await verify(root);
    expect(first.backup).not.toBeNull();
    expect(first.work.files).toBe(41);
    const second = await verify(root);
    expect(second.backup).toEqual(first.backup);
    expect(second.work).toMatchObject({ files: 0, bytes: 0, directories: 0, reusedDirectories: 2 });
  });

  it("hashes the whole backup again after a file changed since the last verification", async () => {
    nativeHarnessBackupReuse.settleMs = 0;
    const { root, current } = await backupFixture();
    expect((await verify(root)).backup).not.toBeNull();
    await writeFile(join(current, "codex-home", "sessions", "thread-7.jsonl"), "tampered after the last verification");
    const tampered = await verify(root);
    expect(tampered.backup).toBeNull();
    expect(tampered.work.files).toBeGreaterThan(0);
  });

  it("hashes again after a file was added or removed, and for a caller that did not ask to reuse", async () => {
    nativeHarnessBackupReuse.settleMs = 0;
    const { root, current } = await backupFixture();
    expect((await verify(root)).backup).not.toBeNull();
    expect((await verify(root, false)).work.files).toBe(41);
    await writeFile(join(current, "codex-home", "sessions", "extra.jsonl"), "extra");
    const added = await verify(root);
    expect(added.backup).toBeNull();
    expect(added.work.files).toBeGreaterThan(0);
  });

  it("does not trust a hash of entries written moments ago (a later write in the same clock tick keeps its stamp)", async () => {
    const { root } = await backupFixture();
    expect((await verify(root)).backup).not.toBeNull();
    const second = await verify(root);
    expect(second.work).toMatchObject({ files: 41, reusedDirectories: 0 });
  });
});
