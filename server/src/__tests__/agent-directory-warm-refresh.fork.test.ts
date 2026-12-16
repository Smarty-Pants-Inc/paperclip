// test-budget:allow-standalone-db: fork-only caught RED; the owning suite (agent-directory-remote-checkpoint-lock.test.ts) is an upstream file that fork cases may not extend
import fs from "node:fs/promises";
import os from "node:os";
import path from "node:path";
import { randomUUID } from "node:crypto";
import { spawn } from "node:child_process";
import { afterAll, afterEach, beforeAll, beforeEach, describe, expect, it, vi } from "vitest";
import type { CommandManagedRuntimeRunner } from "@paperclipai/adapter-utils/command-managed-runtime";
import { eq } from "drizzle-orm";
import { agents, authUsers, closeFileStorageDb, companies, companyMemberships, createDb, environmentLeases, environments, heartbeatRuns,
  principalPermissionGrants } from "@paperclipai/db";
import { startEmbeddedPostgresTestDatabase } from "./helpers/embedded-postgres.js";
import { agentInstructionWorkingCopyService } from "../services/agent-instruction-working-copies.js";
import { resolveManagedInstructionsRoot } from "../services/agent-instructions.js";
import { AgentDirectoryReuseInvalidatedError } from "../services/agent-directory-working-copies.js";

// One agent, two conversations. The chat holds a warm Runner whose agent-files copy lives in the sandbox. Another task
// of the same agent saves a note into the agent's files. The chat's next message used to find the canonical files
// changed and retire its live Runner (a relaunch, a provider restore and a full re-copy: several seconds on a remote
// sandbox). The Runner holds only the entry file's text; any other file is read from disk when used.
// So a change that leaves the entry file alone is delivered into the live copy and the Runner is kept.
describe("warm agent files after another conversation's save", () => {
  let database: Awaited<ReturnType<typeof startEmbeddedPostgresTestDatabase>>;
  let db: ReturnType<typeof createDb>;
  let home: string, companyId: string, agentId: string, userId: string, root: string, remoteCwd: string, environmentId: string;
  const entryFile = "AGENTS.md";
  let failRead = false;
  let failedReads = 0;
  let sandboxCommands = 0;
  // Hooks around the refresh's one apply command in the sandbox.
  let beforeApply: (() => Promise<void>) | undefined;
  let afterApply: (() => Promise<void>) | undefined;
  let applyExit: number | undefined;
  let failReadAfterApply = false;
  // Instead of the apply, the provider reports a timeout: "late" keeps the delivered files and does not run it (it
  // starts later), "ran" runs it first, "decided" leaves a decided-but-not-done marker as a hung program would.
  let timeOutApply: "late" | "ran" | "decided" | undefined;
  let lateApply: string | undefined;
  let applied = false;

  // The sandbox runner runs the real commands in a local directory standing in for the sandbox.
  const runner: CommandManagedRuntimeRunner = {
    execute: async input => {
      sandboxCommands += 1;
      const startedAt = new Date().toISOString();
      const env = { ...process.env, ...input.env };
      const args = [...(input.args ?? [])];
      // The refresh's apply command (its earlier shape copied the delivered files with `cp -R -p`).
      const isApply = args.some(arg => arg.includes("refresh-stage-") || arg.includes("cp -R -p --"));
      if (isApply && timeOutApply) {
        applied = true;
        const script = args[1] ?? "";
        const delivered = /' '([^']+)' '([^']+)' (\d+)$/.exec(script);
        if (!delivered) throw new Error("apply command shape changed");
        const ops = JSON.parse(await fs.readFile(path.join(delivered[1]!, "ops.json"), "utf8")) as { nonce: string };
        if (timeOutApply === "late") {
          const kept = path.join(home, `late-apply-${randomUUID()}`);
          await fs.cp(delivered[1]!, kept, { recursive: true });
          lateApply = script.replace(`'${delivered[1]}'`, `'${kept}'`);
        } else if (timeOutApply === "ran") {
          await new Promise<void>(resolve => spawn("sh", ["-c", script], { cwd: input.cwd, env }).on("close", () => resolve()));
        } else {
          await fs.mkdir(path.join(delivered[2]!, ".paperclip-runtime", `refresh-decision-${ops.nonce}`), { recursive: true });
        }
        return { exitCode: null, signal: null, timedOut: true, stdout: "", stderr: "", pid: null, startedAt };
      }
      if (isApply) {
        applied = true;
        await beforeApply?.();
        if (applyExit !== undefined) return { exitCode: applyExit, signal: null, timedOut: false, stdout: "", stderr: "apply failed", pid: null, startedAt };
      }
      if ((failRead || (failReadAfterApply && applied)) && args.some(arg => arg.includes("--checkpoint"))) {
        failedReads += 1;
        return { exitCode: 1, signal: null, timedOut: false, stdout: "", stderr: "copy unreadable", pid: null, startedAt };
      }
      // Pass stdin through the child's stdin (an environment variable cannot carry a multi-megabyte upload).
      const result = await new Promise<Awaited<ReturnType<CommandManagedRuntimeRunner["execute"]>>>(resolve => {
        const child = spawn(input.command, args, { cwd: input.cwd, env, timeout: input.timeoutMs });
        let stdout = "", stderr = "";
        child.stdout.on("data", chunk => { stdout += chunk; });
        child.stderr.on("data", chunk => { stderr += chunk; });
        child.on("error", error => resolve({ exitCode: 1, signal: null, timedOut: false, stdout, stderr: stderr + String(error), pid: null, startedAt }));
        child.on("close", (code, signal) => resolve({ exitCode: code ?? 1, signal, timedOut: false, stdout, stderr, pid: null, startedAt }));
        child.stdin.on("error", () => undefined);
        child.stdin.end(input.stdin ?? "");
      });
      if (isApply) await afterApply?.();
      return result;
    },
  };

  async function warmRemoteRun(reuseRunId?: string) {
    const executionTarget = { kind: "remote" as const, transport: "sandbox" as const, environmentId, leaseId: randomUUID(), remoteCwd, runner };
    const runId = randomUUID();
    await db.insert(heartbeatRuns).values({ id: runId, companyId, agentId, invocationSource: "on_demand", responsibleUserId: userId });
    await db.insert(environmentLeases).values({ id: executionTarget.leaseId, companyId, environmentId,
      heartbeatRunId: runId, provider: "daytona", providerLeaseId: "warm-refresh-fixture-allocation" });
    const copies = agentInstructionWorkingCopyService(db);
    const copy = (await copies.prepare({ companyId, agentId, runId, cwd: home, target: executionTarget, warm: true, reuseRunId }))!;
    return { copies, copy, executionTarget };
  }

  // The chat's first turn ends: its warm copy is checkpointed and kept for the next message.
  async function warmChat() {
    const chat = await warmRemoteRun();
    expect(await chat.copies.checkpointWarm({ companyId, runId: chat.copy.runId, target: chat.executionTarget }))
      .toMatchObject({ state: "warm_saved", errorCode: null });
    return chat;
  }

  // Another task of the same agent edits its own warm copy and saves it at its turn end.
  async function otherTaskSaves(file: string, text: string, remove?: string, options: { mode?: number; emptyDir?: string } = {}) {
    const other = await warmRemoteRun();
    await fs.mkdir(path.dirname(path.join(other.copy.executionRoot, file)), { recursive: true });
    await fs.writeFile(path.join(other.copy.executionRoot, file), text);
    if (options.mode !== undefined) await fs.chmod(path.join(other.copy.executionRoot, file), options.mode);
    if (options.emptyDir) await fs.mkdir(path.join(other.copy.executionRoot, options.emptyDir));
    if (remove) await fs.rm(path.join(other.copy.executionRoot, remove));
    const saved = await other.copies.checkpointWarm({ companyId, runId: other.copy.runId, target: other.executionTarget });
    expect(saved, JSON.stringify({ code: saved?.errorCode, message: saved?.errorMessage }))
      .toMatchObject({ state: "warm_saved", errorCode: null, receipt: { checkpointState: "saved" } });
    expect(await fs.readFile(path.join(root, file), "utf8")).toBe(text);
    return saved!;
  }

  // The refresh's time settings, loaded on use so the other cases run where the refresh does not exist yet.
  const refreshTuning = async () => (await import("../services/agent-directory-refresh.js")).warmRefreshApply;

  beforeAll(async () => {
    database = await startEmbeddedPostgresTestDatabase("warm-agent-files-refresh-");
    db = createDb(database.connectionString);
  }, 90_000);
  afterAll(async () => {
    if (db) { await closeFileStorageDb(db, 1); await db.$client.end({ timeout: 1 }); }
    await database?.cleanup();
  });
  beforeEach(async () => {
    failRead = false;
    failedReads = 0;
    beforeApply = undefined; afterApply = undefined; applyExit = undefined; failReadAfterApply = false; applied = false;
    timeOutApply = undefined; lateApply = undefined;
    home = await fs.realpath(await fs.mkdtemp(path.join(os.tmpdir(), "warm-agent-files-refresh-")));
    vi.stubEnv("PAPERCLIP_HOME", home);
    vi.stubEnv("PAPERCLIP_EPHEMERAL_SERVER", "true");
    companyId = randomUUID(); agentId = randomUUID(); userId = randomUUID(); environmentId = randomUUID();
    root = resolveManagedInstructionsRoot({ id: agentId, companyId, name: "Assistant", adapterConfig: {} });
    remoteCwd = path.join(home, "remote-task");
    await fs.mkdir(remoteCwd, { recursive: true });
    await db.insert(companies).values({ id: companyId, name: "Warm agent files refresh", issuePrefix: randomUUID().slice(0, 8) });
    await db.insert(authUsers).values({ id: userId, name: "Owner", email: `${userId}@example.test`, createdAt: new Date(), updatedAt: new Date() });
    await db.insert(agents).values({ id: agentId, companyId, name: "Assistant", adapterType: "paperclip_runner",
      adapterConfig: { provider: "pi_rpc", instructionsBundleMode: "managed", instructionsRootPath: root, instructionsEntryFile: entryFile } });
    await db.insert(companyMemberships).values([
      { companyId, principalType: "user", principalId: userId, membershipRole: "operator" },
      { companyId, principalType: "agent", principalId: agentId, membershipRole: "member" },
    ]);
    await db.insert(principalPermissionGrants).values({ companyId, principalType: "user", principalId: userId,
      permissionKey: "agents:configure", scope: { agentIds: [agentId] } });
    await db.insert(environments).values({ id: environmentId, name: `Warm refresh fixture ${environmentId}`, driver: "sandbox" });
    await fs.mkdir(root, { recursive: true });
    await fs.writeFile(path.join(root, entryFile), "# Policy\n");
    await fs.writeFile(path.join(root, "old-note.md"), "old note\n");
  });
  afterEach(async () => {
    await refreshTuning().then(tuning => { tuning.budgetMs = 30_000; tuning.doneWaitSec = 10; }, () => undefined);
    vi.unstubAllEnvs();
    await fs.rm(home, { recursive: true, force: true });
  });

  it("delivers another conversation's saved note into the live warm copy and keeps it for the next message", async () => {
    const chat = await warmChat();
    await otherTaskSaves("memory/notes.md", "saved by another task\n");
    const saved = await otherTaskSaves("memory/second.md", "and a second save that removed old-note.md\n", "old-note.md");
    const canonical = (await chat.copies.get(companyId, saved.runId))!;
    // The reservation's check keeps the warm owner: the entry file did not change.
    expect(await chat.copies.canReuseWarm(companyId, agentId, chat.copy.runId)).toBe(true);
    // The next message takes the same live copy over, now holding the saved files.
    const next = await warmRemoteRun(chat.copy.runId);
    expect(next.copy.executionRoot).toBe(chat.copy.executionRoot);
    expect(await fs.readFile(path.join(chat.copy.executionRoot, "memory/notes.md"), "utf8")).toBe("saved by another task\n");
    expect(await fs.readFile(path.join(chat.copy.executionRoot, "memory/second.md"), "utf8")).toBe("and a second save that removed old-note.md\n");
    await expect(fs.stat(path.join(chat.copy.executionRoot, "old-note.md"))).rejects.toMatchObject({ code: "ENOENT" });
    expect(await fs.readFile(path.join(chat.copy.executionRoot, entryFile), "utf8")).toBe("# Policy\n");
    expect(canonical.baseHash).not.toBe(chat.copy.baseHash);
    // Its base is the canonical files now, so its own next save claims nothing of the other task's.
    const latest = (await next.copies.get(companyId, next.copy.runId))!;
    expect(latest.baseHash).toBe(canonical.baseHash);
    expect(await next.copies.checkpointWarm({ companyId, runId: next.copy.runId, target: next.executionTarget }))
      .toMatchObject({ state: "warm_saved", errorCode: null, receipt: { checkpointState: "unchanged" } });
    // And a later edit of its own is saved on top of the other task's files.
    await fs.writeFile(path.join(next.copy.executionRoot, "memory/chat.md"), "the chat's own note\n");
    expect(await next.copies.checkpointWarm({ companyId, runId: next.copy.runId, target: next.executionTarget }))
      .toMatchObject({ state: "warm_saved", errorCode: null, receipt: { checkpointState: "saved" } });
    expect(await fs.readFile(path.join(root, "memory/chat.md"), "utf8")).toBe("the chat's own note\n");
    expect(await fs.readFile(path.join(root, "memory/notes.md"), "utf8")).toBe("saved by another task\n");
    await expect(fs.stat(path.join(root, "old-note.md"))).rejects.toMatchObject({ code: "ENOENT" });
  });

  // A task that keeps a long running record rewrites a 2.1 MB record and two handoffs (2.7 MB) at each save. Only those
  // files move, and the handoff's time is printed for the record (a local stand-in for the sandbox).
  it("delivers a multi-megabyte save of a few files and keeps the copy", async () => {
    const chat = await warmChat();
    const big = (size: number, seed: string) => seed.repeat(Math.ceil(size / seed.length)).slice(0, size);
    const other = await warmRemoteRun();
    await fs.writeFile(path.join(other.copy.executionRoot, "task-record.md"), big(2_126_184, "record line\n"));
    await fs.writeFile(path.join(other.copy.executionRoot, "task-handoff.md"), big(469_560, "handoff line\n"));
    await fs.writeFile(path.join(other.copy.executionRoot, "handoff-latest.md"), big(155_416, "latest line\n"));
    expect(await other.copies.checkpointWarm({ companyId, runId: other.copy.runId, target: other.executionTarget }))
      .toMatchObject({ state: "warm_saved", errorCode: null, receipt: { checkpointState: "saved" } });
    const started = performance.now();
    const commandsBefore = sandboxCommands;
    expect(await chat.copies.canReuseWarm(companyId, agentId, chat.copy.runId)).toBe(true);
    const next = await warmRemoteRun(chat.copy.runId);
    const elapsed = performance.now() - started;
    console.log(`warm refresh of a 2.7 MB save: ${elapsed.toFixed(0)} ms and ${sandboxCommands - commandsBefore} sandbox commands (local stand-in)`);
    expect(next.copy.executionRoot).toBe(chat.copy.executionRoot);
    expect((await fs.stat(path.join(chat.copy.executionRoot, "task-record.md"))).size).toBe(2_126_184);
  });

  it("delivers a new empty directory and keeps a saved file's mode", async () => {
    const chat = await warmChat();
    await otherTaskSaves("shared.md", "group writable\n", undefined, { mode: 0o664, emptyDir: "archive" });
    const next = await warmRemoteRun(chat.copy.runId);
    expect(next.copy.executionRoot).toBe(chat.copy.executionRoot);
    expect((await fs.stat(path.join(chat.copy.executionRoot, "archive"))).isDirectory()).toBe(true);
    expect((await fs.stat(path.join(chat.copy.executionRoot, "shared.md"))).mode & 0o777).toBe(0o664);
  });

  it("keeps today's retirement for a provider other than Pi", async () => {
    await db.update(agents).set({ adapterConfig: { provider: "codex", instructionsBundleMode: "managed", instructionsRootPath: root,
      instructionsEntryFile: entryFile } }).where(eq(agents.id, agentId));
    const chat = await warmChat();
    await otherTaskSaves("memory/notes.md", "saved by another task\n");
    expect(await chat.copies.canReuseWarm(companyId, agentId, chat.copy.runId)).toBe(false);
    await expect(warmRemoteRun(chat.copy.runId)).rejects.toBeInstanceOf(AgentDirectoryReuseInvalidatedError);
    await expect(fs.stat(path.join(chat.copy.executionRoot, "memory/notes.md"))).rejects.toMatchObject({ code: "ENOENT" });
  });

  // Never-OK guard: an edit the sandbox makes between the proof and the apply is never overwritten or deleted.
  it("changes nothing when the sandbox edits a delivered path after the proof, and the edit is still saved", async () => {
    const chat = await warmChat();
    await otherTaskSaves("old-note.md", "old note, edited by another task\n");
    beforeApply = async () => { await fs.writeFile(path.join(chat.copy.executionRoot, "old-note.md"), "edited in the sandbox just now\n"); };
    await expect(warmRemoteRun(chat.copy.runId)).rejects.toBeInstanceOf(AgentDirectoryReuseInvalidatedError);
    expect(applied).toBe(true);
    expect(await fs.readFile(path.join(chat.copy.executionRoot, "old-note.md"), "utf8")).toBe("edited in the sandbox just now\n");
    // The retirement collects the copy: the sandbox's edit is saved, as any unsaved edit is today.
    await chat.copies.collectStopped({ companyId, runId: chat.copy.runId, target: chat.executionTarget });
    expect(await fs.readFile(path.join(root, "old-note.md"), "utf8")).toBe("edited in the sandbox just now\n");
  });

  // Never-OK guard: a refresh that fails part-way never lets the retirement's collection write a delivered file over a
  // newer save of the other conversation.
  it("after a part-way refresh, the collection keeps a newer save of a delivered file", async () => {
    const chat = await warmChat();
    await otherTaskSaves("memory/notes.md", "v2 from another task\n");
    await otherTaskSaves("memory/second.md", "v2 second\n");
    // The apply lands memory/notes.md, but the copy then reads differently from the saved files at another path.
    afterApply = async () => { await fs.writeFile(path.join(chat.copy.executionRoot, "memory/second.md"), "half written\n"); };
    await expect(warmRemoteRun(chat.copy.runId)).rejects.toBeInstanceOf(AgentDirectoryReuseInvalidatedError);
    afterApply = undefined;
    expect(await fs.readFile(path.join(chat.copy.executionRoot, "memory/notes.md"), "utf8")).toBe("v2 from another task\n");
    // Another save lands before the retirement collects the chat's copy.
    const third = await warmRemoteRun();
    await fs.writeFile(path.join(third.copy.executionRoot, "memory/notes.md"), "v3 newer save\n");
    expect(await third.copies.checkpointWarm({ companyId, runId: third.copy.runId, target: third.executionTarget }))
      .toMatchObject({ state: "warm_saved", errorCode: null });
    const collected = await chat.copies.collectStopped({ companyId, runId: chat.copy.runId, target: chat.executionTarget });
    expect(collected?.errorCode ?? null).toBeNull();
    // The delivered v2 is not this conversation's change: the newer save stays.
    expect(await fs.readFile(path.join(root, "memory/notes.md"), "utf8")).toBe("v3 newer save\n");
  });

  // Never-OK guard: an apply the server stopped waiting for cannot change the copy after the server has read it.
  it("changes nothing once the apply's time budget is spent, and leaves no staging behind", async () => {
    const chat = await warmChat();
    await otherTaskSaves("memory/notes.md", "saved by another task\n");
    (await refreshTuning()).budgetMs = 0;
    await expect(warmRemoteRun(chat.copy.runId)).rejects.toBeInstanceOf(AgentDirectoryReuseInvalidatedError);
    expect(applied).toBe(true);
    await expect(fs.stat(path.join(chat.copy.executionRoot, "memory/notes.md"))).rejects.toMatchObject({ code: "ENOENT" });
    const runtime = await fs.readdir(path.join(chat.copy.executionRoot, ".paperclip-runtime")).catch(() => [] as string[]);
    expect(runtime.filter(name => name.startsWith("refresh-stage-"))).toEqual([]);
    expect(await chat.copies.collectStopped({ companyId, runId: chat.copy.runId, target: chat.executionTarget }))
      .toMatchObject({ state: "unchanged", errorCode: null });
    expect(await fs.readFile(path.join(root, "memory/notes.md"), "utf8")).toBe("saved by another task\n");
  });

  // Never-OK guard: an apply that starts after the server stopped waiting changes nothing.
  it("cancels an apply the server stopped waiting for, so a late start changes nothing", async () => {
    const chat = await warmChat();
    await otherTaskSaves("memory/notes.md", "saved by another task\n");
    timeOutApply = "late";
    await expect(warmRemoteRun(chat.copy.runId)).rejects.toBeInstanceOf(AgentDirectoryReuseInvalidatedError);
    expect(lateApply).toBeDefined();
    const late = await new Promise<number | null>(resolve => spawn("sh", ["-c", lateApply!], { cwd: remoteCwd }).on("close", code => resolve(code)));
    expect(late).toBe(5);
    await expect(fs.stat(path.join(chat.copy.executionRoot, "memory/notes.md"))).rejects.toMatchObject({ code: "ENOENT" });
    expect(await chat.copies.collectStopped({ companyId, runId: chat.copy.runId, target: chat.executionTarget }))
      .toMatchObject({ state: "unchanged", errorCode: null });
  });

  it("after a timed-out apply that did run, the collection keeps a newer save of a delivered file", async () => {
    const chat = await warmChat();
    await otherTaskSaves("memory/notes.md", "v2 from another task\n");
    timeOutApply = "ran";
    await expect(warmRemoteRun(chat.copy.runId)).rejects.toBeInstanceOf(AgentDirectoryReuseInvalidatedError);
    expect(await fs.readFile(path.join(chat.copy.executionRoot, "memory/notes.md"), "utf8")).toBe("v2 from another task\n");
    const third = await warmRemoteRun();
    await fs.writeFile(path.join(third.copy.executionRoot, "memory/notes.md"), "v3 newer save\n");
    expect(await third.copies.checkpointWarm({ companyId, runId: third.copy.runId, target: third.executionTarget }))
      .toMatchObject({ state: "warm_saved", errorCode: null });
    await chat.copies.collectStopped({ companyId, runId: chat.copy.runId, target: chat.executionTarget });
    expect(await fs.readFile(path.join(root, "memory/notes.md"), "utf8")).toBe("v3 newer save\n");
  });

  it("keeps the copy for recovery and saves nothing when a decided apply never finishes", async () => {
    const chat = await warmChat();
    await otherTaskSaves("memory/notes.md", "saved by another task\n");
    timeOutApply = "decided";
    (await refreshTuning()).doneWaitSec = 1;
    await expect(warmRemoteRun(chat.copy.runId)).rejects.toBeInstanceOf(AgentDirectoryReuseInvalidatedError);
    expect(await chat.copies.get(companyId, chat.copy.runId)).toMatchObject({ state: "unavailable", errorCode: "AGENT_FILES_SAVE_FAILED",
      errorMessage: expect.stringContaining("did not settle (stalled)") });
  });

  it("keeps the copy for recovery and saves nothing when it cannot be read after a failed apply", async () => {
    const chat = await warmChat();
    await otherTaskSaves("memory/notes.md", "saved by another task\n");
    applyExit = 1;
    failReadAfterApply = true;
    await expect(warmRemoteRun(chat.copy.runId)).rejects.toBeInstanceOf(AgentDirectoryReuseInvalidatedError);
    expect(await chat.copies.get(companyId, chat.copy.runId)).toMatchObject({ state: "unavailable", errorCode: "AGENT_FILES_SAVE_FAILED" });
    expect(await fs.readFile(path.join(root, "memory/notes.md"), "utf8")).toBe("saved by another task\n");
  });

  it("still retires the warm owner when the entry file changed", async () => {
    const chat = await warmChat();
    await otherTaskSaves(entryFile, "# Policy\nChanged by another task\n");
    expect(await chat.copies.canReuseWarm(companyId, agentId, chat.copy.runId)).toBe(false);
    await expect(warmRemoteRun(chat.copy.runId)).rejects.toBeInstanceOf(AgentDirectoryReuseInvalidatedError);
    expect(await fs.readFile(path.join(chat.copy.executionRoot, entryFile), "utf8")).toBe("# Policy\n");
  });

  it("still retires when the live copy holds an unsaved edit, and keeps that edit", async () => {
    const chat = await warmChat();
    await fs.writeFile(path.join(chat.copy.executionRoot, "draft.md"), "unsaved by the chat\n");
    await otherTaskSaves("memory/notes.md", "saved by another task\n");
    await expect(warmRemoteRun(chat.copy.runId)).rejects.toBeInstanceOf(AgentDirectoryReuseInvalidatedError);
    expect(await fs.readFile(path.join(chat.copy.executionRoot, "draft.md"), "utf8")).toBe("unsaved by the chat\n");
    await expect(fs.stat(path.join(chat.copy.executionRoot, "memory/notes.md"))).rejects.toMatchObject({ code: "ENOENT" });
  });

  it("still retires when the live copy cannot be read", async () => {
    const chat = await warmChat();
    await otherTaskSaves("memory/notes.md", "saved by another task\n");
    failRead = true;
    await expect(warmRemoteRun(chat.copy.runId)).rejects.toBeInstanceOf(AgentDirectoryReuseInvalidatedError);
    expect(failedReads).toBeGreaterThan(0);
    await expect(fs.stat(path.join(chat.copy.executionRoot, "memory/notes.md"))).rejects.toMatchObject({ code: "ENOENT" });
  });

  it("keeps the warm copy as before when nothing changed", async () => {
    const chat = await warmChat();
    expect(await chat.copies.canReuseWarm(companyId, agentId, chat.copy.runId)).toBe(true);
    const next = await warmRemoteRun(chat.copy.runId);
    expect(next.copy.executionRoot).toBe(chat.copy.executionRoot);
    expect(next.copy.baseHash).toBe(chat.copy.baseHash);
  });
});
