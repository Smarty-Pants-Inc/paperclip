import { execFileSync } from "node:child_process";
import { createHash, randomUUID } from "node:crypto";
import { lstat, mkdir, mkdtemp, readdir, readFile, realpath, rm, stat, symlink, truncate, writeFile } from "node:fs/promises";
import { tmpdir } from "node:os";
import { dirname, join, resolve } from "node:path";
import { and, eq, sql } from "drizzle-orm";
import { describe, expect, it, vi } from "vitest";
import express from "express";
import request from "supertest";
import { heartbeatRunEvents, heartbeatRuns, issueComments, issues, nativeHarnessBackups, runIdentityContexts,
  storedObjectDeletions, toolApplications, toolConnections, toolInvocations, workspaceOperations } from "@paperclipai/db";
import { logger } from "../middleware/logger.js";
import { getStorageService } from "../storage/index.js";
import { conversationCopyKey, conversationHoldsDeletedContent, noteConversationSource } from "./native-runtime/conversation-copies.fork.js";
import { freshSessionRetryContext } from "./native-runtime/fresh-session-retry-context.js";
import { persistNativeHarnessBackup } from "./native-runtime/native-harness-backup-storage.js";
import { createConnectionContentDeletion } from "./tool-access/connections/content-deletion.js";
import { RUN_CONTENT_DELETED_MARKER } from "./tool-access/connections/run-session-reset.js";
import { createStoredObjectDeletion, requestCompanyStoredObjectDeletion } from "./tool-access/connections/stored-object-deletion.js";
import type { AdapterSandboxExecutionTarget } from "@paperclipai/adapter-utils/execution-target";
import { db, run, seed, useWorkspaceRecoveryFixture } from "./__tests__/workspace-recovery-fixture.js";
import { environmentRunOrchestrator } from "./environment-run-orchestrator.js";
import { environmentService, toEnvironmentLease } from "./environments.js";
import { classifyEnvironmentCapabilities, environmentRuntimeService } from "./environment-runtime.js";
import { recordPersonScopedRead, stampReadTrackedRun } from "./managed-ai-session-personal-use.js";
import { fellBeforeTurn } from "./native-runtime/last-saved-turn.fork.js";
import { createNativeSessionHandoffLoader } from "./native-runtime/native-session-handoff.js";
import { readVerifiedWorkspaceFile } from "./native-runtime/native-runner-file-handoff.js";
import { getRunLogStore } from "./run-log-store.js";
import { createRunOutputSecretStore, createRunSecretRedactionRegistry, runContextWithRedactionHistory } from "./run-secret-redaction.js";
import { recoverRetainedWorkspace } from "./workspace-recovery.js";

const targets = new Map<string, AdapterSandboxExecutionTarget>();
const notice = "The earlier conversation in ";
const noCopy = /There is no copy .*earlier conversation on this task: (.+?)\. The task's comments and documents are all there.*ask whoever gave you the task\./;
const fileEvent = "earlier conversation file";
const token = 'old-"quoted"-secret', env = "environment-value-known-only-to-the-old-turn";
const hash = (id: string) => createHash("sha256").update(id).digest("hex");

describe("a fresh conversation after retained workspace recovery", () => {
  useWorkspaceRecoveryFixture(targets);

  // The tail starts exactly at a record boundary or in the middle of a multibyte tool result.
  function longHistory(lines: string[], exact: boolean) {
    const tool = (text: string) => JSON.stringify({ type: "message", message: { role: "toolResult", content: [{ type: "text", text }] } });
    const last = lines.slice(1).join("\n") + "\n";
    const room = 2 * 1024 * 1024 - Buffer.byteLength(last + tool("recent result ") + "\n");
    return [lines[0], tool("old result " + "🌊".repeat(700_000)), tool("recent result " + (exact ? "~".repeat(room) : "✓")), last].join("\n");
  }

  // Together with token and env, 500 registered values. Put env across the first 64 KiB
  // mark inside a single record, then fill exactly two MiB with whole lines.
  async function busyHistory(companyId: string, runId: string, lines: string[]) {
    const values = Array.from({ length: 498 }, (_, i) => `fixture-value-${i.toString().padStart(4, "0")}`);
    await createRunOutputSecretStore(db).registerAll(companyId, runId, values);
    const head = lines[0] + "\n", tail = lines.slice(1).join("\n") + "\n";
    const row = (text: string) => JSON.stringify({ type: "message", text }) + "\n";
    const first = head + row("begin slice " + "~".repeat(65536 - head.length - row("begin slice ").length - 5) + env + " intact");
    const middle = row("~".repeat(8192 - row("").length)).repeat(246);
    const end = "end slice " + values.at(-1);
    return first + middle + row("~".repeat(2 * 1024 * 1024 - Buffer.byteLength(first + middle + row(end) + tail)) + end) + tail;
  }

  const markEarlierTurns = (companyId: string) => db.update(heartbeatRuns).set({ resultJson: { [RUN_CONTENT_DELETED_MARKER]: new Date().toISOString() } })
    .where(and(eq(heartbeatRuns.companyId, companyId), eq(heartbeatRuns.status, "succeeded")));

  async function cut(fault = "", earlier = 0) {
    const f = await seed(), { runId, companyId, issueId } = f, stopped = fault.startsWith("stopped");
    const { agentId } = await run(runId), runnerInstanceId = randomUUID(), nativeSessionId = randomUUID(), thread = randomUUID();
    const scope = { companyId, issueId, agentId }, before = new Date(Date.now() - 5000);
    await db.update(heartbeatRuns).set({ runnerInstanceId, nativeSessionId, driverKind: "pi_rpc", responsibleUserId: "board",
      createdAt: before, startedAt: before, runnerProfileJson: sql`${heartbeatRuns.runnerProfileJson} || ${JSON.stringify({
        sessionCheckpoint: { providerSessionId: thread, identity: { ...scope, runId, sessionId: nativeSessionId } },
      })}::jsonb` }).where(eq(heartbeatRuns.id, runId));
    await db.insert(heartbeatRunEvents).values([
      { companyId, agentId, runId, seq: 1, eventType: "turn.started" },
      ...stopped ? fault === "stopped in order" ? [{ companyId, agentId, runId, seq: 2, eventType: "turn.cancelled" }] : []
        : [{ companyId, agentId, runId, seq: 2, eventType: "turn.failed", payload: { error: { code: "notification_transport_failed" } } }],
    ]);
    if (stopped) await db.update(heartbeatRuns).set({ status: "cancelled" }).where(eq(heartbeatRuns.id, runId));
    await createRunSecretRedactionRegistry(db).register(companyId, runId, token);
    await createRunOutputSecretStore(db).registerAll(companyId, runId, [env]);
    const id = hash(nativeSessionId), runner = join(f.remote, ".paperclip-runtime/paperclip-runner/sessions", id, "runner");
    const dir = join(runner, "pi-sessions", id), file = join(dir, "session.jsonl");
    await mkdir(dir, { recursive: true });
    const boot = fault === "live" ? (await readFile("/proc/sys/kernel/random/boot_id", "utf8")).trim() : randomUUID();
    await writeFile(join(runner, "runner-process.identity"), `${randomUUID()}\n${process.pid}\n${before.toISOString()}\n${runnerInstanceId}\nlinux:${boot}:1\n`);
    await writeFile(join(runner, "runner-state.json"), JSON.stringify({ runId, runnerInstanceId,
      normalizedSessionId: fault === "session" ? randomUUID() : nativeSessionId }));
    const lines = [JSON.stringify({ type: "session", id: fault === "foreign" ? randomUUID() : thread })];
    for (let n = 0; n < earlier; n++) {
      await db.insert(heartbeatRuns).values({ ...scope, nativeIssueId: issueId, nativeSessionId, runtimeMode: "native", driverKind: "pi_rpc",
        status: "succeeded", responsibleUserId: "board", createdAt: new Date(+before - 3000 + n), startedAt: new Date(+before - 3000 + n), finishedAt: before });
      lines.push(JSON.stringify({ type: "message", message: { role: "user", content: `previous ${n}` } }));
    }
    lines.push(JSON.stringify({ type: "message", message: { role: "toolResult", content: [{ type: "text", text: `sent receipt violet ${token} ${env}` }] } }));
    if (fault === "link") await symlink(join(f.remote, "saved.txt"), file);
    else if (fault === "split") await writeFile(file, Buffer.concat([
      Buffer.from(lines.slice(0, -1).join("\n") + '\n{"text":"torn '), Buffer.from([0xe2]), Buffer.from(`\n${lines.at(-1)}\n`),
    ]));
    else if (fault === "busy") await writeFile(file, await busyHistory(companyId, runId, lines));
    else if (fault === "long") await writeFile(file, longHistory(lines, true) + '{"type":"message","text":"torn');
    else if (fault !== "missing") await writeFile(file, lines.join("\n") + '\n{"type":"message","text":"torn');
    if (fault === "large") await truncate(file, 16 * 1024 * 1024);
    const original = (await run(runId)).contextSnapshot;
    if (fault === "registry") await db.update(heartbeatRuns).set({ contextSnapshot: { issueId, paperclipOutputSecretRedactions: [{}] } }).where(eq(heartbeatRuns.id, runId));
    const target = targets.get(f.lease.id)!;
    const environmentRuntime = environmentRuntimeService(db, { drivers: [{ driver: "sandbox", ...f.runtime,
      acquireRunLease: vi.fn(), releaseRunLease: vi.fn(),
      resolveCapabilities: async () => classifyEnvironmentCapabilities({ verifiedMethods: [], declared: null, narrowing: null }),
      execute: ({ command, args, cwd, env, stdin, timeoutMs }) => target.runner!.execute({ command, args, cwd, env, stdin, timeoutMs }),
    }] });
    if (fault === "deleted") await markEarlierTurns(companyId);
    if (fault === "slow") {
      const execute = target.runner!.execute.bind(target.runner);
      vi.spyOn(target.runner!, "execute").mockImplementation(async input => {
        if (input.args?.[1]?.includes("runner-state.json")) await new Promise(resolve => setTimeout(resolve, 5_000)); // test-budget:allow-sleep: longer than the four real seconds that the copy used to have
        return execute(input);
      });
    }
    await recoverRetainedWorkspace({ ...f.input, environmentRuntime });
    // Restore the registry before the normal fresh handoff, which itself refuses unreadable masks.
    if (fault === "registry") await db.update(heartbeatRuns).set({ contextSnapshot: original }).where(eq(heartbeatRuns.id, runId));
    expect(await readFile(join(f.host, "saved.txt"), "utf8")).toBe("finished work\n");
    const [saved] = await db.select().from(workspaceOperations).where(and(eq(workspaceOperations.companyId, companyId),
      eq(workspaceOperations.heartbeatRunId, runId), eq(workspaceOperations.phase, "workspace_finalize")));
    expect(JSON.stringify(saved?.metadata)).not.toContain("violet");
    return { ...f, ...scope, target, outcome: saved?.metadata?.earlierConversation };
  }

  // Publish through the real archive, encryption and read-back path. Neither the old box nor
  // a workspace recovery receipt is available when the next conversation opens.
  async function answered(fault = "") {
    const f = await seed("native", false), { companyId, issueId, runId, remote } = f;
    const { agentId } = await run(runId), nativeSessionId = randomUUID(), runnerInstanceId = randomUUID(), thread = randomUUID();
    const identity = { companyId, agentId, issueId, runId, sessionId: nativeSessionId };
    const startedAt = new Date(Date.now() - 5000);
    await db.update(heartbeatRuns).set({ status: fault === "stopped" ? "cancelled" : "succeeded", errorCode: null, createdAt: startedAt, startedAt, driverKind: "pi_rpc",
      nativeSessionId, runnerInstanceId, responsibleUserId: "board", resultJson: fault === "deleted" ? { [RUN_CONTENT_DELETED_MARKER]: true } : {},
      contextSnapshot: { issueId, ...(fault === "policy" ? { executionPolicy: { trustPreset: "low_trust_review" } } : {}) },
      runnerProfileJson: { sessionCheckpoint: { providerSessionId: thread, identity: { ...identity,
        ...(fault === "agent" ? { agentId: randomUUID() } : {}), ...(fault === "company" ? { companyId: randomUUID() } : {}) } } },
    }).where(eq(heartbeatRuns.id, runId));
    await db.insert(heartbeatRunEvents).values(["turn.started", ["cancelled", "stopped"].includes(fault) ? "turn.cancelled" : "turn.completed"]
      .map((eventType, seq) => ({ companyId, agentId, runId, seq: seq + 1, eventType, sourceInstanceId: runnerInstanceId, sourceEventId: randomUUID() })));
    await createRunSecretRedactionRegistry(db).register(companyId, runId, token);
    await createRunOutputSecretStore(db).registerAll(companyId, runId, [env]);
    const dir = join(remote, "runner/pi-sessions", hash(fault === "path" ? randomUUID() : nativeSessionId));
    await mkdir(dir, { recursive: true });
    await writeFile(join(remote, "manifest.json"), JSON.stringify({ schema: "paperclip.native-harness-backup.v1", providerKind: "pi_rpc",
      driverKind: "pi_rpc", normalizedSessionId: nativeSessionId, runnerInstanceId: fault === "runner" ? randomUUID() : runnerInstanceId, completedAt: new Date().toISOString(),
      providerSessionIdentity: { providerSessionId: fault === "manifest" ? randomUUID() : thread } }));
    await writeFile(join(remote, "runner/runner-state.json"), JSON.stringify({ runId: fault === "state" ? randomUUID() : runId,
      normalizedSessionId: nativeSessionId, runnerInstanceId, lifecycle: "suspended" }));
    if (fault !== "marker") await writeFile(join(remote, "runner/runner-process.identity"), `${randomUUID()}\n123\n${startedAt.toISOString()}\n${runnerInstanceId}\n`);
    const rows = [{ type: "session", id: fault === "header" ? randomUUID() : thread },
      { type: "message", message: { role: "toolResult", content: [{ type: "text", text: `sent receipt indigo ${token} ${env}` }],
        apiKey: "hidden-credential", ...(fault === "key" ? { [env]: true } : {}), ...(fault === "pem" ? { text: "-----BEGIN PRIVATE KEY-----" } : {}) } },
      { type: "message", message: { role: "assistant", content: [{ type: "text", text: "I sent the receipt." }] } }];
    const lines = rows.map(row => JSON.stringify(row));
    if (fault === "middle" || fault === "end") {
      lines[2] = JSON.stringify({ type: "message", message: { role: "assistant", content: `I sent the receipt. ${env}` } });
      lines.splice(fault === "middle" ? 2 : 3, 0, `{"type":"message","text":"torn ${env}`);
    }
    if (fault === "long-header") lines[0] = JSON.stringify({ type: "session", id: randomUUID() });
    if (fault === "long-key") lines.push(JSON.stringify({ type: "message", [env]: true }));
    await writeFile(join(dir, "session.jsonl"), fault === "busy" ? await busyHistory(companyId, runId, lines)
      : fault.startsWith("long") ? longHistory(lines, false) : lines.join("\n") + "\n");
    const saved = await persistNativeHarnessBackup({ db, storage: getStorageService(), root: remote, scopeDigest: hash(runId),
      owner: { kind: "offline_migration", companyId, issueId, runId, writersStopped: true } });
    if (fault === "ambiguous") await persistNativeHarnessBackup({ db, storage: getStorageService(), root: remote, scopeDigest: hash(nativeSessionId),
      owner: { kind: "offline_migration", companyId, issueId, runId, writersStopped: true } });
    await rm(remote, { recursive: true });
    if (fault === "generation") await db.update(issues).set({ conversationAgentId: agentId, conversationUserId: "board", conversationState: "active", conversationSessionGeneration: 2 }).where(eq(issues.id, issueId));
    if (fault === "private") await db.update(issues).set({ visibility: "private", responsibleUserId: "someone-else" }).where(eq(issues.id, issueId));
    if (fault === "reset") {
      const [boundary] = await db.insert(issueComments).values({ companyId, issueId, authorType: "user", authorUserId: "board", body: "/new" }).returning();
      await db.update(issues).set({ conversationBoundaryCommentId: boundary!.id }).where(eq(issues.id, issueId));
    }
    if (fault === "task" || fault === "superseded" || fault === "digest") await db.update(nativeHarnessBackups).set(
      fault === "task" ? { issueId: randomUUID() } : fault === "superseded" ? { status: "superseded" }
        : { reference: sql`${nativeHarnessBackups.reference} || ${JSON.stringify({ sha256: hash("different") })}::jsonb` }
    ).where(eq(nativeHarnessBackups.id, saved.id));
    return { ...f, agentId, target: targets.get(f.lease.id)! };
  }

  type Source = Awaited<ReturnType<typeof answered>>;
  async function fresh(f: Source, options: { elsewhere?: boolean; tmpInWorkspace?: boolean; person?: string; author?: string; restricted?: boolean; previousRunId?: string } = {}) {
    const { companyId, agentId, issueId } = f, runId = randomUUID(), responsibleUserId = options.person ?? "board";
    const remoteCwd = options.elsewhere ? `${f.remote}-new` : f.remote;
    await mkdir(remoteCwd, { recursive: true });
    // Only the sandbox process sees this temporary directory, not the server.
    const sandboxTmp = options.tmpInWorkspace ? join(remoteCwd, "tmp") : `${remoteCwd}-tmp`;
    await mkdir(sandboxTmp, { recursive: true });
    const tmp = await realpath(sandboxTmp);
    const { clearEarlierConversations } = await import("./native-runtime/earlier-conversation-files.fork.js");
    const [conversationStage = "", conversationFolder] = execFileSync(process.execPath, ["-e", clearEarlierConversations, "--", remoteCwd],
      { env: { TMPDIR: tmp }, encoding: "utf8" }).split("\n");
    const target: AdapterSandboxExecutionTarget = { ...f.target, remoteCwd, conversationStage, conversationFolder, runner: {
      execute: command => f.target.runner!.execute({ ...command, env: { ...command.env, TMPDIR: tmp } }),
    } };
    const [comment] = await db.insert(issueComments).values({ companyId, issueId, authorType: "user", authorUserId: options.author ?? responsibleUserId,
      body: "What was the receipt?" }).returning();
    const context = { issueId, wakeCommentId: comment!.id, previousRunId: options.previousRunId, ...(options.restricted ? { executionPolicy: { trustPreset: "low_trust_review" } } : {}) };
    const [next] = await db.insert(heartbeatRuns).values({ companyId, issueId, nativeIssueId: issueId, agentId, id: runId, responsibleUserId,
      status: "running", runtimeMode: "native", driverKind: "pi_rpc", nativeSessionId: randomUUID(), startedAt: new Date(), contextSnapshot: context }).returning();
    const load = createNativeSessionHandoffLoader({ db, companyId, agentId, issueId, responsibleUserId, before: next!.createdAt, excludeCommentIds: [comment!.id] });
    let cleanup = async () => {};
    const info = vi.spyOn(logger, "info");
    try {
      const prompt = await load({ runId, context, target, onCleanup: (remove: () => Promise<void>) => { cleanup = remove; } });
      const logs = info.mock.calls.filter(([, message]) => message === fileEvent);
      return { prompt: prompt ?? "", file: join(tmp, "paperclip-earlier", conversationStage, `${f.runId}.jsonl`), remoteCwd, target, runId, cleanup, logs };
    } finally { info.mockRestore(); }
  }

  it("keeps the letter out of an unfiltered archive restored for someone else after a second stop", async () => {
    const f = await cut(), first = await fresh(f, { elsewhere: true });
    // Prove delivery on both versions before losing the box without running cleanup.
    const sent = /The earlier conversation in (.+?\.jsonl) /.exec(first.prompt);
    expect(sent).not.toBeNull();
    expect(await readFile(resolve(first.remoteCwd, sent![1]!), "utf8")).toContain("sent receipt violet");
    await writeFile(join(first.remoteCwd, "draft"), "work to keep");
    await db.update(heartbeatRuns).set({ status: "interrupted", finishedAt: new Date() }).where(eq(heartbeatRuns.id, first.runId));
    const archive = execFileSync("tar", ["-cf", "-", "-C", first.remoteCwd, "."]);
    const restored = `${first.remoteCwd}-restored`;
    await mkdir(restored);
    execFileSync("tar", ["-xf", "-", "-C", restored], { input: archive });
    const other = await fresh({ ...f, remote: restored }, { person: "another" });
    expect(other.prompt).not.toContain(notice);
    expect(await readFile(join(restored, "draft"), "utf8")).toBe("work to keep");
    for (const file of await readdir(restored, { recursive: true, withFileTypes: true })) {
      if (file.isFile()) expect((await readFile(join(file.parentPath, file.name))).includes("sent receipt violet")).toBe(false);
    }
    expect(archive.includes("sent receipt violet")).toBe(false);
  });

  it.each(["file", "link"] as const)("a %s at the place of the temporary directory doesn't stop a start, and is left alone", async kind => {
    const { clearEarlierConversations } = await import("./native-runtime/earlier-conversation-files.fork.js");
    const root = await realpath(await mkdtemp(join(tmpdir(), "foreign-earlier-"))), place = join(root, "paperclip-earlier");
    try {
      await mkdir(join(root, "work"));
      if (kind === "file") await writeFile(place, "theirs"); else await symlink(join(root, "work"), place);
      expect(execFileSync(process.execPath, ["-e", clearEarlierConversations, "--", join(root, "work")], { env: { TMPDIR: root }, encoding: "utf8" })).toBe("");
      expect((await lstat(place)).isSymbolicLink()).toBe(kind === "link");
      if (kind === "file") expect(await readFile(place, "utf8")).toBe("theirs");
    } finally { await rm(root, { recursive: true, force: true }); }
  });

  it.each(["answered", "cut"])("checks the opener as well as the last accepted steering on the %s turn", async kind => {
    const f = kind === "answered" ? await answered() : await cut();
    const { companyId, runId } = f;
    await db.insert(runIdentityContexts).values([
      { companyId, runId, revision: 1, responsibleUserId: "ben", cause: "instruction", correlationId: "open", status: "accepted" },
      { companyId, runId, revision: 2, responsibleUserId: "board", cause: "steering", correlationId: "steer", status: "accepted" },
    ]);
    const next = await fresh(f);
    expect(next.logs).toEqual([[{ runId: next.runId, reason: "other_person" }, fileEvent]]);
    await expect(readFile(next.file)).rejects.toMatchObject({ code: "ENOENT" });
  });

  it("keeps a single-person last turn even if somebody else wrote earlier", async () => {
    const f = await cut("", 1);
    const earlier = await db.update(heartbeatRuns).set({ responsibleUserId: "ben" })
      .where(and(eq(heartbeatRuns.issueId, f.issueId), eq(heartbeatRuns.status, "succeeded"))).returning({ id: heartbeatRuns.id });
    // Read tracking was on for that turn and it read nothing privately; an untracked one would withhold the file, as it does a resume.
    for (const { id } of earlier) await stampReadTrackedRun(db, { companyId: f.companyId, runId: id });
    const next = await fresh(f);
    expect(next.prompt).toContain(next.file);
    await next.cleanup();
  });

  it("checks the reset boundary again after fetching a cut copy", async () => {
    const f = await cut(), store = getStorageService(), get = store.getObject.bind(store);
    const spy = vi.spyOn(store, "getObject").mockImplementation(async (...args) => {
      const response = await get(...args);
      if (String(args[1]).includes("workspace-recovery/conversations/")) {
        const [boundary] = await db.insert(issueComments).values({ companyId: f.companyId, issueId: f.issueId,
          authorType: "user", authorUserId: "board", body: "/new" }).returning();
        await db.update(issues).set({ conversationBoundaryCommentId: boundary!.id }).where(eq(issues.id, f.issueId));
      }
      return response;
    });
    try {
      const next = await fresh(f);
      expect(next.logs).toEqual([[{ runId: next.runId, reason: "reset" }, fileEvent]]);
      await expect(readFile(next.file)).rejects.toMatchObject({ code: "ENOENT" });
    } finally { spy.mockRestore(); }
  });

  it("counts a helper once without logging the reader or the file name", async () => {
    const f = await answered();
    const next = await fresh({ ...f, target: { ...f.target, runnerTask: async () => null } });
    expect(next.prompt).not.toContain(notice);
    expect(next.logs).toEqual([[{ runId: next.runId, reason: "helper" }, fileEvent]]);
  });

  it("offers no file when the sandbox temporary directory is inside the workspace", async () => {
    const next = await fresh(await answered(), { tmpInWorkspace: true });
    expect(next.prompt).not.toContain(notice);
    expect(next.logs).toEqual([[{ runId: next.runId, reason: "ineligible" }, fileEvent]]);
    await expect(readFile(next.file)).rejects.toMatchObject({ code: "ENOENT" });
  });

  it("empties the sandbox temporary folder before preparing even a turn without a handoff", async () => {
    const f = await answered(), first = await fresh(f), dir = dirname(first.file);
    // No dispatch cleanup. Also leave a partial write and a link, not just a known run name.
    await mkdir(dir, { recursive: true, mode: 0o700 });
    await writeFile(join(dir, "unfinished"), "private");
    await writeFile(join(dirname(dir), "draft"), "keep");
    await symlink(f.host, join(dir, "link"));
    const environment = await environmentService(db).getById(f.lease.environmentId!);
    let atPreparation: string[] | undefined;
    const environmentRuntime = environmentRuntimeService(db, { drivers: [{ driver: "sandbox", ...f.runtime,
      acquireRunLease: vi.fn(), releaseRunLease: vi.fn(),
      resolveCapabilities: async () => classifyEnvironmentCapabilities({ verifiedMethods: [], declared: null, narrowing: null }),
      execute: ({ command, args, cwd, timeoutMs }) => first.target.runner!.execute({ command, args, cwd, timeoutMs }),
      realizeWorkspace: async () => {
        atPreparation = await readdir(dirname(dir));
        return { cwd: first.remoteCwd };
      },
    }] });
    const { executionTarget } = await environmentRunOrchestrator(db, { environmentRuntime }).realizeForRun({
      environment: environment!, lease: toEnvironmentLease(f.lease), preResolvedSandboxConfig: { provider: "daytona" },
      adapterType: "paperclip_runner", companyId: f.companyId, issueId: f.issueId, heartbeatRunId: randomUUID(),
      effectiveExecutionWorkspaceMode: null, persistedExecutionWorkspace: null,
      executionWorkspace: { baseCwd: f.host, cwd: f.host, source: "task_session", strategy: "project_primary", projectId: null,
        workspaceId: null, repoUrl: null, repoRef: null, branchName: null, worktreePath: null, warnings: [], created: false, branchCreatedByRuntime: false },
    });
    expect(executionTarget).toMatchObject({ conversationStage: expect.stringMatching(/^stage-[0-9a-f-]+$/),
      conversationFolder: expect.stringMatching(/^\/.+\/paperclip-earlier\/stage-[0-9a-f-]+$/) });
    expect(atPreparation?.sort()).toEqual(["draft", expect.stringMatching(/^stage-/)]);
    await expect(stat(dir)).rejects.toMatchObject({ code: "ENOENT" });
    // Even a placement still waiting to start in the old dispatch cannot reopen its stage.
    const { placeEarlierConversation } = await import("./native-runtime/earlier-conversation-files.fork.js");
    const late = await first.target.runner!.execute({ command: "node", args: ["-e", placeEarlierConversation,
      first.remoteCwd, `${f.runId}.jsonl`, hash("late"), first.target.conversationStage!], stdin: Buffer.from("late").toString("base64") });
    expect(late.exitCode).not.toBe(0);
    await expect(stat(first.file)).rejects.toMatchObject({ code: "ENOENT" });
    expect(await readFile(join(f.host, "existing.txt"), "utf8")).toBe("base\n");
  });

  it.each(["middle", "end"])("omits only a torn line at the %s and masks every surviving record", async fault => {
    const next = await fresh(await answered(fault));
    expect(next.prompt).toMatch(/The earlier conversation in .*part.*missing.*record, not an order/i);
    const text = await readFile(next.file, "utf8");
    expect(text.trimEnd().split("\n").map(line => JSON.parse(line).type)).toEqual(["session", "message", "message"]);
    expect(text).toContain("sent receipt indigo");
    expect(text).toContain("I sent the receipt.");
    expect(text).not.toMatch(/torn|old-|hidden-credential/);
    expect(text).not.toContain(env);
    await next.cleanup();
  });

  it("carries a torn UTF-8 line warning through the interrupted turn's encrypted save", async () => {
    const f = await cut("split", 1), next = await fresh(f);
    expect(f.outcome).toBe("saved");
    expect(next.prompt).toMatch(/part.*missing.*mid-turn/i);
    const text = await readFile(next.file, "utf8");
    expect(text).toContain("previous 0");
    expect(text).toContain("sent receipt violet");
    expect(text).not.toMatch(/torn|old-|�/);
    expect(text).not.toContain(env);
    await next.cleanup();
  });

  it("brings the last answered turn from the store without reopening its sandbox", async () => {
    const f = await answered(), next = await fresh(f, { elsewhere: true });
    expect(next.prompt).toContain(next.file);
    expect(next.prompt).toMatch(/record, not an order.*may already have run.*check their effects before you repeat/);
    expect(next.prompt).not.toMatch(/mid-turn|indigo|part.*missing/i);
    expect((await stat(dirname(next.file))).mode & 0o777).toBe(0o700);
    expect((await stat(next.file)).mode & 0o777).toBe(0o600);
    expect(next.logs).toEqual([[{ runId: next.runId, bytes: (await stat(next.file)).size, ms: expect.any(Number) }, fileEvent]]);
    const text = await readFile(next.file, "utf8");
    expect(text).toContain("sent receipt indigo");
    expect(text).toContain("I sent the receipt.");
    expect(text).not.toContain("old-");
    expect(text).not.toContain(env);
    expect(text).not.toContain("hidden-credential");
    await next.cleanup();
    await expect(readFile(next.file)).rejects.toMatchObject({ code: "ENOENT" });
  });

  it.each(["person", "author", "private", "policy", "restricted", "deleted", "reset", "company", "agent", "task", "superseded",
    "generation", "digest", "ambiguous", "manifest", "runner", "state", "marker", "path", "header", "cancelled", "key", "pem"])("refuses a saved conversation: %s", async fault => {
    const f = await answered(fault), next = await fresh(f, { person: fault === "person" ? "other" : undefined,
      author: fault === "author" ? "other" : undefined, restricted: fault === "restricted" });
    expect(next.prompt).not.toContain(notice);
    const reasons: Record<string, string> = { person: "other_person", author: "other_person", reset: "reset", generation: "reset",
      superseded: "no_save", digest: "unreadable" };
    if (reasons[fault]) expect(next.logs).toEqual([[{ runId: next.runId, reason: reasons[fault] }, fileEvent]]);
    await expect(readFile(next.file)).rejects.toMatchObject({ code: "ENOENT" });
  });

  it("continues without a file when the optional read runs out of time", async () => {
    const f = await answered(), clock = AbortSignal.timeout.bind(AbortSignal);
    const timer = vi.spyOn(AbortSignal, "timeout").mockImplementation(ms => {
      if (ms !== 4_000) return clock(ms);
      const deadline = new AbortController();
      queueMicrotask(() => deadline.abort());
      return deadline.signal;
    });
    try {
      const next = await fresh(f);
      expect(next.prompt).not.toContain(notice);
      expect(next.logs).toEqual([[{ runId: next.runId, reason: "too_slow" }, fileEvent]]);
      await expect(readFile(next.file)).rejects.toMatchObject({ code: "ENOENT" });
    } finally { timer.mockRestore(); }
  });

  async function opening(f: Source, eventType = "native.process_start_requested", age = 1000) {
    const { companyId, issueId, agentId } = f, runId = randomUUID(), startedAt = new Date(Date.now() - age);
    await db.insert(heartbeatRuns).values({ id: runId, companyId, issueId, agentId, nativeIssueId: issueId, runtimeMode: "native",
      driverKind: "pi_rpc", nativeSessionId: randomUUID(), status: eventType === "turn.cancelled" ? "cancelled" : "failed",
      responsibleUserId: "board", createdAt: startedAt, startedAt, finishedAt: new Date() });
    await db.insert(heartbeatRunEvents).values({ companyId, agentId, runId, seq: 1, eventType });
    return runId;
  }

  it.each(["answered", "cut"])("passes two fallen starts after a %s turn, including the retry's named start", async kind => {
    const f = kind === "answered" ? await answered() : await cut();
    await opening(f, "native.process_start_requested", 2000);
    const previousRunId = await opening(f), next = await fresh(f, { previousRunId, elsewhere: true });
    expect(next.prompt).toContain(next.file);
    expect(await readFile(next.file, "utf8")).toContain(kind === "answered" ? "indigo" : "violet");
    await next.cleanup();
  });

  it.each(["answered", "cut"])("looks past submission alone for the %s file, not for a restart", async kind => {
    const f = kind === "answered" ? await answered() : await cut();
    const previousRunId = await opening(f, "turn.submitted");
    const [start] = await db.select({ fellBeforeTurn }).from(heartbeatRuns).where(eq(heartbeatRuns.id, previousRunId));
    expect(start?.fellBeforeTurn).toBe(false);
    const next = await fresh(f, { previousRunId });
    expect(next.prompt).toContain(next.file);
    expect(await readFile(next.file, "utf8")).toContain(kind === "answered" ? "indigo" : "violet");
    await next.cleanup();
  });

  it.each(["turn.accepted", "turn.started", "provider.event", "item.completed", "tool.execution.completed"])(
    "stops at a submission with evidence of work: %s", async eventType => {
      const f = await answered(), previousRunId = await opening(f, "turn.submitted");
      await db.insert(heartbeatRunEvents).values({ companyId: f.companyId, agentId: f.agentId, runId: previousRunId, seq: 2, eventType });
      const next = await fresh(f, { previousRunId });
      expect(next.prompt).not.toContain(notice);
      await expect(readFile(next.file)).rejects.toMatchObject({ code: "ENOENT" });
    });

  // Two people in one task keep the file, as they keep the conversation, unless a turn read something with the other one's access.
  it.each([[false, "answered"], [true, "answered"], [false, "cut"], [true, "cut"]] as const)(
    "asks what a resume asks when two people shared a turn (private read: %s, %s)", async (privately, kind) => {
    const f = kind === "answered" ? await answered() : await cut(), { companyId, runId } = f;
    const [, joined] = await db.insert(runIdentityContexts).values(["colleague", "board"].map((responsibleUserId, index) => ({ companyId, runId,
      revision: index + 1, responsibleUserId, cause: index ? "steering" : "assignment", status: "accepted", correlationId: randomUUID(), acceptedAt: new Date() })))
      .returning();
    await db.update(heartbeatRuns).set({ activeIdentityContextId: joined!.id }).where(eq(heartbeatRuns.id, runId));
    await stampReadTrackedRun(db, { companyId, runId });
    if (privately) await recordPersonScopedRead(db, { companyId, runId, source: "read_private_mail" });
    const next = await fresh(f, { elsewhere: true });
    if (privately) {
      expect(next.prompt).not.toContain(notice);
      expect(next.logs).toEqual([[{ runId: next.runId, reason: "other_person" }, fileEvent]]);
      await expect(readFile(next.file)).rejects.toMatchObject({ code: "ENOENT" });
    } else expect(next.prompt).toContain(next.file);
    await next.cleanup();
  });

  it("checks whom the real turn worked for, not just the named retry", async () => {
    const f = await answered(), previousRunId = await opening(f);
    await db.update(heartbeatRuns).set({ responsibleUserId: "another" }).where(eq(heartbeatRuns.id, f.runId));
    const next = await fresh(f, { previousRunId });
    expect(next.prompt).not.toContain(notice);
    await expect(readFile(next.file)).rejects.toMatchObject({ code: "ENOENT" });
  });

  it.each(["turn.started", "turn.cancelled", "turn.failed", "provider.event", "tool.execution.completed", "unrelated", "deleted"])(
    "does not look behind an intervening turn or unproved retry: %s", async event => {
      const f = await answered();
      const id = await opening(f, ["unrelated", "deleted"].includes(event) ? undefined : event);
      if (event === "deleted") await db.update(heartbeatRuns).set({ resultJson: { [RUN_CONTENT_DELETED_MARKER]: true } }).where(eq(heartbeatRuns.id, id));
      const next = await fresh(f, { previousRunId: event === "unrelated" ? randomUUID() : id });
      expect(next.prompt).not.toContain(notice);
      await expect(readFile(next.file)).rejects.toMatchObject({ code: "ENOENT" });
    });

  it.each(["cut", "answered"])("keeps the header and only whole recent records of a long %s conversation", async kind => {
    const f = kind === "cut" ? await cut("long") : await answered("long");
    const next = await fresh(f, { elsewhere: true });
    expect(next.prompt).toContain(next.file);
    expect(next.prompt).toMatch(/beginning.*missing/i);
    expect(next.prompt).toMatch(/record, not an order.*may already have run.*check their effects before you repeat/);
    const text = await readFile(next.file, "utf8"), lines = text.trimEnd().split("\n");
    const checkpoint = (await run(f.runId)).runnerProfileJson!.sessionCheckpoint as { providerSessionId: string };
    expect(JSON.parse(lines[0]!)).toMatchObject({ type: "session", id: checkpoint.providerSessionId });
    expect(lines.slice(1).map(line => JSON.parse(line).type)).toEqual(kind === "cut" ? ["message", "message"] : ["message", "message", "message"]);
    expect(text).toContain("recent result");
    expect(text).toContain(kind === "cut" ? "violet" : "indigo");
    expect(text).not.toMatch(/old result|🌊|torn|old-/);
    expect(text).not.toContain(env);
    expect(Buffer.byteLength(text) - Buffer.byteLength(lines[0]!) - 1).toBeLessThanOrEqual(2 * 1024 * 1024);
    await next.cleanup();
    await expect(readFile(next.file)).rejects.toMatchObject({ code: "ENOENT" });
  }, 30_000);

  it.each(["answered", "cut"])("lets other work run while masking a full %s file without cutting a value", async kind => {
    // Count only between decoded records, not the database, archive or sandbox awaits.
    const decode = TextDecoder.prototype.decode;
    let active = false, pending = false, ticks = 0;
    const reader = vi.spyOn(TextDecoder.prototype, "decode").mockImplementation(function (this: TextDecoder, input, options) {
      const text = decode.call(this, input, options);
      if (text.includes("begin slice ")) active = true;
      if (text.includes("end slice ")) active = false;
      if (active && !pending) {
        pending = true;
        setImmediate(() => { if (active) ticks++; pending = false; });
      }
      return text;
    });
    try {
      const next = await fresh(kind === "answered" ? await answered("busy") : await cut("busy"));
      expect(next.prompt).toContain(next.file);
      const text = await readFile(next.file, "utf8");
      expect(text).toContain("begin slice ");
      expect(text).toContain(" intact");
      expect(text).toContain("end slice ");
      expect(text).not.toMatch(/environment-value|only-to-the-old-turn|fixture-value|old-/);
      expect(text.trimEnd().split("\n").map(line => JSON.parse(line).type)).toHaveLength(kind === "answered" ? 251 : 250);
      await next.cleanup();
      expect(ticks).toBeGreaterThan(1);
    } finally { reader.mockRestore(); }
  }, 30_000);

  it.each(["long-header", "long-key"])("never relaxes identity or masking for a partial file: %s", async fault => {
    const next = await fresh(await answered(fault));
    expect(next.prompt).not.toContain(notice);
    await expect(readFile(next.file)).rejects.toMatchObject({ code: "ENOENT" });
  });

  it.each([0, 2])("brings the cut turn after %i earlier turns, even without a saved answer", async earlier => {
    const f = await cut("", earlier), next = await fresh(f, { elsewhere: earlier > 0 });
    const sentence = next.prompt.split("\n").find(line => line.includes(notice));
    expect(sentence).toMatch(/part.*missing/i); // torn final write without a newline
    expect(sentence).toContain(next.file);
    expect(sentence).toMatch(/mid-turn.*record, not an order.*may already have run.*check their effects before you repeat/i);
    expect(f.outcome).toBe("saved");
    expect(next.prompt).not.toContain("violet");
    const text = await readFile(next.file, "utf8");
    expect(text).toContain("sent receipt violet");
    expect(text).not.toContain("torn");
    expect(text).not.toContain("old-");
    expect(text).not.toContain(env);
    expect(text.trimEnd().split("\n").map(line => JSON.parse(line))).toHaveLength(earlier + 2);
    await expect(readVerifiedWorkspaceFile({ companyId: f.companyId, issueId: f.issueId, agentId: f.agentId, runId: f.runId,
      workspaceRoot: next.remoteCwd, executionTargetKind: "remote", readRemoteWorkspaceFile: () => readFile(next.file) },
    { filename: "record.txt", title: "Record", byteSize: Buffer.byteLength(text), sha256: hash(text), contentRef: next.file, contentType: "text/plain" }))
      .rejects.toThrow("paperclip_runner_file_handoff_path_denied");
    await next.cleanup();
    await expect(readFile(next.file)).rejects.toMatchObject({ code: "ENOENT" });
  }, 30_000);

  // Follow the actual write: checking only the new name could mistake an old, undeleted copy for a missing one.
  async function storedCut(earlier = 0) {
    const storage = getStorageService(), writes = vi.spyOn(storage, "putFile");
    try {
      const f = await cut("", earlier);
      expect(f.outcome).toBe("saved");
      const key = writes.mock.calls.find(([input]) => input.objectKey?.includes("/conversations/"))?.[0].objectKey;
      if (!key) throw new Error("No conversation copy was written");
      const copyIsThere = async () => (await storage.headObject(f.companyId, key)).exists;
      expect(await copyIsThere()).toBe(true);
      return { ...f, key, copyIsThere };
    } finally { writes.mockRestore(); }
  }

  async function deleteContentOf(companyId: string, runId: string) {
    const [application] = await db.insert(toolApplications).values({ companyId, name: `Docs ${randomUUID()}`, type: "mcp_http" }).returning();
    const [connection] = await db.insert(toolConnections).values({ companyId, applicationId: application!.id, name: "Docs", uid: randomUUID(), transport: "mcp_remote", status: "active" }).returning();
    await db.insert(toolInvocations).values({ companyId, connectionId: connection!.id, runId, toolName: "read_doc", status: "succeeded", createdAt: new Date(Date.now() - 1000) });
    await db.update(heartbeatRuns).set({ stdoutExcerpt: "what it read" }).where(eq(heartbeatRuns.id, runId));
    const deletion = createConnectionContentDeletion(db, { runLogStore: getRunLogStore }), signal = new AbortController().signal;
    await deletion.request(connection!, { actorType: "user", actorId: "board" });
    for (let n = 0; n < 40 && await deletion.nextDeadline() !== null; n++) await deletion.processPending(signal);
    expect(await deletion.nextDeadline(), "the deletion is over").toBeNull();
    expect((await run(runId)).resultJson?.[RUN_CONTENT_DELETED_MARKER]).toBeTruthy();
  }

  async function expectDeleted(f: Source) {
    const next = await fresh(f);
    expect(next.prompt).not.toContain(notice);
    expect(next.logs).toEqual([[{ runId: next.runId, reason: "deleted" }, fileEvent]]);
    await expect(readFile(next.file)).rejects.toMatchObject({ code: "ENOENT" });
  }

  it.each(["the interrupted turn", "an earlier turn of the conversation"])("deletes the copy with the content of %s", async whose => {
    const f = await storedCut(2), other = await storedCut();
    const [earlier] = await db.select({ id: heartbeatRuns.id }).from(heartbeatRuns).where(and(eq(heartbeatRuns.nativeIssueId, f.issueId),
      eq(heartbeatRuns.status, "succeeded"))).orderBy(heartbeatRuns.createdAt);
    await deleteContentOf(f.companyId, whose === "the interrupted turn" ? f.runId : earlier!.id);
    expect(await f.copyIsThere()).toBe(false);
    expect(await other.copyIsThere(), "another task's stays").toBe(true);
    const [saved] = await db.select().from(workspaceOperations).where(and(eq(workspaceOperations.heartbeatRunId, f.runId),
      eq(workspaceOperations.phase, "workspace_finalize")));
    expect(saved?.metadata?.earlierConversation).toBe("deleted");
    expect(saved?.metadata).not.toHaveProperty("conversationObject");
    await expectDeleted(f);
    const next = await fresh(other);
    expect(next.prompt).toContain(next.file);
    await next.cleanup();
  }, 60_000);

  it("deletes a copy that no receipt names, because the files were never saved", async () => {
    const f = await storedCut();
    await db.update(workspaceOperations).set({ metadata: {} }).where(eq(workspaceOperations.heartbeatRunId, f.runId));
    await deleteContentOf(f.companyId, f.runId);
    expect(await f.copyIsThere()).toBe(false);
    expect(f.key).toBe(`${f.companyId}/workspace-recovery/conversations/${f.runId}`);
  }, 60_000);

  it.each(["before", "while", "lost reply"])("keeps no copy across concurrent deletion: %s", async when => {
    const storage = getStorageService(), put = storage.putFile.bind(storage);
    const spy = vi.spyOn(storage, "putFile").mockImplementation(async input => {
      const stored = await put(input);
      if (when !== "before" && input.objectKey?.includes("/conversations/")) {
        await markEarlierTurns(input.companyId);
        if (when === "lost reply") throw new Error("PUT reply lost");
      }
      return stored;
    });
    try {
      const f = await cut(when === "before" ? "deleted" : "", 2);
      expect(f.outcome).toBe("deleted");
      const key = `${f.companyId}/workspace-recovery/conversations/${f.runId}`;
      expect(spy.mock.calls.some(([input]) => input.objectKey?.includes("/conversations/"))).toBe(when !== "before");
      expect((await storage.headObject(f.companyId, key)).exists).toBe(when !== "before");
      const deletion = createConnectionContentDeletion(db, { runLogStore: getRunLogStore });
      await deletion.processPending(new AbortController().signal);
      expect((await storage.headObject(f.companyId, key)).exists).toBe(false);
      await expectDeleted(f);
    } finally { spy.mockRestore(); }
  }, 60_000);

  it("leaves the copy where run logs stay, and lets it go with them", async () => {
    const f = await storedCut(), signal = new AbortController().signal;
    await db.transaction(tx => requestCompanyStoredObjectDeletion(tx as unknown as typeof db, f.companyId));
    const queue = (keepTraces: boolean) => createStoredObjectDeletion(db, { runLogStore: getRunLogStore, storage: getStorageService, keepTraces });
    await queue(true).drain(signal);
    expect(await f.copyIsThere(), "deletion is switched off").toBe(true);
    expect(await db.select().from(storedObjectDeletions).where(and(eq(storedObjectDeletions.companyId, f.companyId), eq(storedObjectDeletions.kind, "saved_response")))).toHaveLength(1);
    await queue(false).drain(signal);
    expect(await f.copyIsThere()).toBe(false);
  }, 60_000);

  it("withholds the current answered save when an earlier turn's content was deleted", async () => {
    const f = await answered(), source = await run(f.runId), earlier = randomUUID();
    const startedAt = new Date(+source.createdAt - 1000);
    await db.insert(heartbeatRuns).values({ id: earlier, companyId: f.companyId, agentId: f.agentId, issueId: f.issueId,
      nativeIssueId: f.issueId, nativeSessionId: source.nativeSessionId, runtimeMode: "native", driverKind: "pi_rpc",
      status: "succeeded", responsibleUserId: "board", createdAt: startedAt, startedAt, finishedAt: source.createdAt });
    await deleteContentOf(f.companyId, earlier);
    expect((await run(f.runId)).resultJson?.[RUN_CONTENT_DELETED_MARKER]).toBeUndefined();
    expect(await db.select({ status: nativeHarnessBackups.status }).from(nativeHarnessBackups)
      .where(eq(nativeHarnessBackups.runId, f.runId))).toEqual([{ status: "current" }]);
    await expectDeleted(f);
  }, 60_000);

  it("deletes by execution order, not queue order, and stops at a proved reset", async () => {
    const f = await storedCut(), { companyId, issueId, agentId } = f, source = await run(f.runId);
    const at = (offset: number) => new Date(+source.createdAt + offset);
    await db.update(heartbeatRuns).set({ createdAt: at(-1500), contextSnapshot: { issueId, conversationSessionGeneration: 1 } }).where(eq(heartbeatRuns.id, f.runId));
    const later = randomUUID();
    await db.insert(heartbeatRuns).values([
      { id: later, created: -2000, started: 1000, generation: 1 },
      { id: randomUUID(), created: -1500, started: -1000, generation: 1 },
      { id: randomUUID(), created: 2000, started: 2000, generation: 2 },
    ].map(({ id, created, started, generation }) => ({ companyId, agentId, issueId, id, nativeIssueId: issueId,
      nativeSessionId: generation === 1 ? source.nativeSessionId : randomUUID(), status: "failed", runtimeMode: "native", driverKind: "pi_rpc",
      createdAt: at(created), startedAt: at(started), finishedAt: at(started + 100), contextSnapshot: { issueId, conversationSessionGeneration: generation } })));
    const calls = vi.spyOn(getStorageService(), "deleteObject");
    try {
      await deleteContentOf(companyId, f.runId);
      expect(calls.mock.calls.map(([company, key, options]) => [company, key, options?.allVersions]).sort()).toEqual([
        [companyId, f.key, true], [companyId, conversationCopyKey({ companyId, id: later }), true],
      ].sort());
    } finally { calls.mockRestore(); }
  }, 60_000);

  it("commits a private run-bound time before placement, with no workspace work or run-page change", async () => {
    const f = await storedCut(), source = await run(f.runId), runner = f.target.runner!, execute = runner.execute.bind(runner);
    let beforeSend: unknown;
    const spy = vi.spyOn(runner, "execute").mockImplementation(async input => {
      if (input.stdin) {
        const [reader] = await db.select().from(heartbeatRuns).where(and(eq(heartbeatRuns.companyId, f.companyId), eq(heartbeatRuns.status, "running")));
        beforeSend = reader?.contextSnapshot?.paperclipConversationSource;
      }
      return execute(input);
    });
    const next = await fresh(f).finally(() => spy.mockRestore());
    expect(next.prompt).toContain(next.file);
    expect(await readFile(next.file, "utf8")).toContain("violet");
    await next.cleanup();
    expect(beforeSend).toEqual({ [next.runId]: expect.any(String) });
    expect(Date.parse((beforeSend as Record<string, string>)[next.runId]!)).toBe(+source.startedAt!);
    const { agentRoutes } = await import("../routes/agents.js");
    const app = express();
    app.use((req, _res, done) => { req.actor = { type: "board", source: "local_implicit", userId: "board", companyIds: [f.companyId] }; done(); });
    app.use("/api", agentRoutes(db));
    const path = `/api/heartbeat-runs/${next.runId}`;
    const context = { ...(await run(next.runId)).contextSnapshot };
    delete context.paperclipConversationSource;
    for (const status of ["running", "failed"]) {
      if (status === "failed") await db.update(heartbeatRuns).set({ status, finishedAt: new Date() }).where(eq(heartbeatRuns.id, next.runId));
      const response = await request(app).get(path).expect(200);
      expect(response.body.contextSnapshot).toEqual(context);
      expect(response.text).not.toContain("paperclipConversationSource");
      expect((await request(app).get(`${path}/workspace-operations`).expect(200)).body).toEqual([]);
    }
    expect(await db.select().from(workspaceOperations).where(eq(workspaceOperations.heartbeatRunId, next.runId))).toHaveLength(0);
    await expect(noteConversationSource(db, source, next.runId)).rejects.toThrow("conversation_source_not_recorded");
  }, 30_000);

  it("keeps the earliest bound across stale rewrites and a retry, never applying a copied note to another session", async () => {
    const f = await answered(), source = await run(f.runId), next = await fresh(f);
    await next.cleanup();
    const reader = await run(next.runId), context = { ...reader.contextSnapshot };
    const note = context.paperclipConversationSource;
    expect(note).toBeDefined();
    expect(freshSessionRetryContext(context)).not.toHaveProperty("paperclipConversationSource");
    const [copy] = await db.insert(heartbeatRuns).values({ companyId: f.companyId, agentId: f.agentId, nativeIssueId: f.issueId,
      nativeSessionId: randomUUID(), startedAt: new Date(+source.startedAt! + 2500), contextSnapshot: context }).returning();
    delete context.paperclipConversationSource;
    await Promise.all([
      db.update(heartbeatRuns).set({ contextSnapshot: runContextWithRedactionHistory({ ...context, otherWrite: true }) })
        .where(eq(heartbeatRuns.id, reader.id)),
      noteConversationSource(db, copy!, reader.id),
    ]);
    const retained = await run(reader.id);
    expect(retained.contextSnapshot).toMatchObject({ paperclipConversationSource: note, otherWrite: true });
    await db.update(heartbeatRuns).set({ resultJson: { contentDeletedAt: new Date(+source.startedAt! + 1000).toISOString() } })
      .where(eq(heartbeatRuns.id, source.id));
    expect(await conversationHoldsDeletedContent(db, retained)).toBe(true);
    expect(await conversationHoldsDeletedContent(db, copy!)).toBe(false);
  });

  it("remembers the source when deletion was dated before a fresh reader but committed after it", async () => {
    const f = await storedCut();
    const next = await db.transaction(async tx => {
      await tx.update(heartbeatRuns).set({ resultJson: { contentDeletedAt: new Date(Date.now() - 1000).toISOString() } })
        .where(eq(heartbeatRuns.id, f.runId));
      return fresh(f); // separate connection: cannot see the uncommitted marker
    });
    expect(await readFile(next.file, "utf8")).toContain("violet");
    await next.cleanup();
    // A later full context write from the older preparation must not lose the source.
    await db.update(heartbeatRuns).set({ contextSnapshot: runContextWithRedactionHistory({ issueId: f.issueId }),
      status: "succeeded", finishedAt: new Date() }).where(eq(heartbeatRuns.id, next.runId));
    expect(await conversationHoldsDeletedContent(db, await run(next.runId))).toBe(true);
  });

  it.each(["cut", "answered"])("revokes an in-flight placement after a deletion (%s)", async kind => {
    const f = kind === "cut" ? await storedCut(1) : await answered();
    const runner = f.target.runner!, execute = runner.execute.bind(runner);
    const spy = vi.spyOn(runner, "execute").mockImplementation(async input => {
      if (input.stdin) await markEarlierTurns(f.companyId);
      return execute(input);
    });
    try { await expectDeleted(f); } finally { spy.mockRestore(); }
  });

  it("refuses a receipt replaced during the cut read", async () => {
    const f = await storedCut(), store = getStorageService(), get = store.getObject.bind(store);
    const spy = vi.spyOn(store, "getObject").mockImplementation(async (...args) => {
      const response = await get(...args);
      if (args[1] === f.key) await db.update(workspaceOperations).set({ metadata: {} }).where(eq(workspaceOperations.heartbeatRunId, f.runId));
      return response;
    });
    try {
      const next = await fresh(f);
      expect(next.prompt).not.toContain(notice);
      await expect(readFile(next.file)).rejects.toMatchObject({ code: "ENOENT" });
    } finally { spy.mockRestore(); }
  });

  it("checks for deletion again after fetching a cut copy", async () => {
    const f = await storedCut(1), store = getStorageService(), get = store.getObject.bind(store);
    const spy = vi.spyOn(store, "getObject").mockImplementation(async (...args) => {
      const response = await get(...args);
      if (args[1] === f.key) await markEarlierTurns(f.companyId);
      return response;
    });
    try { await expectDeleted(f); } finally { spy.mockRestore(); }
  });

  it("refuses a cut copy whose receipt names another scope", async () => {
    const f = await storedCut();
    await db.update(workspaceOperations).set({ metadata: sql`jsonb_set(${workspaceOperations.metadata}, '{conversationObject,scope}', to_jsonb(${hash("another scope")}::text))` })
      .where(eq(workspaceOperations.heartbeatRunId, f.runId));
    const next = await fresh(f);
    expect(next.prompt).not.toContain(notice);
    expect(next.logs).toEqual([[{ runId: next.runId, reason: "unreadable" }, fileEvent]]);
    await expect(readFile(next.file)).rejects.toMatchObject({ code: "ENOENT" });
  });

  it.each([{ person: "other" }, { author: "other" }])("does not deliver for a different person or wake author: %j", async options => {
    const f = await cut();
    expect(f.outcome).toBe("saved");
    const next = await fresh(f, options);
    expect(next.prompt).not.toContain(notice);
    await expect(readFile(next.file)).rejects.toMatchObject({ code: "ENOENT" });
  });

  it.each([["live", "unproven"], ["foreign", "mismatch"], ["session", "mismatch"], ["missing", "missing"],
    ["large", "large"], ["link", "unreadable"], ["registry", "unreadable"]])(
    "still saves the work but offers no conversation: %s", async (fault, outcome) => {
      const f = await cut(fault);
      expect(f.outcome).toBe(outcome);
      const next = await fresh(f);
      expect(next.prompt).not.toContain(notice);
      const reason = outcome === "large" ? "too_big" : outcome === "missing" ? "no_save" : "unreadable";
      expect(next.logs).toEqual([[{ runId: next.runId, reason }, fileEvent]]);
      await expect(readFile(next.file)).rejects.toMatchObject({ code: "ENOENT" });
    });

  // A Stop that the computer didn't survive, one that the agent still ended in order, and one whose conversation lies in the store.
  it.each(["its computer was stopped", "the turn still ended", "it was saved"])("brings the turn that a person stopped: %s", async how => {
    const f = how === "it was saved" ? await answered("stopped") : await cut(how === "the turn still ended" ? "stopped in order" : "stopped", 1);
    if ("outcome" in f) expect(f.outcome).toBe("saved");
    const next = await fresh(f, { elsewhere: true });
    expect(next.prompt).toContain(next.file);
    expect(next.prompt).toMatch(/ends mid-turn.*record, not an order.*may already have run/);
    expect(next.prompt).not.toMatch(noCopy);
    const text = await readFile(next.file, "utf8");
    expect(text).toContain(how === "it was saved" ? "sent receipt indigo" : "sent receipt violet");
    expect(text).not.toMatch(/old-|hidden-credential/);
    expect(text).not.toContain(env);
    await next.cleanup();
  }, 30_000);

  it("looks past a start that a person stopped before the agent heard anything", async () => {
    const f = await answered(), { companyId, issueId, agentId } = f, startedAt = new Date(Date.now() - 1000);
    await db.insert(heartbeatRuns).values({ companyId, issueId, agentId, nativeIssueId: issueId, runtimeMode: "native", driverKind: "pi_rpc",
      nativeSessionId: randomUUID(), status: "cancelled", responsibleUserId: "board", createdAt: startedAt, startedAt, finishedAt: new Date() });
    const next = await fresh(f);
    expect(next.prompt).toContain(next.file);
    await next.cleanup();
  });

  it.each(["reset", "deleted"])("keeps quiet about a stopped turn after it was put aside: %s", async why => {
    const f = await cut("stopped", 1);
    if (why === "deleted") await deleteContentOf(f.companyId, f.runId);
    else {
      const [boundary] = await db.insert(issueComments).values({ companyId: f.companyId, issueId: f.issueId, authorType: "user", authorUserId: "board", body: "/new" }).returning();
      await db.update(issues).set({ conversationBoundaryCommentId: boundary!.id }).where(eq(issues.id, f.issueId));
    }
    const next = await fresh(f);
    expect(next.logs).toEqual([[{ runId: next.runId, reason: why }, fileEvent]]);
    expect(next.prompt).not.toMatch(/earlier conversation/i);
    await expect(readFile(next.file)).rejects.toMatchObject({ code: "ENOENT" });
  }, 60_000);

  it.each([["superseded", "no_save", "no save of its last turn was found"], ["digest", "unreadable", "its save could not be read"]])(
    "says why there is no file, and whom to ask: %s", async (fault, reason, words) => {
      const next = await fresh(await answered(fault));
      expect(next.logs).toEqual([[{ runId: next.runId, reason }, fileEvent]]);
      expect(noCopy.exec(next.prompt)?.[1]).toBe(words);
    });

  it.each([["missing", "no save of its last turn was found"], ["large", "it is too large"]])("says the same of a turn that was cut off: %s", async (fault, words) => {
    const next = await fresh(await cut(fault));
    expect(noCopy.exec(next.prompt)?.[1]).toBe(words);
  });

  it("says nothing of an earlier conversation to an agent that had none", async () => {
    const f = await answered();
    await db.delete(heartbeatRunEvents).where(eq(heartbeatRunEvents.runId, f.runId));
    await db.update(heartbeatRuns).set({ status: "failed" }).where(eq(heartbeatRuns.id, f.runId)); // a start that fell before its turn
    await db.insert(issueComments).values({ companyId: f.companyId, issueId: f.issueId, authorType: "user", authorUserId: "board", body: "Please check March.", createdAt: new Date(Date.now() - 1000) });
    const next = await fresh(f);
    expect(next.prompt).toContain("Please check March.");
    expect(next.prompt).not.toMatch(/earlier conversation/i);
    expect(next.logs).toEqual([[{ runId: next.runId, reason: "first" }, fileEvent]]);
  });

  it.each(["answered", "cut", "stopped"])("tells another person's turn only that there is no copy for it: %s", async kind => {
    const f = kind === "answered" ? await answered() : await cut(kind === "stopped" ? "stopped" : "", 1);
    await db.update(heartbeatRuns).set({ responsibleUserId: "ben-the-other" }).where(eq(heartbeatRuns.issueId, f.issueId));
    const commands = vi.spyOn(f.target.runner!, "execute"), reads = vi.spyOn(getStorageService(), "getObject");
    try {
      const next = await fresh(f);
      const sentence = next.prompt.split("\n").find(line => noCopy.test(line))!;
      // Fixed words: the same whoever it was, whenever, and whatever was said.
      expect(sentence).toBe("There is no copy for you of the earlier conversation on this task: it can hold what only another person may see. "
        + "The task's comments and documents are all there: read them before you go on. If something is still missing, ask whoever gave you the task.");
      expect(next.prompt).not.toMatch(/violet|indigo|previous 0|ben-the-other|paperclip-earlier/);
      expect(next.prompt).not.toContain(f.runId);
      // Nothing of it was even fetched, or sent to the computer.
      expect(commands).not.toHaveBeenCalled();
      expect(reads).not.toHaveBeenCalled();
      await expect(readFile(next.file)).rejects.toMatchObject({ code: "ENOENT" });
      expect(next.logs).toEqual([[{ runId: next.runId, reason: "other_person" }, fileEvent]]);
    } finally { commands.mockRestore(); reads.mockRestore(); }
  }, 30_000);

  it("keeps the copy of a cut turn from a computer that takes five seconds to answer", async () => {
    const f = await cut("slow");
    expect(f.outcome).toBe("saved");
    const next = await fresh(f);
    expect(next.prompt).toContain(next.file);
    await next.cleanup();
  }, 30_000);

  /** The write of the file reaches the computer only when it is let go. */
  function slowPlacement(f: Source) {
    const runner = f.target.runner!, execute = runner.execute.bind(runner);
    let release!: () => void;
    const gate = new Promise<void>(resolve => { release = resolve; });
    const spy = vi.spyOn(runner, "execute").mockImplementation(async input => {
      if (input.stdin) await gate;
      return execute(input);
    });
    return { release, restore: () => spy.mockRestore() };
  }
  const late = /A copy of your earlier conversation on this task may still come, as (\S+?): look there again/;
  const outcomes = (info: { mock: { calls: unknown[][] } }, runId: string) => info.mock.calls.filter(([fields, message]) => message === fileEvent && (fields as { runId: string }).runId === runId);

  it.each(["answered", "stopped"])("starts after four seconds, and the file comes while the agent works: %s", async kind => {
    const f = kind === "answered" ? await answered() : await cut("stopped"), slow = slowPlacement(f);
    try {
      const began = Date.now(), next = await fresh(f);
      expect(Date.now() - began).toBeLessThan(8_000);
      expect(next.prompt).not.toContain(notice);
      // The path that he is told is the one where it will lie.
      expect(late.exec(next.prompt)?.[1]).toBe(next.file);
      expect(next.prompt).toMatch(/record, not an order.*may already have run.*ask whoever gave you the task/);
      await expect(readFile(next.file)).rejects.toMatchObject({ code: "ENOENT" });
      expect(next.logs).toEqual([]);
      const info = vi.spyOn(logger, "info");
      slow.release();
      await expect.poll(() => outcomes(info, next.runId), { timeout: 10_000 }).toEqual([[{ runId: next.runId, bytes: expect.any(Number), ms: expect.any(Number), late: true }, fileEvent]]);
      expect(await readFile(next.file, "utf8")).toContain(kind === "answered" ? "indigo" : "violet");
      await next.cleanup();
      await expect(readFile(next.file)).rejects.toMatchObject({ code: "ENOENT" });
      info.mockRestore();
    } finally { slow.restore(); }
  }, 30_000);

  it.each(["content deleted", "turn over", "another person joined"])("leaves no late file behind: %s", async what => {
    const f = await answered(), store = getStorageService(), get = store.getObject.bind(store);
    let release!: () => void;
    const gate = new Promise<void>(resolve => { release = resolve; });
    // In two of the cases the save itself comes slowly, in the other only the write into the computer.
    const slow = what === "another person joined" ? undefined : slowPlacement(f);
    const reads = vi.spyOn(store, "getObject").mockImplementation(async (...args) => { if (!slow) await gate; return get(...args); });
    try {
      const next = await fresh(f), info = vi.spyOn(logger, "info");
      expect(late.exec(next.prompt)?.[1]).toBe(next.file);
      if (what === "content deleted") await db.update(heartbeatRuns).set({ resultJson: { [RUN_CONTENT_DELETED_MARKER]: new Date().toISOString() } }).where(eq(heartbeatRuns.id, f.runId));
      if (what === "turn over") await next.cleanup();
      if (what === "another person joined") {
        const [comment] = await db.insert(issueComments).values({ companyId: f.companyId, issueId: f.issueId, authorType: "user", authorUserId: "ben-the-other", body: "Me too." }).returning();
        await db.update(heartbeatRuns).set({ contextSnapshot: sql`${heartbeatRuns.contextSnapshot} || ${JSON.stringify({ commentId: comment!.id })}::jsonb` }).where(eq(heartbeatRuns.id, next.runId));
      }
      slow?.release(); release();
      const reason = { "content deleted": "deleted", "turn over": "too_slow", "another person joined": "other_person" }[what];
      await expect.poll(() => outcomes(info, next.runId), { timeout: 10_000 }).toEqual([[{ runId: next.runId, reason, late: true }, fileEvent]]);
      await expect.poll(() => readFile(next.file).then(() => "there", () => "gone"), { timeout: 5_000 }).toBe("gone");
      info.mockRestore();
    } finally { slow?.restore(); reads.mockRestore(); }
  }, 30_000);
});
