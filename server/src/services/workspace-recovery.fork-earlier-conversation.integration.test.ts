import { execFileSync } from "node:child_process";
import { createHash, randomUUID } from "node:crypto";
import { mkdir, readFile, symlink, truncate, writeFile } from "node:fs/promises";
import { join } from "node:path";
import { and, eq, sql } from "drizzle-orm";
import { describe, expect, it, vi } from "vitest";
import { heartbeatRunEvents, heartbeatRuns, issueComments, workspaceOperations } from "@paperclipai/db";
import type { AdapterSandboxExecutionTarget } from "@paperclipai/adapter-utils/execution-target";
import { db, run, seed, useWorkspaceRecoveryFixture } from "./__tests__/workspace-recovery-fixture.js";
import { instructionGitExcludeProgram } from "./agent-instruction-files.js";
import { classifyEnvironmentCapabilities, environmentRuntimeService } from "./environment-runtime.js";
import { createNativeSessionHandoffLoader } from "./native-runtime/native-session-handoff.js";
import { readVerifiedWorkspaceFile } from "./native-runtime/native-runner-file-handoff.js";
import { readWorkspaceInventory } from "./remote-workspace-readonly-inventory.js";
import { createRunOutputSecretStore, createRunSecretRedactionRegistry } from "./run-secret-redaction.js";
import { recoverRetainedWorkspace } from "./workspace-recovery.js";

const targets = new Map<string, AdapterSandboxExecutionTarget>();
const token = 'old-"quoted"-secret', env = "environment-value-known-only-to-the-old-turn";
const hash = (id: string) => createHash("sha256").update(id).digest("hex");

describe("a fresh conversation after retained workspace recovery", () => {
  useWorkspaceRecoveryFixture(targets);

  async function cut(fault = "", earlier = 0) {
    const f = await seed(), { runId, companyId, issueId } = f;
    const { agentId } = await run(runId), runnerInstanceId = randomUUID(), nativeSessionId = randomUUID(), thread = randomUUID();
    const scope = { companyId, issueId, agentId }, before = new Date(Date.now() - 5000);
    await db.update(heartbeatRuns).set({ runnerInstanceId, nativeSessionId, driverKind: "pi_rpc", responsibleUserId: "board",
      createdAt: before, startedAt: before, runnerProfileJson: sql`${heartbeatRuns.runnerProfileJson} || ${JSON.stringify({
        sessionCheckpoint: { providerSessionId: thread, identity: { ...scope, runId, sessionId: nativeSessionId } },
      })}::jsonb` }).where(eq(heartbeatRuns.id, runId));
    await db.insert(heartbeatRunEvents).values([
      { companyId, agentId, runId, seq: 1, eventType: "turn.started" },
      { companyId, agentId, runId, seq: 2, eventType: "turn.failed", payload: { error: { code: "notification_transport_failed" } } },
    ]);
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
    await recoverRetainedWorkspace({ ...f.input, environmentRuntime });
    // Restore the registry before the normal fresh handoff, which itself refuses unreadable masks.
    if (fault === "registry") await db.update(heartbeatRuns).set({ contextSnapshot: original }).where(eq(heartbeatRuns.id, runId));
    expect(await readFile(join(f.host, "saved.txt"), "utf8")).toBe("finished work\n");
    const [saved] = await db.select().from(workspaceOperations).where(and(eq(workspaceOperations.companyId, companyId),
      eq(workspaceOperations.heartbeatRunId, runId), eq(workspaceOperations.phase, "workspace_finalize")));
    const relative = `.paperclip/earlier-conversations/${runId}.jsonl`;
    await expect(readFile(join(f.host, relative))).rejects.toMatchObject({ code: "ENOENT" });
    await expect(readFile(join(f.remote, relative))).rejects.toMatchObject({ code: "ENOENT" });
    expect(JSON.stringify(saved?.metadata)).not.toContain("violet");
    return { ...f, ...scope, relative, target, outcome: saved?.metadata?.earlierConversation };
  }

  async function fresh(f: Awaited<ReturnType<typeof cut>>, options: { elsewhere?: boolean; person?: string; author?: string } = {}) {
    const { companyId, agentId, issueId } = f, runId = randomUUID(), responsibleUserId = options.person ?? "board";
    const remoteCwd = options.elsewhere ? `${f.remote}-new` : f.remote;
    await mkdir(remoteCwd, { recursive: true });
    execFileSync("git", ["init", "-q", remoteCwd]);
    execFileSync(process.execPath, ["-e", instructionGitExcludeProgram, remoteCwd]);
    const [comment] = await db.insert(issueComments).values({ companyId, issueId, authorType: "user", authorUserId: options.author ?? responsibleUserId,
      body: "What was the receipt?" }).returning();
    const context = { issueId, wakeCommentId: comment!.id };
    const [next] = await db.insert(heartbeatRuns).values({ companyId, issueId, nativeIssueId: issueId, agentId, id: runId, responsibleUserId,
      status: "running", runtimeMode: "native", driverKind: "pi_rpc", nativeSessionId: randomUUID(), startedAt: new Date(), contextSnapshot: context }).returning();
    const load = createNativeSessionHandoffLoader({ db, companyId, agentId, issueId, responsibleUserId, before: next!.createdAt, excludeCommentIds: [comment!.id] });
    let cleanup = async () => {};
    const prompt = await load({ runId, context, target: { ...f.target, remoteCwd }, onCleanup: (remove: () => Promise<void>) => { cleanup = remove; } });
    return { prompt: prompt ?? "", file: join(remoteCwd, f.relative), remoteCwd, cleanup };
  }

  it.each([0, 2])("brings the cut turn after %i earlier turns, even without a saved answer", async earlier => {
    const f = await cut("", earlier), next = await fresh(f, { elsewhere: earlier > 0 });
    const sentence = next.prompt.split("\n").find(line => line.includes(f.relative));
    expect(sentence).toMatch(/mid-turn.*record, not an order.*already ran.*do not repeat/i);
    expect(f.outcome).toBe("saved");
    expect(next.prompt).not.toContain("violet");
    const text = await readFile(next.file, "utf8");
    expect(text).toContain("sent receipt violet");
    expect(text).not.toContain("torn");
    expect(text).not.toContain("old-");
    expect(text).not.toContain(env);
    expect(text.trimEnd().split("\n").map(line => JSON.parse(line))).toHaveLength(earlier + 2);
    expect((await readWorkspaceInventory(next.remoteCwd)).exclude).toContain(".paperclip/earlier-conversations");
    execFileSync("git", ["add", "-A"], { cwd: next.remoteCwd });
    expect(execFileSync("git", ["ls-files", ".paperclip"], { cwd: next.remoteCwd, encoding: "utf8" })).toBe("");
    await expect(readVerifiedWorkspaceFile({ companyId: f.companyId, issueId: f.issueId, agentId: f.agentId, runId: f.runId,
      workspaceRoot: next.remoteCwd, executionTargetKind: "remote", readRemoteTaskFile: () => readFile(next.file) },
    { filename: "record.txt", title: "Record", byteSize: Buffer.byteLength(text), sha256: hash(text), contentRef: f.relative, contentType: "text/plain" }))
      .rejects.toThrow("paperclip_runner_file_handoff_path_denied");
    if (earlier === 0) await next.cleanup();
    else execFileSync(process.execPath, ["-e", instructionGitExcludeProgram, next.remoteCwd]); // lost the line again
    await expect(readFile(next.file)).rejects.toMatchObject({ code: "ENOENT" });
  }, 30_000);

  it.each([{ person: "other" }, { author: "other" }])("does not deliver for a different person or wake author: %j", async options => {
    const f = await cut();
    expect(f.outcome).toBe("saved");
    const next = await fresh(f, options);
    expect(next.prompt).not.toContain("earlier-conversations");
    await expect(readFile(next.file)).rejects.toMatchObject({ code: "ENOENT" });
  });

  it.each([["live", "unproven"], ["foreign", "mismatch"], ["session", "mismatch"], ["missing", "missing"],
    ["large", "large"], ["link", "unreadable"], ["registry", "unreadable"]])(
    "still saves the work but offers no conversation: %s", async (fault, outcome) => {
      const f = await cut(fault);
      expect(f.outcome).toBe(outcome);
      const next = await fresh(f);
      expect(next.prompt).not.toContain("earlier-conversations");
      await expect(readFile(next.file)).rejects.toMatchObject({ code: "ENOENT" });
    });
});
