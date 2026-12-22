import { createHash, randomUUID } from "node:crypto";
import { mkdir, writeFile } from "node:fs/promises";
import { join } from "node:path";
import { eq, sql } from "drizzle-orm";
import { expect, it } from "vitest";
import { activityLog, agents, heartbeatRunEvents, heartbeatRuns, issueComments, issues, nativeHarnessBackups, nativeRunFinalizations } from "@paperclipai/db";
import { describeEmbeddedPostgres, nativeRestartFixture } from "../../__tests__/helpers/native-restart.js";
import { createLocalDiskStorageProvider } from "../../storage/local-disk-provider.js";
import { createStorageService } from "../../storage/service.js";
import { createHeartbeatRunState, getAdapterSessionCodec } from "../heartbeat/run-state.js";
import { prepareHeartbeatSession } from "../heartbeat/session-preparation.js";
import { createRunSecretRedactionRegistry } from "../run-secret-redaction.js";
import { nativeHarnessBackupOwner, persistNativeHarnessBackup } from "./native-harness-backup-storage.js";
import { buildNativeHarnessBackupManifest } from "./native-session-executor.js";
import { PaperclipRunnerToolAuthority } from "./paperclip-runner-tool-authority.js";

const tool = "read_previous_session";
const notOffered = { outcome: "failed", code: "reader_not_offered",
  message: "The previous-session reader is not available to this run. Continue from the task's current state." };
const sha = (text: string) => createHash("sha256").update(text).digest("hex");

describeEmbeddedPostgres("fresh native conversation: previous session", () => {
  const environment = nativeRestartFixture();

  async function task(options: { backup?: boolean; codex?: boolean; unavailable?: boolean; malformed?: boolean; other?: "task" | "agent" | "generation" | "person" } = {}) {
    const { companyId, agentId, runtimeRoot, successor } = environment.current;
    const { db, issueId, runId, native } = await environment.seedRun(randomUUID());
    const storage = createStorageService(createLocalDiskStorageProvider(join(runtimeRoot, "objects")));
    const providerSessionId = randomUUID();
    const normalizedSessionId = native.normalizedSessionId;
    const earlier = new Date(Date.now() - 60_000);
    await db.update(heartbeatRuns).set({ scopeKind: "issue", issueId, nativeSessionId: normalizedSessionId,
      runnerInstanceId: native.runnerInstanceId, createdAt: earlier, startedAt: earlier,
      contextSnapshot: { issueId, conversationSessionGeneration: 0 },
      // Runtime selection records the driver that ran the turn on the run row.
      driverKind: options.codex ? "codex_app_server" : "pi_rpc",
      runnerProfileJson: { sessionCheckpoint: { providerSessionId } },
      responsibleUserId: options.other === "person" ? randomUUID() : null }).where(eq(heartbeatRuns.id, runId));
    if (options.codex) {
      // A valid Codex conversation, sealed by the same manifest builder and writer as a production turn.
      await db.update(nativeRunFinalizations).set({ controllerBootId: successor.bootId, controllerGeneration: 1,
        leaseOwner: "writer", leaseExpiresAt: new Date(Date.now() + 120_000) }).where(eq(nativeRunFinalizations.runId, runId));
      const owner = await nativeHarnessBackupOwner(db, { companyId, issueId, runId, bootId: successor.bootId });
      const root = join(runtimeRoot, randomUUID());
      await mkdir(join(root, "codex-home", "sessions"), { recursive: true });
      await mkdir(join(root, "runner"));
      await writeFile(join(root, "codex-home", "sessions", "rollout.jsonl"), `${JSON.stringify({ type: "session_meta", payload: { id: providerSessionId } })}\n`);
      await writeFile(join(root, "runner", "runner-state.json"), JSON.stringify({ runId, lifecycle: "suspended" }));
      const execution = { provider: { kind: "codex" }, binding: { companyId, issueId, runId, agentId, executionWorkspaceId: randomUUID() },
        workspace: { cwd: "/workspace", repoUrl: null, repoRef: null, branchName: null },
        session: { normalizedSessionId, driverKind: "codex_app_server", protocolVersion: 1,
          lifecyclePolicy: { mode: "per_turn", idleTimeoutMs: null } } } as never;
      await writeFile(join(root, "manifest.json"), JSON.stringify(buildNativeHarnessBackupManifest({ backupRoot: root, execution,
        runnerInstanceId: native.runnerInstanceId, providerSessionIdentity: { providerSessionId }, sourceProviderLeaseId: randomUUID() })));
      await persistNativeHarnessBackup({ db, storage, root, owner, scopeDigest: sha(randomUUID()) });
    }
    if (options.backup) {
      await db.update(nativeRunFinalizations).set({ controllerBootId: successor.bootId, controllerGeneration: 1,
        leaseOwner: "writer", leaseExpiresAt: new Date(Date.now() + 120_000) }).where(eq(nativeRunFinalizations.runId, runId));
      const owner = await nativeHarnessBackupOwner(db, { companyId, issueId, runId, bootId: successor.bootId });
      const root = join(runtimeRoot, randomUUID());
      const dir = join(root, "runner", "pi-sessions", sha(normalizedSessionId));
      await mkdir(dir, { recursive: true });
      // Force more than one storage block. Unrelated members must not be projected.
      await writeFile(join(root, "runner", "runner-state.json"), JSON.stringify({ state: "private".repeat(40_000) }));
      await writeFile(join(root, "manifest.json"), JSON.stringify({ schema: "paperclip.native-harness-backup.v1",
        normalizedSessionId, runnerInstanceId: native.runnerInstanceId, providerKind: "pi_rpc", driverKind: "pi_rpc",
        providerSessionIdentity: { providerSessionId } }));
      const message = (role: string, text: string) => ({ type: "message", message: { role, content: [{ type: "text", text }] } });
      await writeFile(join(dir, "session.jsonl"), [
        { type: "session", id: providerSessionId }, message("user", "Check the bridge."),
        message("assistant", "Do not repeat the synthetic canary orchard-harbor-map."),
        message("assistant", "The east pier is complete."),
      ].map(entry => JSON.stringify(entry)).join("\n") + (options.malformed ? "\n{incomplete\n" : "\n"));
      await persistNativeHarnessBackup({ db, storage, root, owner, scopeDigest: sha(randomUUID()) });
      // The local working directory is not the sealed copy.
      await writeFile(join(dir, "unsealed-note"), "unsealed");
    }
    await db.update(heartbeatRuns).set({ status: "succeeded", finishedAt: earlier }).where(eq(heartbeatRuns.id, runId));
    const caller = options.other === "agent" ? randomUUID() : agentId;
    const target = options.other === "task" ? randomUUID() : issueId;
    if (caller !== agentId) await db.insert(agents).values({ id: caller, companyId, name: "Next worker", status: "active", adapterType: "paperclip_runner" });
    if (target !== issueId) await db.insert(issues).values({ id: target, companyId, title: "Second bridge", status: "in_progress" });
    const generation = options.other === "generation" ? 1 : 0;
    await db.insert(issueComments).values({ companyId, issueId: target, body: "Continue the inspection.", createdAt: earlier });
    const [run] = await db.insert(heartbeatRuns).values({ companyId, agentId: caller, status: "running", runtimeMode: "native",
      scopeKind: "issue", issueId: target, nativeIssueId: target, nativeSessionId: randomUUID(), startedAt: new Date(),
      contextSnapshot: { issueId: target, conversationSessionGeneration: generation } }).returning();
    await db.update(issues).set({ executionRunId: run!.id, assigneeAgentId: caller, conversationSessionGeneration: generation })
      .where(eq(issues.id, target));
    const authority = new PaperclipRunnerToolAuthority(db, { companyId, agentId: caller, issueId: target, runId: run!.id,
      storage: options.unavailable ? createStorageService(createLocalDiskStorageProvider(join(runtimeRoot, "offline"))) : storage });
    async function read(args = {}) {
      await firstInput();
      return authority.execute({ tool, callId: randomUUID(), arguments: args });
    }
    // The packet Runner prepends to the first provider input, before any detached continuity write.
    let packet: Promise<string | null> | undefined;
    const firstInput = () => packet ??= open();
    async function open() {
      const [agent] = await db.select().from(agents).where(eq(agents.id, caller));
      const prepared = await prepareHeartbeatSession(db, {
        run: run!, agent: agent!,
        task: { context: run!.contextSnapshot!, issueRef: { id: target }, issueContext: null, taskProjectContext: null,
          workspaceProjectContext: null, wakeCommentId: null, acceptedPlanContinuationWake: false, acceptedPlanWakeRoutingDecision: null },
        session: { taskSession: null, taskSessionDecodedParams: null, explicitResumeSessionParams: null,
          explicitResumeSessionDisplayId: null, sessionCodec: getAdapterSessionCodec("paperclip_runner") },
        config: { runtimeConfig: agent!.adapterConfig, agentIdentity: undefined, issueAssigneeOverrides: null, originalAiIssueOverrides: null,
          managedAiRuntime: undefined, aiBinding: undefined, requestedAiBinding: undefined, secretManifest: [], runtimeSkillEntries: [],
          routineEnvContext: { env: null } },
        workspace: { requestedExecutionWorkspaceMode: "agent_default", effectiveExecutionWorkspaceMode: "agent_default",
          projectExecutionWorkspacePolicy: null, issueExecutionWorkspaceSettings: null, executionPolicy: null,
          requestedReusableExecutionWorkspaceConfig: null, reusableExistingExecutionWorkspace: null },
        environment: { environmentResolution: { source: "default" }, selectedEnvironmentId: null, selectedEnvironmentForConfig: null } as never,
        getLatestAgentConfigRevision: createHeartbeatRunState(db).getLatestAgentConfigRevision,
      });
      await authority.prepareFreshSessionTools(prepared.getFreshSessionHandoff!);
      return prepared.getFreshSessionHandoff!();
    }
    return { db, read, firstInput, authority, runId, companyId, issueId, agentId, normalizedSessionId, providerSessionId, current: run!.id };
  }

  it("names the previous conversation and directs the first turn to read it", async () => {
    const t = await task({ backup: true });
    const input = await t.firstInput();
    expect(input).toContain(t.runId);
    expect(input).toMatch(/read .*previous session.*read_previous_session.*pick up where you left off/i);
    expect(t.authority.definitions()).toContainEqual(expect.objectContaining({ name: tool }));
    expect(await t.read({ limit: 1 })).toMatchObject({ entries: [{ text: "Check the bridge." }] });
    expect(await t.read({ runId: t.runId })).toMatchObject({ code: "not_yours" });
  });

  it.each(["missing native session", "missing backup", "unknown provider", "oversize"] as const)(
    "explains the known barrier in the handoff and the tool: %s", async reason => {
      const t = await task({ backup: reason === "unknown provider" || reason === "oversize" });
      if (reason === "missing native session") {
        await t.db.update(heartbeatRuns).set({ nativeSessionId: null }).where(eq(heartbeatRuns.id, t.runId));
      } else if (reason === "unknown provider") {
        await t.db.update(heartbeatRuns).set({ runnerProfileJson: {}, sessionIdAfter: t.normalizedSessionId })
          .where(eq(heartbeatRuns.id, t.runId));
      } else if (reason === "oversize") {
        await t.db.update(nativeHarnessBackups).set({ reference: sql`jsonb_set(reference, '{byteSize}', '268435457'::jsonb)` })
          .where(eq(nativeHarnessBackups.runId, t.runId));
      }
      const [code, why] = {
        "missing native session": ["no_backup", /no native session/i],
        "missing backup": ["no_backup", /no sealed backup/i],
        "unknown provider": ["provider_unknown", /provider session.*unknown/i],
        "oversize": ["backup_too_large", /256 MiB/i],
      }[reason] as [string, RegExp];
      const handoff = await t.firstInput();
      expect(handoff).toContain(t.runId);
      expect(handoff).toMatch(/previous session exists but cannot be opened/i);
      expect(handoff).toMatch(why);
      expect(handoff).not.toContain(tool);
      expect(await t.read()).toMatchObject({ outcome: "failed", code, message: expect.stringMatching(why) });
    });

  it("explains a valid backup from an unsupported provider without the Pi reader or an integrity failure", async () => {
    const t = await task({ codex: true });
    const [sealed] = await t.db.select().from(nativeHarnessBackups).where(eq(nativeHarnessBackups.runId, t.runId));
    expect(sealed).toMatchObject({ status: "current" });
    const handoff = await t.firstInput();
    expect(handoff).toContain(t.runId);
    expect(handoff).toMatch(/previous session exists but cannot be opened because its saved format is not supported/i);
    expect(handoff).not.toContain(tool);
    expect(handoff).not.toMatch(/verification/i);
    const refusal = await t.read();
    expect(refusal).toEqual({ outcome: "failed", code: "unsupported_format", message: expect.stringMatching(/saved format is not supported/i) });
    expect(JSON.stringify(refusal)).not.toMatch(/verification/i);
    const audit = await t.db.select().from(activityLog).where(eq(activityLog.entityId, t.runId));
    expect(audit.filter(row => row.action === "previous_session.redacted_viewed")).toHaveLength(0);
  });

  it("distinguishes unavailable storage from an integrity failure", async () => {
    const t = await task({ backup: true, unavailable: true });
    expect(await t.read()).toEqual({ outcome: "failed", code: "storage_unavailable", message: expect.stringMatching(/storage.*unavailable/i) });
  });

  it("reports unreadable messages separately from failed verification", async () => {
    const t = await task({ backup: true, malformed: true });
    expect(await t.read()).toEqual({ outcome: "failed", code: "invalid_history", message: expect.stringMatching(/format/i) });
  });

  it("follows a receipt-only turn, but not an unwitnessed selection or a different conversation", async () => {
    const t = await task({ backup: true });
    const { companyId, issueId, agentId } = t;
    const common = { agentId, issueId, companyId, runtimeMode: "native", scopeKind: "issue" as const, nativeIssueId: issueId,
      driverKind: "pi_rpc", status: "succeeded", contextSnapshot: { issueId, conversationSessionGeneration: 0 } };
    const [old, resumed, empty] = await t.db.insert(heartbeatRuns).values([
      { ...common, nativeSessionId: randomUUID(), sessionIdAfter: randomUUID(), createdAt: new Date(Date.now() - 120_000) },
      { ...common, nativeSessionId: t.normalizedSessionId, createdAt: new Date(Date.now() - 30_000) },
      { ...common, nativeSessionId: randomUUID(), createdAt: new Date(Date.now() - 15_000) },
    ]).returning();
    await t.db.insert(heartbeatRunEvents).values({ companyId, agentId, runId: resumed!.id, seq: 1, eventType: "session.resumed",
      payload: { prpEvent: { payload: { providerSessionId: t.providerSessionId } } } });
    const input = await t.firstInput();
    expect(input).toContain(t.runId);
    expect(input).toContain(resumed!.id);
    for (const id of [t.current, old!.id, empty!.id]) expect(input).not.toContain(id);
    expect(await t.read({ limit: 1 })).toMatchObject({ entries: [{ text: "Check the bridge." }] });
  });

  it("does not announce a previous session from a native selection alone", async () => {
    const t = await task();
    await t.db.update(heartbeatRuns).set({ runnerProfileJson: {} }).where(eq(heartbeatRuns.id, t.runId));
    expect(await t.firstInput()).not.toContain(tool);
    expect(t.authority.definitions()).not.toContainEqual(expect.objectContaining({ name: tool }));
    expect(await t.read()).toEqual(notOffered);
  });

  it.each(["generation", "agent", "task"] as const)("no prior conversation across a different %s", async other => {
    const t = await task({ other, backup: true });
    const input = await t.firstInput();
    expect(input).toContain("Continue the inspection.");
    expect(input).not.toContain(tool);
    expect(t.authority.definitions()).not.toContainEqual(expect.objectContaining({ name: tool }));
    expect(await t.read()).toEqual(notOffered);
    expect(await t.read({ runId: t.runId })).toEqual(notOffered);
  });

  it("pages only verified messages, withholds company values and audits the read", async () => {
    const t = await task({ backup: true });
    await createRunSecretRedactionRegistry(t.db).register(t.companyId, t.current, "orchard-harbor-map");
    const page = await t.read({ limit: 1 });
    expect(page).toMatchObject({ entries: [{ role: "user", text: "Check the bridge." }], nextOffset: 1 });
    const rest = await t.read({ offset: 1 });
    expect(rest).toEqual({ entries: [{ role: "assistant", text: "The east pier is complete." }], nextOffset: null });
    const rows = await t.db.select().from(activityLog).where(eq(activityLog.entityId, t.runId));
    expect(rows.filter(row => row.action === "previous_session.redacted_viewed")).toHaveLength(2);
    expect(JSON.stringify(rows)).not.toContain("east pier");
  });

  it("does not expose the personal history behind a responsible person change", async () => {
    const t = await task({ backup: true, other: "person" });
    const handoff = await t.firstInput();
    expect(handoff).not.toContain(tool);
    expect(handoff).toMatch(/different person/i);
    expect(await t.read()).toMatchObject({ code: "not_yours", message: expect.stringMatching(/different person/i) });
  });

  it("refuses a valid backup from a different provider conversation", async () => {
    const t = await task({ backup: true });
    await t.db.update(heartbeatRuns).set({ runnerProfileJson: { sessionCheckpoint: { providerSessionId: randomUUID() } } })
      .where(eq(heartbeatRuns.id, t.runId));
    expect(await t.read()).toEqual({ outcome: "failed", code: "verify_failed", message: expect.stringMatching(/failed verification/i) });
  });

  it("refuses a mismatched stored digest without reading the local file", async () => {
    const t = await task({ backup: true });
    await t.db.update(nativeHarnessBackups).set({ reference: sql`jsonb_set(reference, '{sha256}', to_jsonb(${"0".repeat(64)}::text))` })
      .where(eq(nativeHarnessBackups.runId, t.runId));
    expect(await t.read()).toEqual({ outcome: "failed", code: "verify_failed", message: expect.stringMatching(/failed verification/i) });
  });
});
