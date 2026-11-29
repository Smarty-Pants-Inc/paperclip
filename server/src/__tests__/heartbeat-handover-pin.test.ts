// Keep reason: F5-1/F6-1 real heartbeat caller and N1/N3 saved-byte isolation.
// This is a recording backend, not a test server, sandbox or live model row.
import { createHash, randomUUID } from "node:crypto";
import { mkdir, rename, writeFile } from "node:fs/promises";
import { dirname, join } from "node:path";
import { fileURLToPath } from "node:url";
import { afterAll, beforeAll, describe, expect, it, vi } from "vitest";
import { eq } from "drizzle-orm";
import { agents, assets, authUsers, companies, companyMemberships, createDb, heartbeatRunEvents, heartbeatRuns, issueAttachments, issueComments, issues, issueWorkProducts, projects, projectWorkspaces } from "@paperclipai/db";
import type { NativeExecutionInput, NativeSession, NativeSessionBackend, PrpEvent } from "@paperclipai/paperclip-runner";
import { CONTROL_PLANE_CONFORMANCE_RESULT, CONTROL_PLANE_CONFORMANCE_TERMINAL } from "../vendor/paperclip-runner/testing.js";
import { startEmbeddedPostgresTestDatabase } from "./helpers/embedded-postgres.js";
import { createIsolatedTestHome } from "./helpers/isolated-test-home.js";
import { heartbeatService } from "../services/heartbeat.js";
import { instanceSettingsService } from "../services/instance-settings.js";
import { issueService } from "../services/issues.js";
import { buildNativeHarnessBackupManifest, scopedRunnerdStateRoot } from "../services/native-runtime/native-session-executor.js";
import { publishNativeHarnessBackup } from "../services/native-runtime/native-harness-backup-publication.js";
import { getStorageService } from "../storage/index.js";
import * as workspacePreparation from "../services/heartbeat/workspace-preparation.js";
import * as sessionPreparation from "../services/heartbeat/session-preparation.js";
import * as freshReadiness from "../services/fresh-workspace-continuation.js";

const hash = (text: string) => createHash("sha256").update(text).digest("hex");
const bytes = (providerId: string, marker: string, at: string) => Buffer.from([
  { type: "session", id: providerId, version: 3, timestamp: at },
  { type: "message", id: "u", parentId: null, timestamp: at, message: { role: "user", content: marker } },
  { type: "message", id: "a", parentId: "u", timestamp: at, message: { role: "assistant", content: "Source work remains unresolved; reconcile." } },
].map(value => JSON.stringify(value)).join("\n") + "\n");

describe("real heartbeat pinned-save caller", () => {
  let database: Awaited<ReturnType<typeof startEmbeddedPostgresTestDatabase>>, db: ReturnType<typeof createDb>;
  beforeAll(async () => { database = await startEmbeddedPostgresTestDatabase("heartbeat-pin-"); db = createDb(database.connectionString); }, 120_000);
  afterAll(async () => { await database?.cleanup(); });
  it.each([... [false, true].flatMap(chat => ["fresh", "a8"].map(mode => ({ chat, mode }))), { chat: false, mode: "workspace-retry" }])(
    "(d) F5/F6 actual heartbeat rows deliver, chat=$chat mode=$mode", async ({ chat, mode }) => {
      const home = createIsolatedTestHome();
      vi.stubEnv("PAPERCLIP_HOME", home.home);
      vi.stubEnv("PAPERCLIP_RUNNER_STATE_DIR", join(home.home, "state"));
      const companyId = randomUUID(), agentId = randomUUID(), issueId = randomUUID(), projectId = randomUUID(), workspaceId = randomUUID(), productId = randomUUID();
      const person = `pin-caller-${randomUUID()}`, prefix = `HPC${companyId.slice(0, 8)}`;
      const repoRoot = fileURLToPath(new URL("../../../", import.meta.url));
      const sent: { runId: string; text: string }[] = [], executions: NativeExecutionInput[] = [];
      let firstRunId = "", oldProvider = "", oldSaveRoot = "";
      const retryId = randomUUID(), preparationReceipts: unknown[] = [];
      const actualReadiness = freshReadiness.readFreshWorkspaceReadiness;
      const readiness = vi.spyOn(freshReadiness, "readFreshWorkspaceReadiness").mockImplementation(async (database, run) =>
        mode === "workspace-retry" && firstRunId && run.id !== firstRunId
          ? { mode: "fresh_isolated_workspace", retryIntentId: retryId, sourceRunId: firstRunId, retainedSourceIds: [] }
          : actualReadiness(database, run));
      const actualVerify = freshReadiness.verifyRetryWorkspace;
      const verification = vi.spyOn(freshReadiness, "verifyRetryWorkspace").mockImplementation(async (...args) =>
        mode === "workspace-retry" && firstRunId && args[2].id !== firstRunId
          ? { mode: "fresh_isolated_workspace", retryIntentId: retryId, sourceRunId: firstRunId, retainedSourceIds: [] }
          : actualVerify(...args));
      const actualSession = sessionPreparation.prepareHeartbeatSession;
      const prepareSession = vi.spyOn(sessionPreparation, "prepareHeartbeatSession").mockImplementation(async (database, input) => {
        const result = await actualSession(database, input);
        if (firstRunId && input.run.id !== firstRunId) {
          const [run] = await db.select().from(heartbeatRuns).where(eq(heartbeatRuns.id, input.run.id));
          preparationReceipts.push(run.runnerProfileJson?.previousProviderSessionPin);
        }
        return result;
      });
      const actualWorkspace = workspacePreparation.prepareHeartbeatWorkspace;
      const workspace = vi.spyOn(workspacePreparation, "prepareHeartbeatWorkspace").mockImplementation(async (database, input) => {
        if (oldSaveRoot) {
          // Drive the ACTUAL heartbeat phase callback, not a copied event body.
          // The workspace I/O is a bounded fixture; admission and run events are
          // real. A fake recording backend has no runner control-plane files,
          // so detach the fixture's save tree AFTER first capture, before A8's
          // unrelated local-runner admission. The pin must survive this move.
          for (const phase of ["snapshot.git", "snapshot.baseline", "pack", "seed.verify", "stage.workspace"]) {
            await input.onWorkspaceSnapshotPhase?.(phase, async () => undefined);
          }
          await rename(oldSaveRoot, `${oldSaveRoot}.fixture-detached`); oldSaveRoot = "";
          if (mode === "workspace-retry") throw new workspacePreparation.RetryWorkspaceRefused("fixture: retained workspace refused after FIRST capture");
        }
        return actualWorkspace(database, input);
      });
      const backendFactory = (execution: NativeExecutionInput): NativeSessionBackend => {
        executions.push(execution); firstRunId ||= execution.binding.runId;
        const runId = execution.binding.runId, freshProvider = `provider-${runId}`;
        oldProvider ||= freshProvider;
        const identity = { companyId, agentId, issueId, runId, sessionId: execution.session.normalizedSessionId! };
        const capabilities = { resume: true, typedEvents: true, steering: false, interruption: true, structuredResult: true };
        const result = structuredClone(CONTROL_PLANE_CONFORMANCE_RESULT), ref = `work_product:${productId}`;
        result.completionClaim.contractRevision = execution.completionContract.contract.revision;
        result.completionClaim.criteria = execution.completionContract.contract.criteria.map(criterion => ({ ...result.completionClaim.criteria[0]!, criterionId: criterion.id, evidenceRefs: [ref] }));
        result.evidence = [{ kind: "work_product", ref }]; result.verification[0]!.artifactRef = ref;
        let started!: () => void;
        const start = new Promise<void>(resolve => { started = resolve; });
        const turnId = `turn-${runId}`;
        const session: NativeSession = {
          identity: () => identity, capabilities: async () => capabilities,
          async *events() {
            await start;
            const [run] = await db.select().from(heartbeatRuns).where(eq(heartbeatRuns.id, runId));
            yield { schema: "paperclip.prp.event.v1", sourceEventId: `${runId}:terminal`, sourceSeq: 1, sourceInstanceId: run.runnerInstanceId!, sourceKind: "runner", runId,
              normalizedSessionId: identity.sessionId, turnId, eventType: "turn.completed", schemaVersion: 1, priority: 0, emittedAt: new Date().toISOString(), payload: {} } satisfies PrpEvent;
          },
          async startTurn(input) { sent.push({ runId, text: input.message.text }); started(); return { turnId }; },
          async result() { await start; return { result, terminal: CONTROL_PLANE_CONFORMANCE_TERMINAL, turnId }; },
          async snapshot() { return { backendKind: "mock", sessionId: `driver-${runId}`, identity, providerSessionId: freshProvider, activeTurnId: null, pendingRuntimeRequests: [], lineage: [], cursor: "1" }; },
          async close() {},
        };
        return {
          async descriptor() { return { kind: "mock", name: "heartbeat-pin-recorder", version: "1", capabilities, runtimeContextCapabilities: { instructions: "native", skills: "native", mcp: "native" } }; },
          async openSession() { return session; },
          async recoverSession() { return { recovered: false, resumeStateUnavailable: true, reason: "recording source unavailable" }; },
        };
      };
      const heartbeat = heartbeatService(db, { nativeSessionBackendFactory: backendFactory });
      try {
        await instanceSettingsService(db).updateExperimental({ enableNativeRunner: true, enableIsolatedWorkspaces: true });
        await db.insert(authUsers).values({ id: person, name: "Pin caller", email: `${person}@example.test`, createdAt: new Date(), updatedAt: new Date() });
        await db.insert(companies).values({ id: companyId, name: "Heartbeat pin", issuePrefix: prefix, status: "active", defaultResponsibleUserId: person });
        await db.insert(companyMemberships).values({ companyId, principalType: "user", principalId: person, status: "active", membershipRole: "member" });
        await db.insert(projects).values({ id: projectId, companyId, name: "Pin project", status: "active" });
        await db.insert(projectWorkspaces).values({ id: workspaceId, companyId, projectId, name: "Pin workspace", cwd: repoRoot, isPrimary: true });
        await db.insert(agents).values({ id: agentId, companyId, name: "Pin asker", adapterType: "paperclip_runner", status: "active",
          adapterConfig: { provider: "pi_rpc", model: "example/model", lifecycleMode: "per_turn", sessionContinuity: "paperclip", env: { PAPERCLIP_PI_OPEN_TURN_MS: "0" }, workspaceStrategy: { type: "project_primary" } },
          runtimeConfig: { heartbeat: { wakeOnDemand: true, maxConcurrentRuns: 1 } } });
        await db.insert(issues).values({ id: issueId, companyId, projectId, projectWorkspaceId: workspaceId, issueNumber: 1, identifier: `${prefix}-1`,
          title: "Keep the actual caller's hand-over", status: "in_progress", assigneeAgentId: agentId, responsibleUserId: person, workMode: "standard",
          executionWorkspaceSettings: { mode: "shared_workspace" }, ...(chat ? { conversationAgentId: agentId, conversationUserId: person, conversationState: "active", conversationSessionGeneration: 1 } : {}) });
        await db.insert(issueWorkProducts).values({ id: productId, companyId, issueId, type: "artifact", provider: "paperclip", title: "Recording artifact", status: "ready_for_review", reviewState: "approved" });
        const first = await heartbeat.wakeup(agentId, { source: "automation", triggerDetail: "system", reason: "issue_commented", requestedByActorType: "user", requestedByActorId: person,
          payload: { issueId }, contextSnapshot: { issueId, taskId: issueId, skipIssueComment: true } });
        await heartbeat.drainActiveRunExecutions();
        const source = (await db.select().from(heartbeatRuns).where(eq(heartbeatRuns.id, first!.id)))[0]!;
        expect(source.status, source.error ?? undefined).toBe("succeeded");
        const execution = source.runnerProfileJson!.nativeExecutionInput as NativeExecutionInput;
        const root = scopedRunnerdStateRoot(execution), savedAt = new Date().toISOString();
        const relative = join("runner", "pi-sessions", hash(execution.session.normalizedSessionId!), "session.jsonl");
        const snapshot = bytes(oldProvider, "REAL_CALLER_PINNED_UNRESOLVED", savedAt);
        const pendingRoot = join(root, "failover-backups", "pending-fixture");
        await mkdir(dirname(join(pendingRoot, relative)), { recursive: true, mode: 0o700 });
        await writeFile(join(pendingRoot, relative), snapshot, { mode: 0o600 });
        const manifest = buildNativeHarnessBackupManifest({ backupRoot: pendingRoot, execution, runnerInstanceId: source.runnerInstanceId!, providerSessionIdentity: { providerSessionId: oldProvider },
          sourceProviderLeaseId: "recording-fixture", completedAt: savedAt });
        await writeFile(join(pendingRoot, "manifest.json"), JSON.stringify(manifest), { mode: 0o600 });
        await publishNativeHarnessBackup({ db, companyId, scopeDigest: hash(execution.session.normalizedSessionId!), backupRoot: join(root, "failover-backups"), pendingRoot });
        oldSaveRoot = root;
        const svc = issueService(db);
        await svc.update(issueId, { status: "todo", actorUserId: person });
        const comment = await svc.addComment(issueId, "CURRENT_PERSON_STILL_OWED_QUESTION", { userId: person });
        const asking = await heartbeat.wakeup(agentId, { source: "automation", triggerDetail: "system", reason: "issue_reopened_via_comment", requestedByActorType: "user", requestedByActorId: person,
          payload: { issueId, commentId: comment.id, mutation: "comment", reopenedFrom: "done" },
          contextSnapshot: { issueId, taskId: issueId, wakeCommentId: comment.id, reopenedFrom: "done", skipIssueComment: true,
            ...(mode === "fresh" ? { forceFreshSession: true, explicitFreshSession: true } : {}) } });
        await heartbeat.drainActiveRunExecutions();
        const current = (await db.select().from(heartbeatRuns).where(eq(heartbeatRuns.id, asking!.id)))[0]!;
        const events = await db.select({ type: heartbeatRunEvents.eventType, seq: heartbeatRunEvents.seq, message: heartbeatRunEvents.message }).from(heartbeatRunEvents).where(eq(heartbeatRunEvents.runId, asking!.id));
        const input = sent.find(value => value.runId === asking!.id)?.text ?? "";
        const attachments = await db.select().from(issueAttachments).where(eq(issueAttachments.issueId, issueId));
        let carrier = input;
        if (attachments[0]) {
          const [asset] = await db.select().from(assets).where(eq(assets.id, attachments[0].assetId));
          const object = await getStorageService().getObject(companyId, asset.objectKey), chunks: Buffer[] = [];
          for await (const chunk of object.stream) chunks.push(Buffer.from(chunk));
          carrier = Buffer.concat(chunks).toString();
        }
        if (process.env.TASK_OUT) await writeFile(join(process.env.TASK_OUT, `real-heartbeat-${chat ? "inline" : "asset"}-${mode}.json`), JSON.stringify({
          sourceRunId: source.id, askingRunId: current.id, sourceProvider: oldProvider, askingProvider: current.sessionIdAfter,
          sourceNormalized: source.nativeSessionId, askingNormalized: current.nativeSessionId, sourceSaveSha256: hash(snapshot.toString()), savedAt,
          askingStatus: current.status, askingError: current.error, pin: current.runnerProfileJson?.previousProviderSessionPin, checks: current.resultJson?.previousProviderSessionChecks,
          events, firstInput: input, carrier, commentId: comment.id, preparationReceipts,
        }, null, 2), { mode: 0o600 });
        if (mode === "workspace-retry") {
          // This row takes the REAL :3065 branch, and then delivers through
          // normal admission as well. Only readiness and the first refusal
          // are fixtures; the second session/workspace preparation is real.
          expect(preparationReceipts, current.error ?? undefined).toHaveLength(2);
          expect(preparationReceipts[0]).toMatchObject({ status: "pinned", sha256: hash(snapshot.toString()) });
          expect(preparationReceipts[1]).toEqual(preparationReceipts[0]);
        }
        expect(current.status, current.error ?? undefined).toBe("succeeded");
        expect(events.some(event => event.type === "lifecycle" && event.message === "run started")).toBe(true);
        expect(events.some(event => event.type === "lifecycle" && /workspace/i.test(event.message ?? ""))).toBe(true);
        expect(events.some(event => event.type === "run.performance.span")).toBe(true);
        expect(events.some(event => event.type === "run.startup.reuse")).toBe(true);
        expect(input).toContain("CURRENT_PERSON_STILL_OWED_QUESTION");
        expect(input).toContain(`as of ${savedAt}, 1 saved visible turns`);
        expect(carrier).toContain("REAL_CALLER_PINNED_UNRESOLVED");
        expect(await db.select().from(issueComments).where(eq(issueComments.id, comment.id))).toHaveLength(1);
        expect(current.resultJson?.previousProviderSessionChecks).toMatchObject({ neverOk: false });
        if (mode === "a8") expect(current.nativeSessionId).toBe(source.nativeSessionId);
      } finally {
        await heartbeat.drainActiveRunExecutions();
        workspace.mockRestore(); prepareSession.mockRestore(); readiness.mockRestore(); verification.mockRestore();
        vi.unstubAllEnvs(); home.cleanup();
      }
    }, 60_000);
});
