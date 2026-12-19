// test-budget:allow-standalone-db: fork-only RED for the re-attach hand-back from the outer catch; the hand-back's own fork commit shipped no test file to extend
// Fork-only. After a server restart, restart recovery re-attaches a run's live remote Runner (a reattach_remote_runner
// claim). If the run's preparation then fails before the inner try that holds the hand-back (here: the execution
// configuration's connection-instruction read refuses a run whose project no longer matches its task's), the run must be
// handed back to restart recovery, as a failure inside the inner try is. Failing it instead leaves its live Runner
// unowned on the box, and every later run there is refused (runner_port_holder_owner_not_settled).
// Real database, real heartbeat service, real tool gateway, real restart recovery; the provider is never reached.
import { createHash, randomUUID } from "node:crypto";
import { and, eq } from "drizzle-orm";
import { expect, it, vi } from "vitest";
import { authUsers, companyMemberships, heartbeatRunEvents, heartbeatRuns, issues, nativeRunFinalizations, projects, toolApplications,
  toolConnections } from "@paperclipai/db";
import { heartbeatService } from "../services/heartbeat.js";
import { instanceSettingsService } from "../services/instance-settings.js";
import { registerAssignedMcpGateway } from "../services/native-runtime/assigned-mcp-tools.js";
import { createToolGatewayService } from "../services/tool-gateway.js";
import { describeEmbeddedPostgres, nativeRestartFixture } from "./helpers/native-restart.js";
import { waitForCondition } from "./helpers/native-restart-fixture.js";

const HANDED_BACK = "Preparation failed while re-attaching to this run's live Runner; the same run is handed back to restart recovery";
const NOT_HANDED_BACK = "Preparation failed while re-attaching to this run's live Runner and the run was not handed back; it fails with that Runner unsettled";

describeEmbeddedPostgres("a re-attach preparation that fails before the inner try", () => {
  const fixture = nativeRestartFixture();

  // A live run on a remote sandbox whose task moved to another project after the run's snapshot was taken; restart
  // recovery re-attaches it, and its preparation fails in the execution configuration.
  async function reattachAfterProjectMove(label: string, handBacks?: number) {
    const f = await fixture.seedRun(label);
    const { companyId } = fixture.current;
    await instanceSettingsService(f.db).updateExperimental({ enableNativeRunner: true });
    const userId = randomUUID();
    await f.db.insert(authUsers).values({ id: userId, name: "Operator", email: `${userId}@example.invalid`, createdAt: new Date(), updatedAt: new Date() });
    await f.db.insert(companyMemberships).values({ companyId, principalType: "user", principalId: userId, membershipRole: "owner" });
    // The task moved to another project after the run's snapshot was taken.
    const [snapshotProject, taskProject] = [randomUUID(), randomUUID()];
    await f.db.insert(projects).values([{ id: snapshotProject, companyId, name: `Snapshot project ${label}` }, { id: taskProject, companyId, name: `Task project ${label}` }]);
    await f.db.update(issues).set({ projectId: taskProject }).where(eq(issues.id, f.issueId));
    // A live run on a remote sandbox: restart recovery re-attaches its Runner.
    await f.db.update(heartbeatRuns).set({
      responsibleUserId: userId, completionContractId: null, completionContractSha256: null,
      contextSnapshot: { issueId: f.issueId, projectId: snapshotProject, ...(handBacks ? { reattachPreparationHandBacks: handBacks } : {}) },
      processPid: null, processStartedAt: new Date("2020-01-01T00:00:00Z"),
      runnerProfileJson: { ...f.preparedProfile,
        nativeWorkspaceSync: { schema: "paperclip.native-workspace-sync/v3", state: "prepared", descriptorSha256: "a".repeat(64),
          baselineSha256: "b".repeat(64), finalHostSha256: null, workspaceId: randomUUID(), leaseId: randomUUID(), providerLeaseId: "sandbox",
          remoteCwd: "/workspace", resourceDisposition: "destroy" },
        sessionCheckpoint: { identity: { companyId, agentId: fixture.current.agentId, issueId: f.issueId, runId: f.runId,
          sessionId: f.native.normalizedSessionId }, providerSessionId: "provider-session", process: { providerPid: process.pid } } },
    }).where(eq(heartbeatRuns.id, f.runId));
    // A connection with agent instructions: the execution configuration reads them for the run, through its run context.
    const [application] = await f.db.insert(toolApplications).values({ companyId, name: `Fixture app ${label}`, type: "mcp_http" }).returning();
    await f.db.insert(toolConnections).values({ companyId, applicationId: application!.id, name: "Fixture", uid: `fixture-${randomUUID()}`,
      transport: "mcp_remote", enabled: true, status: "active", agentInstructions: { enabled: true, text: "Use the fixture." } });
    registerAssignedMcpGateway(f.db, createToolGatewayService(f.db, {}));

    const heartbeat = heartbeatService(f.db, {
      nativeSessionBackendFactory: vi.fn(() => { throw new Error("A failed re-attach preparation must not open a provider session"); }),
    });
    const events = async () => f.db.select({ message: heartbeatRunEvents.message, payload: heartbeatRunEvents.payload }).from(heartbeatRunEvents)
      .where(eq(heartbeatRunEvents.runId, f.runId));
    const runRow = async () => (await f.db.select().from(heartbeatRuns).where(eq(heartbeatRuns.id, f.runId)))[0]!;
    try {
      const { claims } = await heartbeat.recoverNativeRunsAfterRestart(new Date(), [f.runId]);
      expect(claims).toEqual([expect.objectContaining({ runId: f.runId, kind: "reattach_remote_runner" })]);
      await waitForCondition("the failed re-attach preparation is settled", async () =>
        (await runRow()).status !== "running" || (await events()).some(event => event.message === HANDED_BACK), 30_000);
    } finally {
      await heartbeat.drainActiveRunExecutions();
    }
    return { f, run: await runRow(), events: await events() };
  }

  it("hands the run back to restart recovery instead of failing it with its live Runner unowned", async () => {
    const { f, run, events } = await reattachAfterProjectMove("OUTER-HAND-BACK");
    expect({ status: run.status, errorCode: run.errorCode, handBacks: (run.contextSnapshot as Record<string, unknown>).reattachPreparationHandBacks })
      .toEqual({ status: "running", errorCode: null, handBacks: 1 });
    // The hand-back is recorded with its reason: the preparation failed where the live run's did, in the execution
    // configuration, on the moved project (the message is kept only as its fingerprint).
    const fingerprint = createHash("sha256").update("Project context does not match issue context").digest("hex").slice(0, 12);
    expect(events.filter(event => event.message === HANDED_BACK)).toEqual([{ message: HANDED_BACK,
      payload: expect.objectContaining({ retryReasonCode: "reattach_preparation_failed", preparationStep: "execution_configuration",
        errorNames: ["ToolGatewayHttpError"], messageFingerprint: fingerprint, handBack: 1, maxHandBacks: 3 }) }]);
    const [owner] = await f.db.select().from(nativeRunFinalizations).where(and(eq(nativeRunFinalizations.runId, f.runId)));
    expect(owner).toMatchObject({ phase: "observed", leaseOwner: null });
  }, 90_000);

  // The bound stays: past the existing cap the outer path fails the run as before, and records why it was not handed back.
  it("fails the run as before once the hand-backs reached their cap, and records why", async () => {
    const { run, events } = await reattachAfterProjectMove("OUTER-HAND-BACK-CAP", 3);
    expect({ status: run.status, errorCode: run.errorCode }).toEqual({ status: "failed", errorCode: "setup_failed" });
    expect(events.filter(event => event.message === HANDED_BACK)).toEqual([]);
    expect(events.filter(event => event.message === NOT_HANDED_BACK)).toEqual([{ message: NOT_HANDED_BACK,
      payload: expect.objectContaining({ retryReasonCode: "reattach_preparation_failed", handedBack: false, handBackReason: "bound_reached",
        handBacks: 3, preparationStep: "execution_configuration" }) }]);
  }, 90_000);
});
