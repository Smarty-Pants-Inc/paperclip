import { randomUUID } from "node:crypto";
import { eq } from "drizzle-orm";
import { afterAll, beforeAll, describe, expect, it } from "vitest";
import { agents, companies, createDb, heartbeatRuns, issueComments, issueRecoveryActions, issues } from "@paperclipai/db";
import { getEmbeddedPostgresTestSupport, startEmbeddedPostgresTestDatabase } from "../__tests__/helpers/embedded-postgres.js";
import { admitExplicitNativeContinuation } from "./explicit-native-continuation.js";
import { settleCancelledLegacyPreparation } from "./legacy-execution-recovery.js";
import { legacyControllerBootId } from "./legacy-controller-lease.js";

// A person presses Stop while their first chat message is still starting, then sends the next one. The stopped run is
// already cancelled, but the controller that owned it is still unwinding: the terminal write recorded a reconciliation
// hold, and the controller settles it as "stopped before its adapter started" only when its own cleanup ends. A message
// that arrives in that window must wait for that settlement, not be told that Retry cannot continue.
const support = await getEmbeddedPostgresTestSupport();
(support.supported ? describe : describe.skip)("a message sent just after a startup Stop", () => {
  let database: Awaited<ReturnType<typeof startEmbeddedPostgresTestDatabase>>;
  let db: ReturnType<typeof createDb>;
  beforeAll(async () => {
    database = await startEmbeddedPostgresTestDatabase("startup-stop-settling-");
    db = createDb(database.connectionString);
  }, 90_000);
  afterAll(async () => { await db?.$client.end({ timeout: 1 }); await database?.cleanup(); });

  async function seed(controller: "unwinding" | "gone") {
    const companyId = randomUUID(), agentId = randomUUID(), issueId = randomUUID(), runId = randomUUID();
    const commentId = randomUUID();
    const now = Date.now(), stopAt = new Date(now - 2_000), finishedAt = new Date(now - 1_500);
    await db.insert(companies).values({ id: companyId, name: "Startup stop", defaultResponsibleUserId: "board",
      issuePrefix: "S" + companyId.replaceAll("-", "").slice(0, 8) });
    await db.insert(agents).values({ id: agentId, companyId, name: "Chat agent", role: "general",
      adapterType: "paperclip_runner", status: "idle", runtimeConfig: { heartbeat: { maxConcurrentRuns: 1 } } });
    await db.insert(issues).values({ id: issueId, companyId, title: "Chat", status: "in_review",
      assigneeAgentId: agentId, conversationAgentId: agentId, conversationUserId: "board", conversationState: "waiting" });
    // The run was stopped during startup: its runtime never resolved, so it is still a legacy row.
    await db.insert(heartbeatRuns).values({ id: runId, companyId, agentId, issueId, runtimeMode: "legacy",
      status: "cancelled", errorCode: "cancelled", startedAt: new Date(now - 2_500), finishedAt,
      contextSnapshot: { issueId }, executionStage: "preparing",
      controllerBootId: legacyControllerBootId,
      controllerLeaseExpiresAt: controller === "unwinding" ? new Date(now + 60_000) : new Date(now - 1_000),
      resultJson: { stopReason: "cancelled", cancellation: { source: "operator", expected: true,
        initiator: { type: "user", userId: "board" }, reason: "Stopped", recordedAt: stopAt.toISOString() } } });
    // The terminal write's automatic disposition: an unknown-outcome hold on the stopped run.
    await db.insert(issueRecoveryActions).values({ companyId, sourceIssueId: issueId, kind: "active_run_watchdog",
      cause: "legacy_execution_requires_reconciliation", fingerprint: `legacy-execution:${runId}`, status: "active",
      ownerType: "board", nextAction: "Check the stopped run.", evidence: { runId } });
    await db.insert(issueComments).values({ id: commentId, companyId, issueId, authorType: "user",
      authorUserId: "board", body: "Second message", createdAt: new Date(now - 1_000) });
    return { companyId, agentId, issueId, runId, commentId };
  }

  async function admit(f: Awaited<ReturnType<typeof seed>>) {
    const reasons: string[] = [];
    const admitted = await admitExplicitNativeContinuation({ db, companyId: f.companyId, issueId: f.issueId,
      agentId: f.agentId, actorType: "user", actorId: "board", reason: "issue_commented", commentId: f.commentId,
      successorRunId: randomUUID(), dryRun: true, onBlocked: reason => { reasons.push(reason); } });
    return { admitted, reasons };
  }

  it("waits for the stopped run's controller instead of saying Retry can't continue", async () => {
    const f = await seed("unwinding");
    expect((await admit(f)).reasons).toEqual(["execution_settling"]);

    // The controller settles the never-dispatched preparation: the hold is a false positive and the message continues.
    const [run] = await db.select().from(heartbeatRuns).where(eq(heartbeatRuns.id, f.runId));
    expect(await settleCancelledLegacyPreparation(db, { run, providerDispatchStarted: false })).not.toBeNull();
    await db.update(heartbeatRuns).set({ executionStage: "settled", controllerLeaseExpiresAt: null })
      .where(eq(heartbeatRuns.id, f.runId));
    const after = await admit(f);
    expect(after.reasons).not.toContain("previous_execution_unverified");
    expect(after.reasons).not.toContain("execution_settling");
  });

  it("still says it can't confirm the stop once no controller owns the stopped run", async () => {
    const f = await seed("gone");
    expect((await admit(f)).reasons).toEqual(["previous_execution_unverified"]);
  });
});
