import { randomUUID } from "node:crypto";
import { afterAll, beforeAll, expect, it } from "vitest";
import { agents, agentWakeupRequests, companies, createDb, heartbeatRunEvents, heartbeatRuns, issues } from "@paperclipai/db";
import { hasPendingNativeChildCompletion, recordChildTaskRead } from "../services/native-runtime/native-child-completion-delivery.js";
import { startRecoveryPostgres } from "./helpers/recovery-postgres-fixture.js";

// A turn on a parent task reads its child tasks. If it sees one finished, the child's own report needn't start another turn. That counts only
// while the turn can still do something with it: a call that comes back after the turn has given its result, or has ended, takes nothing away.
let pg: Awaited<ReturnType<typeof startRecoveryPostgres>>, db: ReturnType<typeof createDb>;
beforeAll(async () => { pg = await startRecoveryPostgres("child-read-"); db = createDb(pg.connectionString, { maxConnections: 4 }); }, 180_000);
afterAll(async () => { await db?.$client.end(); await pg?.cleanup(); });

it.each([["while the turn works", false], ["after the turn has given its result", true], ["after the turn has ended", true]] as const)("a finished child read %s", async (when, pending) => {
  const companyId = randomUUID(), agentId = randomUUID(), parent = randomUUID(), child = randomUUID(), runId = randomUUID(), decision = randomUUID(), ended = when.endsWith("ended");
  await db.insert(companies).values({ id: companyId, name: "Reports", issuePrefix: `C${companyId.replaceAll("-", "").slice(0, 8)}` });
  await db.insert(agents).values({ id: agentId, companyId, name: "Lead", role: "engineer", status: "running", adapterType: "paperclip_runner" });
  await db.insert(issues).values([{ id: parent, companyId, title: "The whole report", status: "in_progress", assigneeAgentId: agentId }]);
  await db.insert(issues).values([{ id: child, companyId, parentId: parent, title: "Its table", status: "done" }]);
  await db.insert(heartbeatRuns).values({ id: runId, companyId, agentId, issueId: parent, nativeIssueId: parent, runtimeMode: "native", status: ended ? "succeeded" : "running", nextEventSeq: 2, startedAt: new Date(Date.now() - 600_000), finishedAt: ended ? new Date() : null, contextSnapshot: { issueId: parent } });
  if (when.endsWith("result")) await db.insert(heartbeatRunEvents).values({ companyId, runId, agentId, seq: 1, eventType: "run.result.accepted", sourceEventId: "result", payload: {} });
  // The child's report, saved for the parent's next turn.
  await db.insert(agentWakeupRequests).values({ companyId, agentId, source: "automation", reason: "issue_children_completed", status: "deferred_issue_execution", requestedByActorType: "system", requestedByActorId: "native-status-committer",
    payload: { issueId: parent, completedChildIssueId: child, _paperclipWakeContext: { issueId: parent, completedChildIssueId: child, nativeChildCompletionDecisionId: decision } } });
  const owed = () => hasPendingNativeChildCompletion(db, { companyId, issueId: parent, agentId, runId, sourceIntentId: null });
  expect(await owed()).toBe(true);
  await recordChildTaskRead(db, { companyId, agentId, runId, parentIssueId: parent, children: [{ id: child, parentId: parent, status: "done", updatedAt: new Date(Date.now() + 1_000), lastStatusDecisionId: decision }] });
  expect(await owed()).toBe(pending);
});
