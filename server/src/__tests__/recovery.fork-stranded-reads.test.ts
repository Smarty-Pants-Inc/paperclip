// test-budget:allow-standalone-db: observe actual recovery statements and task locks in an isolated database.
import { randomUUID } from "node:crypto";
import { afterAll, beforeAll, expect, it } from "vitest";
import { agents, agentTaskSessions, companies, createDb, EMBEDDED_POSTGRES_TEST_TIMEOUT_MS, heartbeatRuns, issues,
  issueThreadInteractions, startEmbeddedPostgresTestDatabase } from "@paperclipai/db";
import { heartbeatService } from "../services/heartbeat.js";
import { repairLostNativeReviews } from "../services/recovery/pending-native-review-recovery.js";

const companyId = randomUUID(), agentId = randomUUID();
let postgres: Awaited<ReturnType<typeof startEmbeddedPostgresTestDatabase>>;
let db: ReturnType<typeof createDb>;
beforeAll(async () => {
  postgres = await startEmbeddedPostgresTestDatabase("stranded-reads-");
  db = createDb(postgres.connectionString);
  await db.insert(companies).values({ id: companyId, name: "Review", issuePrefix: "REV" });
  await db.insert(agents).values({ id: agentId, companyId, name: "Reviewer", status: "active" });
}, EMBEDDED_POSTGRES_TEST_TIMEOUT_MS);

afterAll(async () => {
  await db?.$client.end();
  await postgres?.cleanup();
});

it("leaves a live or completed review without reading reviewer history, but still finds unbound evidence", async () => {
  const calls: number[] = [];
  for (const status of ["queued", "running", "scheduled_retry", "succeeded", "failed"]) {
    const issueId = randomUUID(), card = randomUUID();
    await db.insert(issues).values({ id: issueId, companyId, title: "Submission", status: "in_review" });
    await db.insert(issueThreadInteractions).values({ id: card, companyId, issueId, kind: "request_confirmation",
      addresseeAgentId: agentId, effectiveResolverPolicy: "anyone", resolverPolicyProvenance: "explicit",
      payload: { version: 1, prompt: "Review", target: { type: "custom", key: "native_completion_review" } } });
    await db.insert(heartbeatRuns).values([
      { companyId, agentId, status, contextSnapshot: { issueId, nativeReviewInteractionId: card } },
      { companyId, agentId, status: "succeeded", contextSnapshot: { issueId, nativeReviewInteractionId: randomUUID() } },
      { companyId, agentId, status: "succeeded", contextSnapshot: { nativeReviewInteractionId: card } },
    ]);
    const queries: string[] = [];
    db.$client.options.debug = (_, sql) => queries.push(sql);
    expect(await repairLostNativeReviews(db, { companyId, issueId })).toEqual({ repaired: 0 });
    // Even the failed turn has a successful sibling without an issue key. Never enter repair.
    expect(queries.some(query => query.includes("for update"))).toBe(false);
    calls.push(queries.filter(query => query.includes('from "heartbeat_runs"') && query.includes('"result_json"')).length);
  }
  expect(calls).toEqual([0, 0, 0, 0, 1]);
});

it("finds shutdown retries with the task read, including missing and conflicting typed task bindings", async () => {
  const ids = [randomUUID(), randomUUID(), randomUUID()];
  await db.insert(issues).values(ids.map(id => ({ id, companyId, title: "Retry", status: "in_progress", assigneeAgentId: agentId })));
  await db.insert(agentTaskSessions).values(ids.map(taskKey => ({ companyId, agentId, taskKey, adapterType: "paperclip_runner", goalStatus: "active" })));
  const until = new Date(Date.now() + 60_000);
  await db.insert(heartbeatRuns).values(ids.slice(0, 2).map((id, index) => ({
    companyId, agentId, issueId: index ? ids[2] : null, runtimeMode: "legacy", status: "interrupted",
    controllerBootId: randomUUID(), controllerLeaseExpiresAt: until, errorCode: "server_shutdown_interrupted",
    resultJson: { executionRecovery: { kind: "bootstrap", providerWorkStarted: false } },
    contextSnapshot: { issueId: id, explicitUserContinuation: {} },
  })));
  const heartbeat = heartbeatService(db);
  const queries: string[] = [];
  db.$client.options.debug = (_, query) => queries.push(query);
  const deadlines: number[] = [];
  for (const issueId of ids) {
    await heartbeat.reconcileStrandedAssignedIssues({ companyId, issueId, onDeferredDeadline: at => deadlines.push(at) });
  }
  expect(deadlines).toEqual([until.getTime(), until.getTime()]);
  const checks = queries.filter(query => query.includes("{executionRecovery,providerWorkStarted}"));
  expect(checks).toHaveLength(3);
  expect(checks.filter(query => !query.includes('from "issues"'))).toHaveLength(0);
});
