// test-budget:allow-standalone-db: observe actual recovery statements and task locks in an isolated database.
import { randomUUID } from "node:crypto";
import { afterAll, beforeAll, expect, it } from "vitest";
import { agents, companies, createDb, EMBEDDED_POSTGRES_TEST_TIMEOUT_MS, heartbeatRuns, issues,
  issueThreadInteractions, startEmbeddedPostgresTestDatabase } from "@paperclipai/db";
import { repairLostNativeReviews } from "../services/recovery/pending-native-review-recovery.js";

const companyId = randomUUID(), agentId = randomUUID();
let postgres: Awaited<ReturnType<typeof startEmbeddedPostgresTestDatabase>>;
let db: ReturnType<typeof createDb>;
beforeAll(async () => {
  postgres = await startEmbeddedPostgresTestDatabase("stranded-reads-");
  db = createDb(postgres.connectionString);
  await db.insert(companies).values({ id: companyId, name: "Review", issuePrefix: "REV" });
  await db.insert(agents).values({ id: agentId, companyId, name: "Reviewer" });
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
