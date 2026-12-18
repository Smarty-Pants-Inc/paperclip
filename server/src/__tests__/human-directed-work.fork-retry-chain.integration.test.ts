// test-budget:allow-standalone-db: fork-only (paperclip#2012 follow-up); the suites that reach withHumanDirectedWork are upstream files that fork cases may not extend
// Fork-only: withHumanDirectedWork derives low-trust task authority from a human wake anywhere in the running
// run's retry ancestry. Over a 4-run chain, a cancelled or cross-agent or cross-task ancestor ends the walk.
import { randomUUID } from "node:crypto";
import { eq } from "drizzle-orm";
import { afterAll, beforeAll, describe, expect, it } from "vitest";
import { agentWakeupRequests, agents, companies, createDb, heartbeatRuns, issues } from "@paperclipai/db";
import { getEmbeddedPostgresTestSupport, startEmbeddedPostgresTestDatabase } from "./helpers/embedded-postgres.js";
import { withHumanDirectedWork } from "../services/human-directed-work.js";
import type { TrustPresetResolution } from "../services/trust-preset-resolver.js";

// runs[0] is running and retried runs[1], which retried runs[2], which retried runs[3].
const scenarios = [
  { name: "human wake on a middle ancestor", wakeOn: 2, directed: true },
  { name: "human wake on the last ancestor", wakeOn: 3, directed: true },
  { name: "human wake on the running run", wakeOn: 0, directed: true },
  { name: "cancelled middle ancestor before the wake", wakeOn: 2, cancelled: 1, directed: false },
  { name: "cross-agent middle ancestor before the wake", wakeOn: 2, otherAgent: 1, directed: false },
  { name: "cross-task middle ancestor before the wake", wakeOn: 2, otherTask: 1, directed: false },
  { name: "retry cycle back to the running run", wakeOn: 3, cycle: true, directed: true },
  { name: "no human wake", wakeOn: null, directed: false },
] as Array<{ name: string; wakeOn: number | null; cancelled?: number; otherAgent?: number; otherTask?: number; cycle?: boolean; directed: boolean }>;

const support = await getEmbeddedPostgresTestSupport();
(support.supported ? describe : describe.skip)("human-directed work over a retry chain", () => {
  let fixture: Awaited<ReturnType<typeof startEmbeddedPostgresTestDatabase>>;
  let db: ReturnType<typeof createDb>;
  beforeAll(async () => {
    fixture = await startEmbeddedPostgresTestDatabase("human-directed-retry-chain-");
    db = createDb(fixture.connectionString);
  }, 90_000);
  afterAll(async () => {
    await db?.$client.end({ timeout: 0 });
    await fixture?.cleanup();
  });

  it.each(scenarios)("$name", async (scenario) => {
    const [companyId, agentId, otherAgentId, issueId, otherIssueId] = Array.from({ length: 5 }, () => randomUUID());
    await db.insert(companies).values({ id: companyId, name: "Retry chain", issuePrefix: `R${companyId.slice(0, 6)}`.toUpperCase() });
    await db.insert(agents).values([{ id: agentId, companyId, name: "Reviewer" }, { id: otherAgentId, companyId, name: "Other" }]);
    await db.insert(issues).values([
      { id: issueId, companyId, title: "Directed task", assigneeAgentId: agentId },
      { id: otherIssueId, companyId, title: "Other task" },
    ]);
    const runs = Array.from({ length: 4 }, () => randomUUID());
    for (let index = runs.length - 1; index >= 0; index--) {
      await db.insert(heartbeatRuns).values({
        id: runs[index], companyId, agentId: scenario.otherAgent === index ? otherAgentId : agentId,
        status: index === 0 ? "running" : scenario.cancelled === index ? "cancelled" : "failed",
        retryOfRunId: runs[index + 1] ?? null,
        contextSnapshot: { issueId: scenario.otherTask === index ? otherIssueId : issueId },
      });
    }
    if (scenario.cycle) await db.update(heartbeatRuns).set({ retryOfRunId: runs[0] }).where(eq(heartbeatRuns.id, runs[3]));
    if (scenario.wakeOn !== null) {
      await db.insert(agentWakeupRequests).values({
        companyId, agentId, source: "on_demand", reason: "issue_commented", status: "completed",
        requestedByActorType: "user", requestedByActorId: "person-1", runId: runs[scenario.wakeOn],
        payload: { issueId, _paperclipWakeContext: { source: "issue.comment" } },
      });
    }
    const resolution = { kind: "low_trust_review", preset: {}, boundary: { companyId }, sourcePresets: {} } as unknown as TrustPresetResolution;
    const result = await withHumanDirectedWork(db, resolution, { companyId, agentId, runId: runs[0] });
    expect(result.kind === "low_trust_review" ? result.humanDirectedIssueId ?? null : result.kind)
      .toBe(scenario.directed ? issueId : null);
  });
});
