// Fork: compare the timer scan with the full per-agent invokability decision.
import { randomUUID } from "node:crypto";
import { agents, companies, createDb } from "@paperclipai/db";
import { eq } from "drizzle-orm";
import { expect, it, vi } from "vitest";
import { evaluateAgentInvokability, type AgentOrgRow } from "../services/agent-invokability.js";
import { createHeartbeatRunPreparation } from "../services/heartbeat/run-preparation.js";
import { createHeartbeatScheduling } from "../services/heartbeat/scheduling.js";
import { createHeartbeatTimerPolicy } from "../services/heartbeat/timer-policy.js";
import { issueService } from "../services/issues.js";
import { startEmbeddedPostgresTestDatabase } from "./helpers/embedded-postgres.js";
import { createHeartbeatQueueTestDependencies } from "./helpers/heartbeat-queue.js";

it("keeps timer selection and order across cycles, company boundaries and changes of manager status", async () => {
  const pg = await startEmbeddedPostgresTestDatabase("timer-org-");
  const db = createDb(pg.connectionString);
  try {
    const [a, b] = await db.insert(companies).values([
      { name: "First", issuePrefix: "ONE" }, { name: "Second", issuePrefix: "TWO" },
    ]).returning();
    const ids = Array.from({ length: 500 }, () => randomUUID());
    const parents = [null, 0, 1, 2, 3, 6, 5, 5, 8, 0, 9, 0];
    const statuses = ["idle", "paused", "idle", "terminated", "idle", "idle", "idle", "idle", "idle", "pending_approval"];
    await db.insert(agents).values(ids.map((id, i) => {
      const parent = i < parents.length ? parents[i] : i === 12 ? 1 : i - 1;
      return { id, companyId: i === 11 ? b.id : a.id, name: `agent-${i}`, status: statuses[i] ?? "idle",
        reportsTo: parent == null ? null : ids[parent], adapterType: "process",
        runtimeConfig: { heartbeat: { enabled: true, intervalSec: 600 } } };
    }));
    let scan: AgentOrgRow[] = [];
    const seen: string[] = [];
    const prep = createHeartbeatRunPreparation(db);
    const deps = createHeartbeatQueueTestDependencies(db);
    const scheduler = createHeartbeatScheduling(db, {
      getRun: deps.getRun, getAgent: deps.getAgent, getWorktreeExecutionCutoff: deps.getWorktreeExecutionCutoff,
      getSchedulingSuppression: deps.getSchedulingSuppression, toAgentOrgRow: prep.toAgentOrgRow,
      groupAgentOrgRowsByCompany: rows => { scan = rows; return prep.groupAgentOrgRowsByCompany(rows); },
      issuesSvc: issueService(db), scheduleBoundedRetryForRun: vi.fn(), enqueueWakeup: vi.fn(),
      parseHeartbeatPolicy: createHeartbeatTimerPolicy(db).parseHeartbeatPolicy,
      nextTimerHeartbeatAt: async agent => { seen.push(agent.id); return 123; }, claimDueTimerHeartbeat: vi.fn(),
    });
    for (const status of ["paused", "terminated", "active"]) {
      await db.update(agents).set({ status }).where(eq(agents.id, ids[1]!));
      seen.length = 0;
      const start = process.cpuUsage();
      expect(await scheduler.nextAgentTimerAt()).toBe(123);
      const { user, system } = process.cpuUsage(start);
      const groups = prep.groupAgentOrgRowsByCompany(scan);
      const expected = scan.filter(agent => evaluateAgentInvokability(agent, groups.get(agent.companyId)!).invokable);
      console.log("timer scan", status, seen.length, "CPU ms", (user + system) / 1000);
      expect(scan).toHaveLength(ids.length);
      expect(seen).toEqual(expected.map(agent => agent.id));
    }
  } finally { await db.$client.end({ timeout: 1 }); await pg.cleanup(); }
}, 90_000);
