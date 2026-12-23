import { randomUUID } from "node:crypto";
import { and, eq } from "drizzle-orm";
import { afterAll, beforeAll, describe, expect, it } from "vitest";
import { agents, budgetPolicies, companies, createDb, type Db } from "@paperclipai/db";
import { budgetService } from "../services/budgets.js";
import { EMBEDDED_POSTGRES_TEST_TIMEOUT_MS, getEmbeddedPostgresTestSupport, startEmbeddedPostgresTestDatabase } from "./helpers/embedded-postgres.js";

/** Fork: several budget changes of one company at once. Each used to begin again whenever another one had committed, and one was refused
 * after eight tries, on a busy machine with nine at once. */
const support = await getEmbeddedPostgresTestSupport();
(support.supported ? describe : describe.skip)("budget changes of one company at once", () => {
  let temp: Awaited<ReturnType<typeof startEmbeddedPostgresTestDatabase>>;
  let db: Db;
  beforeAll(async () => {
    temp = await startEmbeddedPostgresTestDatabase("paperclip-budget-turns-");
    db = createDb(temp.connectionString);
  }, EMBEDDED_POSTGRES_TEST_TIMEOUT_MS);
  afterAll(async () => {
    await (db as ReturnType<typeof createDb> | undefined)?.$client.end({ timeout: 1 });
    await temp?.cleanup();
  });

  async function company(workers: number) {
    const companyId = randomUUID();
    await db.insert(companies).values({ id: companyId, name: "Budget turns", issuePrefix: `B${companyId.replaceAll("-", "").slice(0, 7)}` });
    const agentIds = Array.from({ length: workers }, () => randomUUID());
    await db.insert(agents).values(agentIds.map((id, index) => ({ id, companyId, name: `Worker ${index}`, role: "engineer", status: "active" as const, adapterType: "process" })));
    await budgetService(db).upsertPolicy(companyId, { scopeType: "company", scopeId: companyId, amount: 1000 }, null);
    return { companyId, agentIds };
  }
  /** The service, and how many transactions it began. */
  function counted() {
    let begun = 0;
    const watched = new Proxy(db, { get: (target, key) => {
      const value = Reflect.get(target, key) as unknown;
      if (typeof value !== "function") return value;
      if (key !== "transaction") return value.bind(target);
      return (...args: unknown[]) => { begun++; return value.apply(target, args); };
    } });
    return { budgets: budgetService(watched), begun: () => begun };
  }

  it("saves each of them the first time", async () => {
    const { companyId, agentIds } = await company(24), { budgets, begun } = counted();
    const results = await Promise.allSettled(agentIds.map((agentId, index) => budgets.upsertPolicy(companyId, { scopeType: "agent", scopeId: agentId, amount: 100 + index }, null)));
    expect(results.filter(result => result.status === "rejected")).toEqual([]);
    const saved = await db.select().from(budgetPolicies).where(eq(budgetPolicies.companyId, companyId));
    expect(agentIds.map(id => saved.find(policy => policy.scopeId === id)?.amount)).toEqual(agentIds.map((_, index) => 100 + index));
    expect(begun(), "none of them began again").toBe(agentIds.length);
  }, 60_000);

  it("lets the last of three changes of one limit stand", async () => {
    const { companyId, agentIds } = await company(1), { budgets, begun } = counted();
    const [agentId] = agentIds, amounts = [100, 300, 200];
    const saved = await Promise.all(amounts.map(amount => budgets.upsertPolicy(companyId, { scopeType: "agent", scopeId: agentId!, amount }, null)));
    // Each answer tells its own change, and none of them began again.
    expect(saved.map(policy => policy.amount)).toEqual(amounts);
    expect(begun()).toBe(amounts.length);
    const policies = await db.select({ amount: budgetPolicies.amount }).from(budgetPolicies)
      .where(and(eq(budgetPolicies.companyId, companyId), eq(budgetPolicies.scopeId, agentId!)));
    expect(policies).toEqual([{ amount: 200 }]);
    const [agent] = await db.select({ amount: agents.budgetMonthlyCents }).from(agents).where(and(eq(agents.companyId, companyId), eq(agents.id, agentId!)));
    expect(agent).toEqual({ amount: 200 });
  }, 60_000);

  it("goes on after a refused change", async () => {
    const { companyId, agentIds } = await company(2), { budgets } = counted();
    const results = await Promise.allSettled([
      budgets.upsertPolicy(companyId, { scopeType: "agent", scopeId: agentIds[0]! }, null), // no amount
      budgets.upsertPolicy(companyId, { scopeType: "agent", scopeId: agentIds[1]!, amount: 5 }, null),
    ]);
    expect(results.map(result => result.status)).toEqual(["rejected", "fulfilled"]);
  }, 60_000);

  it("does not keep another company waiting", async () => {
    const slow = await company(1), other = await company(1), { budgets } = counted();
    let waiting: Promise<unknown> | undefined;
    await db.transaction(async tx => {
      await tx.select().from(budgetPolicies).where(eq(budgetPolicies.companyId, slow.companyId)).for("update");
      waiting = budgets.upsertPolicy(slow.companyId, { scopeType: "agent", scopeId: slow.agentIds[0]!, amount: 5 }, null);
      await budgets.upsertPolicy(other.companyId, { scopeType: "agent", scopeId: other.agentIds[0]!, amount: 5 }, null);
      expect(await db.select().from(budgetPolicies).where(and(eq(budgetPolicies.companyId, slow.companyId), eq(budgetPolicies.scopeId, slow.agentIds[0]!)))).toEqual([]);
    });
    await waiting;
    expect(await db.select().from(budgetPolicies).where(and(eq(budgetPolicies.companyId, slow.companyId), eq(budgetPolicies.scopeId, slow.agentIds[0]!)))).toHaveLength(1);
  }, 60_000);
});
