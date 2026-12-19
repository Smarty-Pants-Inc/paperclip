import { randomUUID } from "node:crypto";
import { and, eq } from "drizzle-orm";
import { afterAll, beforeAll, describe, expect, it } from "vitest";
import { agents, companies, createDb, userCompanyPreferences } from "@paperclipai/db";
import { approvalService } from "../services/approvals.js";
import { runWithAttribution } from "../lib/request-attribution.js";
import { getEmbeddedPostgresTestSupport, startEmbeddedPostgresTestDatabase } from "./helpers/embedded-postgres.js";

// test-budget:allow-standalone-db: Preserve the O2 approval-service regression without the route suite's signed-in request context.
const support = await getEmbeddedPostgresTestSupport();
if (!support.supported) console.warn(`Approval hire primary tests unavailable: ${support.reason}`);

/** A hire made by an approval decision is never anyone's automatic main agent, whoever decides and wherever. */
(support.supported ? describe : describe.skip)("a hire created by an approval decision", () => {
  let db: ReturnType<typeof createDb>;
  let temp: Awaited<ReturnType<typeof startEmbeddedPostgresTestDatabase>>;
  beforeAll(async () => {
    temp = await startEmbeddedPostgresTestDatabase("paperclip-approval-hire-primary-");
    db = createDb(temp.connectionString);
  }, 60_000);
  afterAll(async () => { await temp?.cleanup(); });

  async function approvedHire(decide: (approve: () => Promise<unknown>) => Promise<unknown>) {
    const companyId = randomUUID();
    await db.insert(companies).values({ id: companyId, name: "Approval hire", issuePrefix: `A${companyId.slice(0, 7)}` });
    const svc = approvalService(db);
    const approval = await svc.create(companyId, {
      type: "hire_agent", requestedByAgentId: null, requestedByUserId: "requester-u", status: "pending",
      payload: { name: "Decided hire", role: "general", adapterType: "process", adapterConfig: {}, runtimeConfig: {}, budgetMonthlyCents: 0 },
      decisionNote: null, decidedByUserId: null, decidedAt: null,
    } as never);
    await decide(() => svc.approve(approval.id, "approver-u", "ok"));
    const made = await db.select().from(agents).where(and(eq(agents.companyId, companyId), eq(agents.name, "Decided hire")));
    expect(made).toHaveLength(1);
    const prefs = await db.select().from(userCompanyPreferences).where(eq(userCompanyPreferences.companyId, companyId));
    return prefs.filter(pref => pref.primaryAgentId !== null);
  }

  it("does not become the requester's main agent when a plugin or job approves it (no request)", async () => {
    expect(await approvedHire(approve => approve())).toEqual([]);
  });

  it("does not become the requester's main agent when the requester approves it themselves in a request", async () => {
    expect(await approvedHire(approve => runWithAttribution({ personUserId: "requester-u", instanceAdmin: false }, approve))).toEqual([]);
  });
});
