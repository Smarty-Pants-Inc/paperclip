import { randomUUID } from "node:crypto";
import { and, eq } from "drizzle-orm";
import request from "supertest";
import { describe, expect, it } from "vitest";
import { activityLog, agents, approvals, budgetIncidents, budgetPolicies } from "@paperclipai/db";
import { flushBudgetEvaluationWork } from "../services/budgets.js";
import { approvalRoutes } from "../routes/approvals.js";
import { attentionRoutes } from "../routes/attention.js";
import { costRoutes } from "../routes/costs.js";
import { routeApp, seedCompanyWithBoardAccess, useEmbeddedPostgres } from "./helpers/route-test-harness.js";

/**
 * A budget hard stop creates a `budget_override_required` approval beside its incident.
 * The approval card's own buttons resolve it through the budget incident route. The
 * generic approval approve/reject routes must not change only the approval's status
 * while the incident stays open and the limit stays unchanged.
 */
describe("budget override approvals through the generic approval routes", () => {
  const pg = useEmbeddedPostgres("budget-override-approval-route-");
  const LIMIT_CENTS = 100;
  const OBSERVED_CENTS = 150;
  const RAISED_CENTS = 250;

  const api = (actor: Parameters<typeof routeApp>[1]) =>
    request(routeApp(pg.db, actor, costRoutes, approvalRoutes, attentionRoutes));

  async function hardStopFixture() {
    const seeded = await seedCompanyWithBoardAccess(pg.db, "Budget override route");
    const agentId = randomUUID();
    await pg.db.insert(agents).values({
      id: agentId,
      companyId: seeded.companyId,
      name: "Budgeted agent",
      role: "engineer",
      status: "idle",
      adapterType: "process",
      adapterConfig: {},
      runtimeConfig: {},
    });

    const app = api(seeded.actor);
    await app
      .post(`/api/companies/${seeded.companyId}/budgets/policies`)
      .send({
        scopeType: "agent",
        scopeId: agentId,
        metric: "billed_cents",
        windowKind: "calendar_month_utc",
        amount: LIMIT_CENTS,
        warnPercent: 80,
        hardStopEnabled: true,
        notifyEnabled: true,
        isActive: true,
      })
      .expect(200);
    await app
      .post(`/api/companies/${seeded.companyId}/cost-events`)
      .send({
        agentId,
        provider: "openai",
        biller: "openai",
        billingType: "metered_api",
        model: "budget-route-fixture",
        inputTokens: 100,
        outputTokens: 50,
        costCents: OBSERVED_CENTS,
        occurredAt: new Date().toISOString(),
      })
      .expect(201);

    await flushBudgetEvaluationWork(pg.db, { companyId: seeded.companyId });

    const incident = await pg.db
      .select()
      .from(budgetIncidents)
      .where(and(eq(budgetIncidents.companyId, seeded.companyId), eq(budgetIncidents.thresholdType, "hard")))
      .then((rows) => rows[0]!);
    expect(incident, "the hard budget stop created its incident").toMatchObject({
      status: "open",
      amountLimit: LIMIT_CENTS,
      approvalId: expect.any(String),
    });
    const approval = await pg.db
      .select()
      .from(approvals)
      .where(eq(approvals.id, incident.approvalId!))
      .then((rows) => rows[0]!);
    expect(approval, "the hard budget stop created its override approval").toMatchObject({
      type: "budget_override_required",
      status: "pending",
    });
    const policy = await pg.db
      .select()
      .from(budgetPolicies)
      .where(eq(budgetPolicies.id, incident.policyId))
      .then((rows) => rows[0]!);
    expect(policy.amount, "the policy starts at its hard limit").toBe(LIMIT_CENTS);

    return { ...seeded, agentId, app, incident, approval, policy };
  }

  async function approvalState(approvalId: string, incidentId: string, policyId: string) {
    const [approval] = await pg.db.select().from(approvals).where(eq(approvals.id, approvalId));
    const [incident] = await pg.db.select().from(budgetIncidents).where(eq(budgetIncidents.id, incidentId));
    const [policy] = await pg.db.select().from(budgetPolicies).where(eq(budgetPolicies.id, policyId));
    return { approval, incident, policy };
  }

  async function historyFor(app: ReturnType<typeof api>, companyId: string, sourceId: string) {
    const response = await app
      .get(`/api/companies/${companyId}/attention/history?scope=all&limit=100`)
      .expect(200);
    return (response.body.items as Array<{
      sourceId: string;
      sourceKind: string;
      label: string;
      action: { outcome: string; detail: string | null } | null;
    }>).filter((item) => item.sourceId === sourceId);
  }

  it("approving a budget-override approval raises the limit and settles the incident, or is refused and points to the resolve route", async () => {
    const f = await hardStopFixture();
    const response = await f.app
      .post(`/api/approvals/${f.approval.id}/approve`)
      .send({ decisionNote: "Raise the limit" });
    const state = await approvalState(f.approval.id, f.incident.id, f.policy.id);

    if (response.status === 200) {
      expect.soft(state.incident?.status, "the incident is resolved").toBe("resolved");
      expect.soft(state.approval?.status, "the approval is approved").toBe("approved");
      expect.soft(state.policy?.amount, "the limit is raised above observed spend").toBeGreaterThan(OBSERVED_CENTS);
      expect.soft(await historyFor(f.app, f.companyId, f.approval.id), "history reports the raise").toEqual([
        expect.objectContaining({ action: { outcome: "limit_raised", detail: null } }),
      ]);
    } else {
      expect(response.status, JSON.stringify(response.body)).toBe(409);
      expect(String(response.body.error ?? ""), "the refusal names the budget incident resolve route").toMatch(
        new RegExp(`/companies/${f.companyId}/budget-incidents/${f.incident.id}/resolve`),
      );
      expect.soft(state.incident?.status, "the incident stays open").toBe("open");
      expect.soft(state.approval?.status, "the approval stays pending").toBe("pending");
      expect.soft(state.policy?.amount, "the limit stays unchanged").toBe(LIMIT_CENTS);
      expect.soft(await historyFor(f.app, f.companyId, f.approval.id), "history does not claim the limit was raised").toEqual([]);
    }
  });

  it("rejecting a budget-override approval dismisses the incident and keeps it paused, or is refused and points to the resolve route", async () => {
    const f = await hardStopFixture();
    const response = await f.app
      .post(`/api/approvals/${f.approval.id}/reject`)
      .send({ decisionNote: "Keep paused" });
    const state = await approvalState(f.approval.id, f.incident.id, f.policy.id);

    if (response.status === 200) {
      expect.soft(state.incident?.status, "the incident is dismissed").toBe("dismissed");
      expect.soft(state.approval?.status, "the approval is rejected").toBe("rejected");
      expect.soft(state.policy?.amount, "the limit stays unchanged").toBe(LIMIT_CENTS);
      expect.soft(await historyFor(f.app, f.companyId, f.approval.id), "history reports kept paused").toEqual([
        expect.objectContaining({ action: { outcome: "kept_paused", detail: null } }),
      ]);
    } else {
      expect(response.status, JSON.stringify(response.body)).toBe(409);
      expect(String(response.body.error ?? ""), "the refusal names the budget incident resolve route").toMatch(
        new RegExp(`/companies/${f.companyId}/budget-incidents/${f.incident.id}/resolve`),
      );
      expect.soft(state.incident?.status, "the incident stays open").toBe("open");
      expect.soft(state.approval?.status, "the approval stays pending").toBe("pending");
      expect.soft(state.policy?.amount, "the limit stays unchanged").toBe(LIMIT_CENTS);
      expect.soft(await historyFor(f.app, f.companyId, f.approval.id), "history does not claim it was kept paused").toEqual([]);
    }
  });

  it("control: the resolve route still raises the limit and settles the incident", async () => {
    const f = await hardStopFixture();
    const response = await f.app
      .post(`/api/companies/${f.companyId}/budget-incidents/${f.incident.id}/resolve`)
      .send({ action: "raise_budget_and_resume", amount: RAISED_CENTS, decisionNote: "Raise limit" })
      .expect(200);
    expect(response.body).toMatchObject({
      id: f.incident.id,
      status: "resolved",
      approvalId: f.approval.id,
      approvalStatus: "approved",
    });
    const state = await approvalState(f.approval.id, f.incident.id, f.policy.id);
    expect(state.incident?.status).toBe("resolved");
    expect(state.approval?.status).toBe("approved");
    expect(state.policy?.amount).toBe(RAISED_CENTS);
    const [activity] = await pg.db
      .select()
      .from(activityLog)
      .where(and(eq(activityLog.companyId, f.companyId), eq(activityLog.action, "budget.incident_resolved")));
    expect(activity?.entityId).toBe(f.incident.id);
    expect(activity?.details).toMatchObject({ action: "raise_budget_and_resume", amount: RAISED_CENTS });
    expect(await historyFor(f.app, f.companyId, f.approval.id)).toEqual([
      expect.objectContaining({ action: { outcome: "limit_raised", detail: null } }),
    ]);
  });

  it("control: the resolve route still keeps the budget paused and dismisses the incident", async () => {
    const f = await hardStopFixture();
    const response = await f.app
      .post(`/api/companies/${f.companyId}/budget-incidents/${f.incident.id}/resolve`)
      .send({ action: "keep_paused", decisionNote: "Keep paused" })
      .expect(200);
    expect(response.body).toMatchObject({
      id: f.incident.id,
      status: "dismissed",
      approvalId: f.approval.id,
      approvalStatus: "rejected",
    });
    const state = await approvalState(f.approval.id, f.incident.id, f.policy.id);
    expect(state.incident?.status).toBe("dismissed");
    expect(state.approval?.status).toBe("rejected");
    expect(state.policy?.amount).toBe(LIMIT_CENTS);
    const [activity] = await pg.db
      .select()
      .from(activityLog)
      .where(and(eq(activityLog.companyId, f.companyId), eq(activityLog.action, "budget.incident_resolved")));
    expect(activity?.entityId).toBe(f.incident.id);
    expect(activity?.details).toMatchObject({ action: "keep_paused" });
    expect(await historyFor(f.app, f.companyId, f.approval.id)).toEqual([
      expect.objectContaining({ action: { outcome: "kept_paused", detail: null } }),
    ]);
  });

  it("control: approving a hire_agent approval still hires the agent", async () => {
    const seeded = await seedCompanyWithBoardAccess(pg.db, "Hire approval route");
    const [hire] = await pg.db
      .insert(approvals)
      .values({
        companyId: seeded.companyId,
        type: "hire_agent",
        status: "pending",
        requestedByUserId: seeded.userId,
        payload: {
          name: "Control hire",
          role: "general",
          adapterType: "process",
          adapterConfig: {},
          runtimeConfig: {},
          budgetMonthlyCents: 0,
        },
      })
      .returning();
    const app = api(seeded.actor);
    const response = await app
      .post(`/api/approvals/${hire!.id}/approve`)
      .send({ decisionNote: "Welcome aboard" })
      .expect(200);
    expect(response.body).toMatchObject({ id: hire!.id, type: "hire_agent", status: "approved" });
    const [saved] = await pg.db.select().from(approvals).where(eq(approvals.id, hire!.id));
    expect(saved?.status).toBe("approved");
    const hired = await pg.db
      .select()
      .from(agents)
      .where(and(eq(agents.companyId, seeded.companyId), eq(agents.name, "Control hire")));
    expect(hired).toHaveLength(1);
  });
});
