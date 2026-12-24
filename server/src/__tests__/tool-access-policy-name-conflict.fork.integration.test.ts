// Fork-only integration test: creating a tool-access policy with a name that
// already exists in the company is a conflict, not an internal error.
//
// Real PostgreSQL, the real Express route, the real error handler. No mocks.
import request from "supertest";
import { afterEach, expect, it } from "vitest";
import { activityLog, toolPolicies } from "@paperclipai/db";
import { toolAccessRoutes } from "../routes/tool-access.js";
import {
  describeEmbeddedPostgres,
  resetCompanyIssueFixtures,
  routeApp,
  seedCompanyWithBoardAccess,
  useEmbeddedPostgres,
} from "./helpers/route-test-harness.js";

describeEmbeddedPostgres("tool-access policy create name conflict (fork)", () => {
  const ctx = useEmbeddedPostgres("tool-access-policy-name-conflict-");

  afterEach(async () => {
    await ctx.db.delete(activityLog);
    await ctx.db.delete(toolPolicies);
    await resetCompanyIssueFixtures(ctx.db);
  });

  async function policyApp() {
    const company = await seedCompanyWithBoardAccess(ctx.db, "Policy name conflict");
    const app = routeApp(ctx.db, company.actor, toolAccessRoutes);
    return { ...company, app };
  }

  const createPolicy = (app: ReturnType<typeof routeApp>, companyId: string, body: object) =>
    request(app).post(`/api/companies/${companyId}/tools/policies`).send(body);

  it("returns 409 with a typed conflict code when a policy name already exists", async () => {
    const { companyId, app } = await policyApp();
    const first = await createPolicy(app, companyId, {
      name: "Duplicate policy",
      policyType: "allow",
      selectors: {},
    });
    expect(first.status, JSON.stringify(first.body)).toBe(201);

    const duplicate = await createPolicy(app, companyId, {
      name: "Duplicate policy",
      policyType: "block",
      selectors: {},
    });
    expect(duplicate.status, JSON.stringify(duplicate.body)).toBe(409);
    expect(duplicate.body).toMatchObject({
      code: "tool_access_policy_name_conflict",
    });
    expect(duplicate.body.error).toMatch(/policy.*name.*already exists/i);
    expect(await ctx.db.select().from(toolPolicies)).toHaveLength(1);
  });

  it("creates a differently named policy and refuses a disabled policy's name too", async () => {
    const { companyId, app } = await policyApp();

    const different = await createPolicy(app, companyId, {
      name: "Different policy",
      policyType: "allow",
      selectors: {},
    });
    expect(different.status, JSON.stringify(different.body)).toBe(201);

    // The unique index is on (company_id, name) with no enabled filter, so a
    // disabled policy reserves its name just as an enabled one does.
    const disabled = await createPolicy(app, companyId, {
      name: "Disabled policy",
      policyType: "allow",
      enabled: false,
      selectors: {},
    });
    expect(disabled.status, JSON.stringify(disabled.body)).toBe(201);

    const reusedDisabledName = await createPolicy(app, companyId, {
      name: "Disabled policy",
      policyType: "allow",
      enabled: false,
      selectors: {},
    });
    expect(reusedDisabledName.status, JSON.stringify(reusedDisabledName.body)).toBe(409);
    expect(reusedDisabledName.body).toMatchObject({
      code: "tool_access_policy_name_conflict",
    });

    const rows = await ctx.db.select().from(toolPolicies);
    expect(rows.map((row) => row.name).sort()).toEqual(["Different policy", "Disabled policy"]);
  });
});
