import { randomUUID } from "node:crypto";
import express from "express";
import request from "supertest";
import { expect, it } from "vitest";
import { authUsers } from "@paperclipai/db";
import { errorHandler } from "../middleware/error-handler.js";
import { companyRoutes } from "../routes/companies.js";
import { accessService } from "../services/access.js";
import { ensureHumanRoleDefaultGrants } from "../services/principal-access-compatibility.js";
import {
  describeEmbeddedPostgres,
  seedCompanyWithBoardAccess,
  useEmbeddedPostgres,
} from "./helpers/route-test-harness.js";

describeEmbeddedPostgres("company default responsible person membership (fork)", () => {
  const ctx = useEmbeddedPostgres("company-default-responsible-");

  function appFor(actor: Express.Request["actor"]) {
    const app = express();
    app.use(express.json());
    app.use((req, _res, next) => {
      req.actor = actor;
      next();
    });
    app.use("/api/companies", companyRoutes(ctx.db));
    app.use(errorHandler);
    return app;
  }

  it("accepts an active operator member and refuses a non-member or suspended member", async () => {
    const owner = await seedCompanyWithBoardAccess(ctx.db, "Default responsible membership");
    const operatorId = randomUUID();
    const nonMemberId = randomUUID();
    const suspendedId = randomUUID();
    const now = new Date();
    await ctx.db.insert(authUsers).values([
      { id: owner.userId, name: "Owner", email: `${owner.userId}@example.test`, createdAt: now, updatedAt: now },
      { id: operatorId, name: "Operator", email: `${operatorId}@example.test`, createdAt: now, updatedAt: now },
      { id: nonMemberId, name: "Non-member", email: `${nonMemberId}@example.test`, createdAt: now, updatedAt: now },
      { id: suspendedId, name: "Suspended", email: `${suspendedId}@example.test`, createdAt: now, updatedAt: now },
    ]);
    const access = accessService(ctx.db);
    await access.ensureMembership(owner.companyId, "user", operatorId, "operator", "active");
    await ensureHumanRoleDefaultGrants(ctx.db, {
      companyId: owner.companyId,
      principalId: operatorId,
      membershipRole: "operator",
      grantedByUserId: owner.userId,
    });
    await access.ensureMembership(owner.companyId, "user", suspendedId, "operator", "suspended");

    const app = appFor(owner.actor);

    const activeOperator = await request(app)
      .patch(`/api/companies/${owner.companyId}`)
      .send({ defaultResponsibleUserId: operatorId });
    expect(activeOperator.status, activeOperator.text).toBe(200);
    expect(activeOperator.body.defaultResponsibleUserId).toBe(operatorId);

    const nonMember = await request(app)
      .patch(`/api/companies/${owner.companyId}`)
      .send({ defaultResponsibleUserId: nonMemberId });
    expect(nonMember.status, nonMember.text).toBe(422);
    expect(nonMember.body.error).toContain("Default responsible person must be an active member of this company");

    const suspended = await request(app)
      .patch(`/api/companies/${owner.companyId}`)
      .send({ defaultResponsibleUserId: suspendedId });
    expect(suspended.status, suspended.text).toBe(422);
    expect(suspended.body.error).toContain("Default responsible person must be an active member of this company");

    const cleared = await request(app)
      .patch(`/api/companies/${owner.companyId}`)
      .send({ defaultResponsibleUserId: null });
    expect(cleared.status, cleared.text).toBe(200);
    expect(cleared.body.defaultResponsibleUserId).toBeNull();
  }, 90_000);
});
