import { createHash, randomUUID } from "node:crypto";
import express from "express";
import request from "supertest";
import { and, eq } from "drizzle-orm";
import {
  agentApiKeys,
  agents,
  authUsers,
  heartbeatRuns,
  issueComments,
  issues,
  principalPermissionGrants,
  projects,
} from "@paperclipai/db";
import { LOW_TRUST_REVIEW_PRESET } from "@paperclipai/shared";
import { expect, it } from "vitest";
import { actorMiddleware } from "../middleware/auth.js";
import { errorHandler } from "../middleware/index.js";
import { agentRoutes } from "../routes/agents.js";
import { issueRoutes } from "../routes/issues.js";
import {
  describeEmbeddedPostgres,
  seedCompanyWithBoardAccess,
  useEmbeddedPostgres,
} from "./helpers/route-test-harness.js";

type Db = Parameters<typeof agentRoutes>[0];

function appWithActor(db: Db, actor: Express.Request["actor"]) {
  const app = express();
  app.use(express.json());
  app.use((req, _res, next) => {
    req.actor = actor;
    next();
  });
  app.use("/api", agentRoutes(db, {} as never));
  app.use("/api", issueRoutes(db, {} as any));
  app.use(errorHandler);
  return app;
}

function appWithAgentAuthentication(db: Db) {
  const app = express();
  app.use(express.json());
  app.use(actorMiddleware(db, { deploymentMode: "authenticated" }));
  app.use("/api", agentRoutes(db, {} as never));
  app.use("/api", issueRoutes(db, {} as any));
  app.use(errorHandler);
  return app;
}

async function seedFixture(db: Db) {
  const nonce = randomUUID().slice(0, 8);
  const company = await seedCompanyWithBoardAccess(db, `Low-trust promotion ${nonce}`);
  await db.insert(authUsers).values({
    id: company.userId,
    name: "Board Owner",
    email: `${company.userId}@fixture.invalid`,
    emailVerified: true,
    createdAt: new Date(),
    updatedAt: new Date(),
  });

  const boardApp = appWithActor(db, company.actor as Express.Request["actor"]);
  const hireResponse = await request(boardApp)
    .post(`/api/companies/${company.companyId}/agent-hires`)
    .send({ name: `Standard Peer ${nonce}`, role: "engineer", adapterType: "process" });
  expect(hireResponse.status, JSON.stringify(hireResponse.body)).toBe(201);
  const standardAgentId = hireResponse.body.agent.id as string;

  const standardGrants = await db
    .select({ permissionKey: principalPermissionGrants.permissionKey })
    .from(principalPermissionGrants)
    .where(
      and(
        eq(principalPermissionGrants.companyId, company.companyId),
        eq(principalPermissionGrants.principalType, "agent"),
        eq(principalPermissionGrants.principalId, standardAgentId),
      ),
    );
  expect(standardGrants.map((grant) => grant.permissionKey)).toContain(
    "tasks:manage_active_checkouts",
  );

  const standardKey = `pcp_${randomUUID()}`;
  await db.insert(agentApiKeys).values({
    companyId: company.companyId,
    agentId: standardAgentId,
    name: "Standard peer key",
    responsibleUserId: company.userId,
    scopeConfig: { kind: "standard" },
    keyHash: createHash("sha256").update(standardKey).digest("hex"),
  });

  const [project] = await db
    .insert(projects)
    .values({
      companyId: company.companyId,
      name: `Review project ${nonce}`,
      status: "in_progress",
    })
    .returning();

  const lowTrustAgentId = randomUUID();
  const taskId = randomUUID();
  const trustBoundary = {
    mode: LOW_TRUST_REVIEW_PRESET,
    companyId: company.companyId,
    projectIds: [project!.id],
    issueIds: [taskId],
  };

  await db.insert(agents).values({
    id: lowTrustAgentId,
    companyId: company.companyId,
    name: `Low Trust Author ${nonce}`,
    role: "engineer",
    adapterType: "process",
    adapterConfig: {},
    runtimeConfig: {},
    permissions: {
      trustPreset: LOW_TRUST_REVIEW_PRESET,
      authorizationPolicy: { trustBoundary },
    },
  });

  await db.insert(issues).values({
    id: taskId,
    companyId: company.companyId,
    projectId: project!.id,
    title: `Quarantined task ${nonce}`,
    status: "in_progress",
    priority: "medium",
    assigneeAgentId: lowTrustAgentId,
    responsibleUserId: company.userId,
  });

  const [lowTrustRun] = await db
    .insert(heartbeatRuns)
    .values({
      companyId: company.companyId,
      agentId: lowTrustAgentId,
      status: "running",
      contextSnapshot: { issueId: taskId },
    })
    .returning();
  await db
    .update(issues)
    .set({
      checkoutRunId: lowTrustRun!.id,
      executionRunId: lowTrustRun!.id,
    })
    .where(eq(issues.id, taskId));

  return {
    company,
    boardApp,
    lowTrustApp: appWithActor(db, {
      type: "agent",
      agentId: lowTrustAgentId,
      companyId: company.companyId,
      runId: lowTrustRun!.id,
      source: "agent_jwt",
    }),
    standardKeyApp: appWithAgentAuthentication(db),
    standardAgentId,
    standardKey,
    lowTrustAgentId,
    lowTrustRunId: lowTrustRun!.id,
    taskId,
  };
}

type Fixture = Awaited<ReturnType<typeof seedFixture>>;

async function seedQuarantinedComment(db: Db, fixture: Fixture) {
  const [comment] = await db
    .insert(issueComments)
    .values({
      companyId: fixture.company.companyId,
      issueId: fixture.taskId,
      authorAgentId: fixture.lowTrustAgentId,
      authorType: "agent",
      body: "Quarantined low-trust output that must not be promoted by a peer.",
      sourceTrust: {
        preset: LOW_TRUST_REVIEW_PRESET,
        disposition: "quarantined",
        sourceIssueId: fixture.taskId,
        sourceRunId: fixture.lowTrustRunId,
        sourceAgentId: fixture.lowTrustAgentId,
      },
    })
    .returning();
  return comment!;
}

function promotionBody(commentId: string) {
  return {
    sourceArtifactKind: "comment" as const,
    sourceArtifactId: commentId,
    title: "Sanitized promotion candidate",
    summary: "Sanitized summary for review.",
  };
}

function promotionPath(taskId: string) {
  return `/api/issues/${taskId}/low-trust/promotions`;
}

function standardKeyHeaders(fixture: Fixture) {
  return { Authorization: `Bearer ${fixture.standardKey}` };
}

describeEmbeddedPostgres(
  "a standard agent's new-agent default grants cannot promote quarantined low-trust output on a task it does not own",
  () => {
    const ctx = useEmbeddedPostgres("low-trust-promotion-default-grant");

    it("CONTROL: the board promotes the low-trust comment", async () => {
      const fixture = await seedFixture(ctx.db);
      const comment = await seedQuarantinedComment(ctx.db, fixture);

      const response = await request(fixture.boardApp)
        .post(promotionPath(fixture.taskId))
        .send(promotionBody(comment.id));

      expect(response.status, JSON.stringify(response.body)).toBe(201);
      expect(response.body.sourceTrust).toMatchObject({
        preset: LOW_TRUST_REVIEW_PRESET,
        disposition: "promoted",
        promotedByActorType: "user",
        promotedByActorId: fixture.company.userId,
      });
    });

    it("RED: a standard agent acting with its own key is refused", async () => {
      const fixture = await seedFixture(ctx.db);
      const comment = await seedQuarantinedComment(ctx.db, fixture);

      const response = await request(fixture.standardKeyApp)
        .post(promotionPath(fixture.taskId))
        .set(standardKeyHeaders(fixture))
        .send(promotionBody(comment.id));

      expect(response.status, JSON.stringify(response.body)).toBe(403);
      expect(response.body.code).toBe("low_trust_promotion_board_only");
    });

    it("RED: a paused standard agent acting with its own key is refused", async () => {
      const fixture = await seedFixture(ctx.db);
      const comment = await seedQuarantinedComment(ctx.db, fixture);

      await ctx.db
        .update(agents)
        .set({ status: "paused" })
        .where(eq(agents.id, fixture.standardAgentId));

      const response = await request(fixture.standardKeyApp)
        .post(promotionPath(fixture.taskId))
        .set(standardKeyHeaders(fixture))
        .send(promotionBody(comment.id));

      expect(response.status, JSON.stringify(response.body)).toBe(403);
    });

    it("CONTROL: the low-trust author itself is refused", async () => {
      const fixture = await seedFixture(ctx.db);
      const comment = await seedQuarantinedComment(ctx.db, fixture);

      const response = await request(fixture.lowTrustApp)
        .post(promotionPath(fixture.taskId))
        .send(promotionBody(comment.id));

      expect(response.status, JSON.stringify(response.body)).toBe(403);
      expect(response.body.error).toBe(
        "Low-trust actors cannot promote quarantined output",
      );
    });
  },
);
