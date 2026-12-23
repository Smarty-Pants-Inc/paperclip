// Fork: the revision history must still hide both values when the caller
// can bind the secret. The unmodified case in routines-e2e stops at 403.
import { randomUUID } from "node:crypto";
import express from "express";
import request from "supertest";
import { afterAll, beforeAll, describe, expect, it } from "vitest";
import { agents, companies, companySecretBindings, companySecrets, companySecretVersions,
  createDb, heartbeatRuns, issues, projects } from "@paperclipai/db";
import { EMBEDDED_POSTGRES_TEST_TIMEOUT_MS, getEmbeddedPostgresTestSupport,
  startEmbeddedPostgresTestDatabase } from "./helpers/embedded-postgres.js";
import { errorHandler } from "../middleware/index.js";
import { routineRoutes } from "../routes/routines.js";
import { accessService } from "../services/access.js";

const support = await getEmbeddedPostgresTestSupport();

describe.skipIf(!support.supported)("routine revision history with a held binding", () => {
  let db: ReturnType<typeof createDb>;
  let database: Awaited<ReturnType<typeof startEmbeddedPostgresTestDatabase>>;

  beforeAll(async () => {
    database = await startEmbeddedPostgresTestDatabase("routine-revision-history-");
    db = createDb(database.connectionString);
  }, EMBEDDED_POSTGRES_TEST_TIMEOUT_MS);

  afterAll(async () => {
    await db?.$client.end({ timeout: 5 });
    await database?.cleanup();
  });

  function createApp(actor: Express.Request["actor"]) {
    const app = express();
    app.use(express.json());
    app.use((req, _res, next) => {
      req.actor = actor;
      next();
    });
    app.use("/api", routineRoutes(db));
    app.use(errorHandler);
    return app;
  }

  async function seedFixture() {
    const companyId = randomUUID();
    const agentId = randomUUID();
    const projectId = randomUUID();
    const userId = randomUUID();
    const issuePrefix = `T${companyId.replace(/-/g, "").slice(0, 6).toUpperCase()}`;

    await db.insert(companies).values({
      id: companyId,
      name: "Paperclip",
      issuePrefix,
      requireBoardApprovalForNewAgents: false,
    });

    await db.insert(agents).values({
      id: agentId,
      companyId,
      name: "CodexCoder",
      role: "engineer",
      status: "active",
      adapterType: "codex_local",
      adapterConfig: {},
      runtimeConfig: {},
      permissions: {},
    });

    await db.insert(projects).values({
      id: projectId,
      companyId,
      name: "Routine Project",
      status: "in_progress",
    });

    const access = accessService(db);
    const membership = await access.ensureMembership(companyId, "user", userId, "owner", "active");
    await access.setMemberPermissions(
      companyId,
      membership.id,
      [{ permissionKey: "tasks:assign" }],
      userId,
    );

    return { companyId, agentId, projectId, userId };
  }

  describe("an agent acting for the routine's person", () => {
    it("stamps sourceIssueId on routine revision activity, surfaces it in activityService.forIssue/forIssues, and serves sanitized revision diffs", async () => {
      const { companyId, agentId, userId } = await seedFixture();
      const [issue] = await db
        .insert(issues)
        .values({
          companyId,
          title: "Tighten PR routine",
          status: "in_progress",
          priority: "medium",
          assigneeAgentId: agentId,
          issueNumber: 1,
          identifier: "TST-1",
        })
        .returning();
      const [otherIssue] = await db
        .insert(issues)
        .values({
          companyId,
          title: "Unrelated task",
          status: "todo",
          priority: "medium",
          issueNumber: 2,
          identifier: "TST-2",
        })
        .returning();
      const [run] = await db
        .insert(heartbeatRuns)
        .values({
          companyId,
          agentId,
          issueId: issue!.id,
          invocationSource: "assignment",
          status: "running",
          contextSnapshot: { issueId: issue!.id },
        })
        .returning();

      const [secret] = await db
        .insert(companySecrets)
        .values({
          companyId,
          key: "github_token",
          name: "GITHUB_TOKEN",
          provider: "local_encrypted",
          latestVersion: 1,
        })
        .returning();
      await db.insert(companySecretVersions).values({
        secretId: secret!.id,
        version: 1,
        material: { cipher: "super-secret-value-never-returned" },
        valueSha256: "abc123",
        fingerprintSha256: "abc123",
      });
      // Fork: an agent can add only a secret it already holds to a routine.
      await db.insert(companySecretBindings).values({
        companyId, secretId: secret!.id, targetType: "agent", targetId: agentId, configPath: "env.GH_TOKEN",
      });

      const agentApp = await createApp({
        type: "agent",
        agentId,
        companyId,
        runId: run!.id,
        source: "agent_jwt",
      });

      const createdRes = await request(agentApp)
        .post(`/api/companies/${companyId}/routines`)
        .send({
          title: "Hourly PR follow-up",
          description: "Review open PRs.\nEligible PRs: any team PR.",
          assigneeAgentId: agentId,
          priority: "medium",
          status: "active",
        });
      expect(createdRes.status, JSON.stringify(createdRes.body)).toBe(201);
      const routineId = createdRes.body.id as string;
      const rev1Id = createdRes.body.latestRevisionId as string;

      const updatedRes = await request(agentApp)
        .patch(`/api/routines/${routineId}`)
        .send({
          description: "Review open PRs.\nEligible PRs: ONLY cryppadotta PRs.",
          env: {
            GH_TOKEN: { type: "secret_ref", secretId: secret!.id, version: "latest" },
            PLAIN_SECRET: { type: "plain", value: "plain-secret-never-returned" },
          },
        });
      expect(updatedRes.status, JSON.stringify(updatedRes.body)).toBe(200);
      const rev2Id = updatedRes.body.latestRevisionId as string;
      expect(rev2Id).not.toBe(rev1Id);

      const { activityService } = await import("../services/activity.js");
      const actSvc = activityService(db);
      const forIssueRows = await actSvc.forIssue(issue!.id, 50, companyId);
      const routineEvents = forIssueRows.filter((row) => row.entityType === "routine" && row.entityId === routineId);
      expect(routineEvents.map((row) => row.action)).toEqual([
        "routine.revision_created",
        "routine.revision_created",
      ]);
      const latestEventDetails = routineEvents[0]!.details as Record<string, unknown>;
      expect(latestEventDetails.sourceIssueId).toBe(issue!.id);
      expect(latestEventDetails.revisionId).toBe(rev2Id);
      expect(latestEventDetails.previousRevisionId).toBe(rev1Id);
      expect(latestEventDetails.previousRevisionNumber).toBe(1);
      expect(latestEventDetails.routineTitle).toBe("Hourly PR follow-up");

      const forIssuesMap = await actSvc.forIssues(companyId, [issue!.id, otherIssue!.id], 50);
      expect(
        (forIssuesMap.get(issue!.id) ?? []).filter((row) => row.entityType === "routine"),
      ).toHaveLength(2);
      expect(
        (forIssuesMap.get(otherIssue!.id) ?? []).filter((row) => row.entityType === "routine"),
      ).toHaveLength(0);

      const boardApp = await createApp({
        type: "board",
        source: "local_implicit",
        userId,
        isInstanceAdmin: true,
        companyIds: [companyId],
      });

      const diffRes = await request(boardApp).get(`/api/routines/${routineId}/revisions/${rev2Id}/diff`);
      expect(diffRes.status, JSON.stringify(diffRes.body)).toBe(200);
      expect(diffRes.body.routine).toMatchObject({
        id: routineId,
        title: "Hourly PR follow-up",
        latestRevisionId: rev2Id,
        latestRevisionNumber: 2,
        canRestore: true,
      });
      expect(diffRes.body.baseRevision?.id).toBe(rev1Id);
      expect(diffRes.body.targetRevision?.id).toBe(rev2Id);
      expect(diffRes.body.lookups.agents[agentId]).toBeTruthy();
      expect(diffRes.body.lookups.secrets[secret!.id]).toBe("GITHUB_TOKEN");
      expect(JSON.stringify(diffRes.body)).not.toContain("super-secret-value-never-returned");
      expect(JSON.stringify(diffRes.body)).not.toContain("plain-secret-never-returned");
      expect(diffRes.body.targetRevision?.snapshot?.routine?.env?.PLAIN_SECRET?.value).toMatch(/^sha256:[0-9a-f]{64}$/);

      const rev1DiffRes = await request(boardApp).get(`/api/routines/${routineId}/revisions/${rev1Id}/diff`);
      expect(rev1DiffRes.status).toBe(200);
      expect(rev1DiffRes.body.baseRevision).toBeNull();
      expect(rev1DiffRes.body.targetRevision?.id).toBe(rev1Id);

      // Explicit baseRevisionId=none omits baseRevision even for rev 2 (creation + edit groups).
      const noBaseDiffRes = await request(boardApp).get(
        `/api/routines/${routineId}/revisions/${rev2Id}/diff?baseRevisionId=none`,
      );
      expect(noBaseDiffRes.status).toBe(200);
      expect(noBaseDiffRes.body.baseRevision).toBeNull();
      expect(noBaseDiffRes.body.targetRevision?.id).toBe(rev2Id);

      // Stale expectedLatestRevisionId on restore is rejected with 409 Conflict.
      const staleRestoreRes = await request(boardApp)
        .post(`/api/routines/${routineId}/revisions/${rev1Id}/restore`)
        .send({ expectedLatestRevisionId: rev1Id });
      expect(staleRestoreRes.status).toBe(409);

      // Cross-company access is concealed with 404.
      const otherCompanyApp = await createApp({
        type: "board",
        source: "session",
        userId: "other-user",
        isInstanceAdmin: false,
        companyIds: [randomUUID()],
      });
      const deniedRes = await request(otherCompanyApp).get(`/api/routines/${routineId}/revisions/${rev2Id}/diff`);
      expect(deniedRes.status).toBe(404);
    });
  });
});
