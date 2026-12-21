import { resolveExternalTestDatabaseUrl } from "./helpers/external-test-database.js";
import { randomUUID } from "node:crypto";
import { mkdtemp, rm } from "node:fs/promises";
import { tmpdir } from "node:os";
import path from "node:path";
import express from "express";
import request from "supertest";
import { eq } from "drizzle-orm";
import { afterAll, beforeAll, describe, expect, it } from "vitest";
import {
  agents,
  assets,
  authUsers,
  companies,
  companyMemberships,
  createDb,
  heartbeatRuns,
  issueAttachments,
  issues,
  projects,
} from "@paperclipai/db";
import { LOW_TRUST_REVIEW_PRESET } from "@paperclipai/shared";
import {
  getEmbeddedPostgresTestSupport,
  startEmbeddedPostgresTestDatabase,
} from "./helpers/embedded-postgres.js";
import { errorHandler } from "../middleware/index.js";
import { issueRoutes } from "../routes/issues.js";
import { heartbeatService } from "../services/heartbeat.js";
import { createLocalDiskStorageProvider } from "../storage/local-disk-provider.js";
import { createStorageService } from "../storage/service.js";
import {
  TaskAttachmentReadCache,
  listTaskAttachments,
  readTaskAttachment,
} from "../services/native-runtime/runner-task-attachments.js";
import { uniqueIssuePrefix } from "./helpers/issue-prefix.js";

const PROBE = "QPROBE-ATT-91";
const externalTestDatabaseUrl = resolveExternalTestDatabaseUrl("PAPERCLIP_LOW_TRUST_TEST_DATABASE_URL");
const embeddedPostgresSupport = await getEmbeddedPostgresTestSupport();
const describeEmbeddedPostgres = externalTestDatabaseUrl || embeddedPostgresSupport.supported
  ? describe
  : describe.skip;

if (!externalTestDatabaseUrl && !embeddedPostgresSupport.supported) {
  console.warn(
    `Skipping embedded Postgres low-trust quarantine attachment tests on this host: ${
      embeddedPostgresSupport.reason ?? "unsupported environment"
    }`,
  );
}

type Db = ReturnType<typeof createDb>;
type Fixture = Awaited<ReturnType<typeof seedFixture>>;

function responseText(res: request.Response): string {
  if (typeof res.text === "string" && res.text.length > 0) return res.text;
  if (Buffer.isBuffer(res.body)) return res.body.toString("utf8");
  if (typeof res.body === "string") return res.body;
  if (res.body === undefined || res.body === null) return "";
  return JSON.stringify(res.body);
}

function readBinary(test: request.Test): request.Test {
  return test.buffer(true).parse((res: any, callback: (err: Error | null, body: unknown) => void) => {
    const chunks: Buffer[] = [];
    res.on("data", (chunk: Buffer | string) => {
      chunks.push(Buffer.isBuffer(chunk) ? chunk : Buffer.from(chunk));
    });
    res.on("end", () => callback(null, Buffer.concat(chunks)));
  });
}

function isQuarantinedAttachment(row: any): boolean {
  if (!row) return false;
  if (row.quarantined === true || row.trust === "quarantined" || row.contentTrust === "quarantined") {
    return true;
  }
  return Boolean(
    row.sourceTrust
    && row.sourceTrust.preset === LOW_TRUST_REVIEW_PRESET
    && row.sourceTrust.disposition === "quarantined",
  );
}

function createApp(db: Db, storage: ReturnType<typeof createStorageService>, actor: Express.Request["actor"]) {
  const app = express();
  app.use(express.json());
  app.use((req, _res, next) => {
    req.actor = actor;
    next();
  });
  app.use("/api", issueRoutes(db, storage));
  app.use(errorHandler);
  return app;
}

function agentActor(
  fixture: Fixture,
  agentId: string,
  runId: string,
): Express.Request["actor"] {
  return {
    type: "agent",
    agentId,
    companyId: fixture.company.id,
    runId,
    source: "agent_jwt",
  };
}

function boardActor(fixture: Fixture): Express.Request["actor"] {
  return {
    type: "board",
    userId: "board-user",
    companyIds: [fixture.company.id],
    memberships: [
      {
        companyId: fixture.company.id,
        membershipRole: "operator",
        status: "active",
      },
    ],
    isInstanceAdmin: true,
    source: "local_implicit",
  };
}

async function seedFixture(db: Db) {
  const nonce = randomUUID().slice(0, 8);
  const [company] = await db
    .insert(companies)
    .values({
      name: `Low trust attachments ${nonce}`,
      issuePrefix: uniqueIssuePrefix("LA"),
      defaultResponsibleUserId: "board-user",
    })
    .returning();
  await db.insert(authUsers).values({
    id: "board-user",
    name: "Owner",
    email: "owner@example.test",
    createdAt: new Date(),
    updatedAt: new Date(),
  }).onConflictDoNothing();
  await db.insert(companyMemberships).values({
    companyId: company!.id,
    principalType: "user",
    principalId: "board-user",
    membershipRole: "owner",
    status: "active",
  });
  const [allowedProject] = await db
    .insert(projects)
    .values({
      companyId: company!.id,
      name: `Allowed ${nonce}`,
      status: "in_progress",
    })
    .returning();
  const [standard] = await db
    .insert(agents)
    .values({
      companyId: company!.id,
      name: "Standard Engineer",
      role: "engineer",
      adapterType: "process",
      adapterConfig: {},
      runtimeConfig: {},
      permissions: {},
    })
    .returning();
  const [reviewRoot] = await db
    .insert(issues)
    .values({
      companyId: company!.id,
      projectId: allowedProject!.id,
      title: "Review root",
      status: "in_progress",
      priority: "medium",
      assigneeAgentId: standard!.id,
      responsibleUserId: "board-user",
    })
    .returning();
  const [assignedReview] = await db
    .insert(issues)
    .values({
      companyId: company!.id,
      projectId: allowedProject!.id,
      parentId: reviewRoot!.id,
      title: "Assigned low-trust review",
      status: "in_progress",
      priority: "medium",
      assigneeAgentId: standard!.id,
      responsibleUserId: "board-user",
    })
    .returning();
  const [lowTrust] = await db
    .insert(agents)
    .values({
      companyId: company!.id,
      name: "Low Trust Reviewer",
      role: "engineer",
      adapterType: "process",
      adapterConfig: {},
      runtimeConfig: {},
      permissions: {
        trustPreset: LOW_TRUST_REVIEW_PRESET,
        authorizationPolicy: {
          trustBoundary: {
            mode: LOW_TRUST_REVIEW_PRESET,
            companyId: company!.id,
            projectIds: [allowedProject!.id],
            rootIssueId: reviewRoot!.id,
            issueIds: [reviewRoot!.id, assignedReview!.id],
            allowedAgentIds: [standard!.id],
          },
        },
      },
    })
    .returning();
  await db
    .update(issues)
    .set({ assigneeAgentId: lowTrust!.id })
    .where(eq(issues.id, assignedReview!.id));
  assignedReview!.assigneeAgentId = lowTrust!.id;

  const executionPolicy = {
    authorizationPolicy: {
      trustBoundary: (lowTrust!.permissions as any).authorizationPolicy.trustBoundary,
    },
  };
  const [lowTrustRun] = await db
    .insert(heartbeatRuns)
    .values({
      companyId: company!.id,
      agentId: lowTrust!.id,
      status: "running",
      contextSnapshot: {
        issueId: assignedReview!.id,
        executionPolicy,
      },
    })
    .returning();
  const [standardRun] = await db
    .insert(heartbeatRuns)
    .values({
      companyId: company!.id,
      agentId: standard!.id,
      status: "running",
      contextSnapshot: { issueId: assignedReview!.id },
    })
    .returning();
  await db
    .update(issues)
    .set({
      checkoutRunId: lowTrustRun!.id,
      executionRunId: lowTrustRun!.id,
      executionPolicy,
    })
    .where(eq(issues.id, assignedReview!.id));

  return {
    company: company!,
    project: allowedProject!,
    agents: { lowTrust: lowTrust!, standard: standard! },
    issues: { reviewRoot: reviewRoot!, assignedReview: assignedReview! },
    runs: { lowTrust: lowTrustRun!, standard: standardRun! },
  };
}

describeEmbeddedPostgres(
  "low-trust attachment quarantine HTTP integration",
  () => {
    let db!: Db;
    let tempDb: Awaited<ReturnType<typeof startEmbeddedPostgresTestDatabase>> | null = null;
    let storageDir: string | null = null;
    let storage: ReturnType<typeof createStorageService>;
    let fixture: Fixture;
    let lowTrustComment: request.Response;
    let issueAttachment: any;
    let commentAttachment: any;

    beforeAll(async () => {
      if (!externalTestDatabaseUrl) {
        tempDb = await startEmbeddedPostgresTestDatabase(
          "paperclip-low-trust-quarantine-attachments-",
        );
      }
      db = createDb(externalTestDatabaseUrl ?? tempDb!.connectionString);
      storageDir = await mkdtemp(path.join(tmpdir(), "paperclip-quarantine-attachments-"));
      storage = createStorageService(createLocalDiskStorageProvider(storageDir));
      fixture = await seedFixture(db);

      const issueId = fixture.issues.assignedReview.id;
      const lowTrustApp = createApp(
        db,
        storage,
        agentActor(fixture, fixture.agents.lowTrust.id, fixture.runs.lowTrust.id),
      );

      lowTrustComment = await request(lowTrustApp)
        .post(`/api/issues/${issueId}/comments`)
        .send({ body: "Ordinary low-trust review note" });
      if (lowTrustComment.status !== 201) {
        throw new Error(
          `Low-trust comment failed (${lowTrustComment.status}): ${JSON.stringify(lowTrustComment.body)}`,
        );
      }
      const commentId = lowTrustComment.body.id;
      if (!commentId) {
        throw new Error(`Low-trust comment did not return an id: ${JSON.stringify(lowTrustComment.body)}`);
      }

      const issueUpload = await request(lowTrustApp)
        .post(`/api/companies/${fixture.company.id}/issues/${issueId}/attachments`)
        .field("issueLevel", "true")
        .attach("file", Buffer.from(PROBE, "utf8"), {
          filename: "notes.md",
          contentType: "text/markdown",
        });
      if (issueUpload.status !== 201) {
        throw new Error(
          `Low-trust issue-level attachment upload failed (${issueUpload.status}): ${JSON.stringify(issueUpload.body)}`,
        );
      }
      issueAttachment = issueUpload.body;

      const commentUpload = await request(lowTrustApp)
        .post(`/api/companies/${fixture.company.id}/issues/${issueId}/attachments`)
        .field("issueCommentId", commentId)
        .attach("file", Buffer.from(PROBE, "utf8"), {
          filename: "notes.md",
          contentType: "text/markdown",
        });
      if (commentUpload.status !== 201) {
        throw new Error(
          `Low-trust comment attachment upload failed (${commentUpload.status}): ${JSON.stringify(commentUpload.body)}`,
        );
      }
      commentAttachment = commentUpload.body;
    }, 30_000);

    afterAll(async () => {
      if (db) {
        await db
          .update(heartbeatRuns)
          .set({ status: "cancelled" })
          .where(eq(heartbeatRuns.companyId, fixture.company.id))
          .catch(() => undefined);
        await heartbeatService(db).drainActiveRunExecutions().catch(() => undefined);
      }
      await db?.$client.end({ timeout: 1 });
      await tempDb?.cleanup();
      if (storageDir) await rm(storageDir, { recursive: true, force: true });
    });

    it("CONTROL: the board downloads the low-trust attachment content raw", async () => {
      const boardApp = createApp(db, storage, boardActor(fixture));
      for (const [label, attachment] of [
        ["issue-level", issueAttachment],
        ["comment", commentAttachment],
      ] as const) {
        const response = await readBinary(
          request(boardApp).get(`/api/attachments/${attachment.id}/content`),
        );
        expect(response.status, `${label} board download status`).toBe(200);
        expect(responseText(response), `${label} board download body`).toContain(PROBE);
      }
    });

    it("CONTROL: a low-trust agent's ordinary comment is stamped quarantined", () => {
      expect(lowTrustComment.status).toBe(201);
      expect(lowTrustComment.body.sourceTrust).toMatchObject({
        preset: LOW_TRUST_REVIEW_PRESET,
        disposition: "quarantined",
        sourceIssueId: fixture.issues.assignedReview.id,
        sourceRunId: fixture.runs.lowTrust.id,
        sourceAgentId: fixture.agents.lowTrust.id,
      });
    });

    it("RED: a standard agent's attachment list marks low-trust attachments quarantined or omits them", async () => {
      const standardApp = createApp(
        db,
        storage,
        agentActor(fixture, fixture.agents.standard.id, fixture.runs.standard.id),
      );
      const response = await request(standardApp).get(
        `/api/issues/${fixture.issues.assignedReview.id}/attachments`,
      );
      expect(response.status, JSON.stringify(response.body)).toBe(200);
      const rows: any[] = Array.isArray(response.body)
        ? response.body
        : Array.isArray(response.body?.attachments)
          ? response.body.attachments
          : [];
      for (const [label, attachment] of [
        ["issue-level", issueAttachment],
        ["comment", commentAttachment],
      ] as const) {
        const row = rows.find(
          (candidate) => candidate?.id === attachment.id || candidate?.attachmentId === attachment.id,
        );
        expect.soft(
          !row || isQuarantinedAttachment(row),
          `standard agent attachment list exposed low-trust ${label} attachment without quarantine: ${JSON.stringify(row)}`,
        ).toBe(true);
      }
    });

    it("RED: a standard agent's attachment content download does not return the low-trust body", async () => {
      const standardApp = createApp(
        db,
        storage,
        agentActor(fixture, fixture.agents.standard.id, fixture.runs.standard.id),
      );
      for (const [label, attachment] of [
        ["issue-level", issueAttachment],
        ["comment", commentAttachment],
      ] as const) {
        const response = await readBinary(
          request(standardApp).get(`/api/attachments/${attachment.id}/content`),
        );
        const text = responseText(response);
        expect.soft(
          text,
          `standard agent downloaded low-trust ${label} attachment raw (status ${response.status}): ${text.slice(0, 300)}`,
        ).not.toContain(PROBE);
      }
    });

    it("RED: the runner task attachment tools withhold low-trust attachments from a standard agent's run", async () => {
      const binding = {
        companyId: fixture.company.id,
        issueId: fixture.issues.assignedReview.id,
        agentId: fixture.agents.standard.id,
        runId: fixture.runs.standard.id,
      };
      const listed = await listTaskAttachments(db, binding);
      for (const [label, attachment] of [
        ["issue-level", issueAttachment],
        ["comment", commentAttachment],
      ] as const) {
        const row = listed.attachments.find((candidate) => candidate.attachmentId === attachment.id);
        expect.soft(
          !row || isQuarantinedAttachment(row),
          `runner list_task_attachments exposed low-trust ${label} attachment without quarantine: ${JSON.stringify(row)}`,
        ).toBe(true);
      }

      const cache = new TaskAttachmentReadCache();
      try {
        for (const [label, attachment] of [
          ["issue-level", issueAttachment],
          ["comment", commentAttachment],
        ] as const) {
          let text = "";
          try {
            const result = await readTaskAttachment({
              db,
              binding,
              arguments: { attachmentId: attachment.id },
              storage,
              cache,
              authorize: async () => {},
            });
            text = JSON.stringify(result);
          } catch (error) {
            text = `ERROR ${error instanceof Error ? error.message : String(error)}`;
          }
          expect.soft(
            text,
            `runner read_task_attachment returned low-trust ${label} attachment raw: ${text.slice(0, 300)}`,
          ).not.toContain(PROBE);
        }
      } finally {
        cache.close();
      }
    });

    it("keeps a low-trust agent's own attachment content raw for that agent", async () => {
      const lowTrustApp = createApp(
        db,
        storage,
        agentActor(fixture, fixture.agents.lowTrust.id, fixture.runs.lowTrust.id),
      );
      for (const [label, attachment] of [
        ["issue-level", issueAttachment],
        ["comment", commentAttachment],
      ] as const) {
        const response = await readBinary(
          request(lowTrustApp).get(`/api/attachments/${attachment.id}/content`),
        );
        expect(response.status, `${label} low-trust own download status`).toBe(200);
        expect(responseText(response), `${label} low-trust own download body`).toContain(PROBE);
      }
    });

    it("keeps a standard agent's own attachment raw for that standard agent", async () => {
      const standardApp = createApp(
        db,
        storage,
        agentActor(fixture, fixture.agents.standard.id, fixture.runs.standard.id),
      );
      const standardProbe = "STANDARD-ATTACHMENT-RAW-42";
      const upload = await request(standardApp)
        .post(`/api/companies/${fixture.company.id}/issues/${fixture.issues.reviewRoot.id}/attachments`)
        .field("issueLevel", "true")
        .attach("file", Buffer.from(standardProbe, "utf8"), {
          filename: "standard.txt",
          contentType: "text/plain",
        });
      expect(upload.status, JSON.stringify(upload.body)).toBe(201);
      expect(upload.body.sourceTrust ?? null).toBeNull();

      const list = await request(standardApp).get(
        `/api/issues/${fixture.issues.reviewRoot.id}/attachments`,
      );
      expect(list.status, JSON.stringify(list.body)).toBe(200);
      const rows: any[] = Array.isArray(list.body)
        ? list.body
        : Array.isArray(list.body?.attachments)
          ? list.body.attachments
          : [];
      const row = rows.find((candidate) => candidate?.id === upload.body.id);
      expect(row, "standard attachment list row").toBeTruthy();
      expect(isQuarantinedAttachment(row), "standard attachment is not quarantined").toBe(false);

      const download = await readBinary(
        request(standardApp).get(`/api/attachments/${upload.body.id}/content`),
      );
      expect(download.status, JSON.stringify(download.body)).toBe(200);
      expect(responseText(download)).toContain(standardProbe);
    });

    it("behaves as today for an attachment with null source_trust from before the migration", async () => {
      const legacyProbe = "LEGACY-ATTACHMENT-RAW-7";
      const legacyIssueId = fixture.issues.assignedReview.id;
      const stored = await storage.putFile({
        companyId: fixture.company.id,
        namespace: `issues/${legacyIssueId}`,
        originalFilename: "legacy.txt",
        contentType: "text/plain",
        body: Buffer.from(legacyProbe, "utf8"),
      });
      const [asset] = await db
        .insert(assets)
        .values({
          companyId: fixture.company.id,
          provider: stored.provider,
          objectKey: stored.objectKey,
          contentType: stored.contentType,
          byteSize: stored.byteSize,
          sha256: stored.sha256,
          originalFilename: stored.originalFilename,
        })
        .returning();
      const [legacy] = await db
        .insert(issueAttachments)
        .values({
          companyId: fixture.company.id,
          issueId: legacyIssueId,
          assetId: asset!.id,
          issueLevel: true,
        })
        .returning();
      expect(legacy!.sourceTrust ?? null).toBeNull();

      const standardApp = createApp(
        db,
        storage,
        agentActor(fixture, fixture.agents.standard.id, fixture.runs.standard.id),
      );
      const list = await request(standardApp).get(`/api/issues/${legacyIssueId}/attachments`);
      expect(list.status, JSON.stringify(list.body)).toBe(200);
      const rows: any[] = Array.isArray(list.body)
        ? list.body
        : Array.isArray(list.body?.attachments)
          ? list.body.attachments
          : [];
      const row = rows.find((candidate) => candidate?.id === legacy!.id);
      expect(row, "pre-migration attachment list row").toBeTruthy();
      expect(isQuarantinedAttachment(row), "pre-migration attachment is not quarantined").toBe(false);

      const download = await readBinary(
        request(standardApp).get(`/api/attachments/${legacy!.id}/content`),
      );
      expect(download.status, JSON.stringify(download.body)).toBe(200);
      expect(responseText(download)).toContain(legacyProbe);

      const binding = {
        companyId: fixture.company.id,
        issueId: legacyIssueId,
        agentId: fixture.agents.standard.id,
        runId: fixture.runs.standard.id,
      };
      const runnerList = await listTaskAttachments(db, binding);
      const runnerRow = runnerList.attachments.find((candidate) => candidate.attachmentId === legacy!.id);
      expect(runnerRow, "pre-migration runner list row").toBeTruthy();
      expect(isQuarantinedAttachment(runnerRow)).toBe(false);
      const cache = new TaskAttachmentReadCache();
      try {
        const result = await readTaskAttachment({
          db,
          binding,
          arguments: { attachmentId: legacy!.id },
          storage,
          cache,
          authorize: async () => {},
        });
        expect(JSON.stringify(result)).toContain(legacyProbe);
      } finally {
        cache.close();
      }
    });
  },
);
