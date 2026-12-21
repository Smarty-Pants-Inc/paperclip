import { resolveExternalTestDatabaseUrl } from "./helpers/external-test-database.js";
import { randomUUID } from "node:crypto";
import { mkdtemp, rm } from "node:fs/promises";
import { tmpdir } from "node:os";
import path from "node:path";
import express from "express";
import request from "supertest";
import { and, eq } from "drizzle-orm";
import { afterAll, beforeAll, describe, expect, it } from "vitest";
import {
  agents,
  assets,
  authUsers,
  companies,
  companyMemberships,
  createDb,
  documents,
  heartbeatRuns,
  issueAttachments,
  issueComments,
  issueDocuments,
  issues,
  projects,
} from "@paperclipai/db";
import { LOW_TRUST_REVIEW_PRESET } from "@paperclipai/shared";
import {
  getEmbeddedPostgresTestSupport,
  startEmbeddedPostgresTestDatabase,
} from "./helpers/embedded-postgres.js";
import { errorHandler } from "../middleware/index.js";
import { companyRoutes } from "../routes/companies.js";
import { issueRoutes } from "../routes/issues.js";
import { createLocalDiskStorageProvider } from "../storage/local-disk-provider.js";
import { createStorageService } from "../storage/service.js";
import { LOW_TRUST_QUARANTINED_BODY } from "../services/source-trust.js";
import { uniqueIssuePrefix } from "./helpers/issue-prefix.js";

const PROBE = {
  comment: "QPROBE-IMPORT-COMMENT-7",
  document: "QPROBE-IMPORT-DOCUMENT-7",
  issueAttachment: "QPROBE-IMPORT-ISSUE-ATTACHMENT-7",
  commentAttachment: "QPROBE-IMPORT-COMMENT-ATTACHMENT-7",
} as const;

const DOCUMENT_KEY = "quarantine-notes";

const externalTestDatabaseUrl = resolveExternalTestDatabaseUrl(
  "PAPERCLIP_LOW_TRUST_IMPORT_TEST_DATABASE_URL",
);
const embeddedPostgresSupport = await getEmbeddedPostgresTestSupport();
const describeEmbeddedPostgres =
  externalTestDatabaseUrl || embeddedPostgresSupport.supported
    ? describe
    : describe.skip;

if (!externalTestDatabaseUrl && !embeddedPostgresSupport.supported) {
  console.warn(
    `Skipping embedded Postgres low-trust company import tests on this host: ${
      embeddedPostgresSupport.reason ?? "unsupported environment"
    }`,
  );
}

type Db = ReturnType<typeof createDb>;
type Storage = ReturnType<typeof createStorageService>;

function createApp(
  db: Db,
  storage: Storage,
  actor: Express.Request["actor"],
) {
  const app = express();
  app.use(express.json());
  app.use((req, _res, next) => {
    req.actor = actor;
    next();
  });
  app.use("/api", issueRoutes(db, storage));
  app.use("/api/companies", companyRoutes(db, storage));
  app.use(errorHandler);
  return app;
}

function agentActor(
  companyId: string,
  agentId: string,
  runId: string,
): Express.Request["actor"] {
  return {
    type: "agent",
    agentId,
    companyId,
    runId,
    source: "agent_jwt",
  };
}

function boardActor(companyIds: string[]): Express.Request["actor"] {
  return {
    type: "board",
    userId: "board-user",
    companyIds,
    memberships: companyIds.map((companyId) => ({
      companyId,
      membershipRole: "owner",
      status: "active",
    })),
    isInstanceAdmin: true,
    source: "local_implicit",
  };
}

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

function portableFileText(entry: unknown): string {
  if (typeof entry === "string") return entry;
  if (entry && typeof entry === "object" && (entry as { encoding?: string }).encoding === "base64") {
    return Buffer.from((entry as { data: string }).data, "base64").toString("utf8");
  }
  return JSON.stringify(entry);
}

async function seedSourceCompany(db: Db, storage: Storage) {
  const nonce = randomUUID().slice(0, 8);
  const [company] = await db
    .insert(companies)
    .values({
      name: `Quarantine import source ${nonce}`,
      issuePrefix: uniqueIssuePrefix("QI"),
      defaultResponsibleUserId: "board-user",
    })
    .returning();
  await db
    .insert(authUsers)
    .values({
      id: "board-user",
      name: "Owner",
      email: "owner@example.test",
      createdAt: new Date(),
      updatedAt: new Date(),
    })
    .onConflictDoNothing();
  await db.insert(companyMemberships).values({
    companyId: company!.id,
    principalType: "user",
    principalId: "board-user",
    membershipRole: "owner",
    status: "active",
  });
  const [project] = await db
    .insert(projects)
    .values({
      companyId: company!.id,
      name: `Quarantine import project ${nonce}`,
      status: "in_progress",
    })
    .returning();
  const [standard] = await db
    .insert(agents)
    .values({
      companyId: company!.id,
      name: "Source Standard Engineer",
      role: "engineer",
      adapterType: "process",
      adapterConfig: {},
      runtimeConfig: {},
      permissions: {},
    })
    .returning();
  const issueTitle = `Quarantine import target ${nonce}`;
  const [issue] = await db
    .insert(issues)
    .values({
      companyId: company!.id,
      projectId: project!.id,
      title: issueTitle,
      status: "in_progress",
      priority: "medium",
      responsibleUserId: "board-user",
    })
    .returning();
  const trustBoundary = {
    mode: LOW_TRUST_REVIEW_PRESET,
    companyId: company!.id,
    projectIds: [project!.id],
    rootIssueId: issue!.id,
    issueIds: [issue!.id],
    allowedAgentIds: [standard!.id],
  };
  const [lowTrust] = await db
    .insert(agents)
    .values({
      companyId: company!.id,
      name: "Source Low Trust Reviewer",
      role: "engineer",
      adapterType: "process",
      adapterConfig: {},
      runtimeConfig: {},
      permissions: {
        trustPreset: LOW_TRUST_REVIEW_PRESET,
        authorizationPolicy: { trustBoundary },
      },
    })
    .returning();
  const executionPolicy = {
    authorizationPolicy: { trustBoundary },
  };
  const [lowTrustRun] = await db
    .insert(heartbeatRuns)
    .values({
      companyId: company!.id,
      agentId: lowTrust!.id,
      status: "running",
      contextSnapshot: {
        issueId: issue!.id,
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
      contextSnapshot: { issueId: issue!.id },
    })
    .returning();
  await db
    .update(issues)
    .set({
      assigneeAgentId: lowTrust!.id,
      checkoutRunId: lowTrustRun!.id,
      executionRunId: lowTrustRun!.id,
      executionPolicy,
    })
    .where(eq(issues.id, issue!.id));

  const lowTrustApp = createApp(
    db,
    storage,
    agentActor(company!.id, lowTrust!.id, lowTrustRun!.id),
  );

  const commentResponse = await request(lowTrustApp)
    .post(`/api/issues/${issue!.id}/comments`)
    .send({ body: PROBE.comment });
  expect(commentResponse.status, JSON.stringify(commentResponse.body)).toBe(201);
  expect(commentResponse.body.sourceTrust).toMatchObject({
    preset: LOW_TRUST_REVIEW_PRESET,
    disposition: "quarantined",
    sourceIssueId: issue!.id,
    sourceRunId: lowTrustRun!.id,
    sourceAgentId: lowTrust!.id,
  });

  const documentResponse = await request(lowTrustApp)
    .put(`/api/issues/${issue!.id}/documents/${DOCUMENT_KEY}`)
    .send({ title: "Quarantine Notes", format: "markdown", body: PROBE.document });
  expect(documentResponse.status, JSON.stringify(documentResponse.body)).toBe(201);
  expect(documentResponse.body.sourceTrust).toMatchObject({
    preset: LOW_TRUST_REVIEW_PRESET,
    disposition: "quarantined",
  });

  const issueAttachmentResponse = await request(lowTrustApp)
    .post(`/api/companies/${company!.id}/issues/${issue!.id}/attachments`)
    .field("issueLevel", "true")
    .attach("file", Buffer.from(PROBE.issueAttachment, "utf8"), {
      filename: "quarantine-issue.txt",
      contentType: "text/plain",
    });
  expect(issueAttachmentResponse.status, JSON.stringify(issueAttachmentResponse.body)).toBe(201);
  expect(issueAttachmentResponse.body.sourceTrust).toMatchObject({
    preset: LOW_TRUST_REVIEW_PRESET,
    disposition: "quarantined",
  });

  const commentAttachmentResponse = await request(lowTrustApp)
    .post(`/api/companies/${company!.id}/issues/${issue!.id}/attachments`)
    .field("issueCommentId", commentResponse.body.id)
    .attach("file", Buffer.from(PROBE.commentAttachment, "utf8"), {
      filename: "quarantine-comment.txt",
      contentType: "text/plain",
    });
  expect(commentAttachmentResponse.status, JSON.stringify(commentAttachmentResponse.body)).toBe(201);
  expect(commentAttachmentResponse.body.sourceTrust).toMatchObject({
    preset: LOW_TRUST_REVIEW_PRESET,
    disposition: "quarantined",
  });

  return {
    company: company!,
    project: project!,
    issue: { ...issue!, title: issueTitle },
    agents: { standard: standard!, lowTrust: lowTrust! },
    runs: { standard: standardRun!, lowTrust: lowTrustRun! },
    commentId: commentResponse.body.id as string,
    issueAttachment: issueAttachmentResponse.body as { id: string; sha256: string },
    commentAttachment: commentAttachmentResponse.body as { id: string; sha256: string },
  };
}

type SourceFixture = Awaited<ReturnType<typeof seedSourceCompany>>;

async function createTargetStandardReader(
  db: Db,
  companyId: string,
  issueId: string,
  label: string,
) {
  const [agent] = await db
    .insert(agents)
    .values({
      companyId,
      name: `Target Standard Reader ${label}`,
      role: "engineer",
      adapterType: "process",
      adapterConfig: {},
      runtimeConfig: {},
      permissions: {},
    })
    .returning();
  const [run] = await db
    .insert(heartbeatRuns)
    .values({
      companyId,
      agentId: agent!.id,
      status: "running",
      contextSnapshot: { issueId },
    })
    .returning();
  return {
    agentId: agent!.id,
    runId: run!.id,
  };
}

describeEmbeddedPostgres(
  "low-trust quarantine mark across company export and import",
  () => {
    let db!: Db;
    let tempDb: Awaited<
      ReturnType<typeof startEmbeddedPostgresTestDatabase>
    > | null = null;
    let storageDir: string | null = null;
    let storage: Storage;
    let source: SourceFixture;
    let exportedBundle: any;
    let newTarget: Awaited<ReturnType<typeof importAndPrepareTarget>>;
    let existingTarget: Awaited<ReturnType<typeof importAndPrepareTarget>>;

    async function findImportedIssue(companyId: string, title: string) {
      const [row] = await db
        .select({ id: issues.id })
        .from(issues)
        .where(and(eq(issues.companyId, companyId), eq(issues.title, title)));
      if (!row) {
        throw new Error(`Imported issue "${title}" was not found in company ${companyId}`);
      }
      return row;
    }

    async function importAndPrepareTarget(
      mode: "new_company" | "existing_company",
      targetCompanyId?: string,
      targetName?: string,
    ) {
      const actorCompanyIds = [source.company.id, ...(targetCompanyId ? [targetCompanyId] : [])];
      const target = mode === "new_company"
        ? { mode: "new_company" as const, newCompanyName: targetName }
        : { mode: "existing_company" as const, companyId: targetCompanyId! };
      const response = await request(createApp(db, storage, boardActor(actorCompanyIds)))
        .post("/api/companies/import")
        .send({
          source: {
            type: "inline",
            rootPath: exportedBundle.rootPath,
            files: exportedBundle.files,
            expectedFileCount: Object.keys(exportedBundle.files).length,
          },
          include: {
            company: mode === "new_company",
            agents: false,
            projects: false,
            issues: true,
            skills: false,
          },
          target,
          collisionStrategy: "rename",
        });
      expect(response.status, JSON.stringify(response.body)).toBe(200);
      const companyId = response.body.company.id as string;
      const issue = await findImportedIssue(companyId, source.issue.title);
      const reader = await createTargetStandardReader(
        db,
        companyId,
        issue.id,
        mode === "new_company" ? "new" : "existing",
      );
      return { companyId, issueId: issue.id, reader };
    }

    beforeAll(async () => {
      if (!externalTestDatabaseUrl) {
        tempDb = await startEmbeddedPostgresTestDatabase(
          "paperclip-low-trust-quarantine-company-import-",
        );
      }
      db = createDb(externalTestDatabaseUrl ?? tempDb!.connectionString);
      storageDir = await mkdtemp(path.join(tmpdir(), "paperclip-quarantine-import-"));
      storage = createStorageService(createLocalDiskStorageProvider(storageDir));
      source = await seedSourceCompany(db, storage);

      const exportResponse = await request(
        createApp(db, storage, boardActor([source.company.id])),
      )
        .post(`/api/companies/${source.company.id}/exports`)
        .send({
          include: {
            company: true,
            agents: false,
            projects: false,
            issues: true,
            skills: false,
          },
        });
      expect(exportResponse.status, JSON.stringify(exportResponse.body)).toBe(200);
      exportedBundle = exportResponse.body;

      newTarget = await importAndPrepareTarget(
        "new_company",
        undefined,
        `Quarantine import new ${randomUUID().slice(0, 8)}`,
      );

      const nonce = randomUUID().slice(0, 8);
      const [existing] = await db
        .insert(companies)
        .values({
          name: `Quarantine import existing ${nonce}`,
          issuePrefix: uniqueIssuePrefix("QE"),
          defaultResponsibleUserId: "board-user",
        })
        .returning();
      await db.insert(companyMemberships).values({
        companyId: existing!.id,
        principalType: "user",
        principalId: "board-user",
        membershipRole: "owner",
        status: "active",
      });
      existingTarget = await importAndPrepareTarget(
        "existing_company",
        existing!.id,
        undefined,
      );
    }, 60_000);

    afterAll(async () => {
      await db?.$client.end({ timeout: 1 });
      await tempDb?.cleanup();
      if (storageDir) await rm(storageDir, { recursive: true, force: true });
    });

    async function storedCommentTrust(issueId: string) {
      const [row] = await db
        .select({ sourceTrust: issueComments.sourceTrust })
        .from(issueComments)
        .where(eq(issueComments.issueId, issueId));
      return row?.sourceTrust ?? null;
    }

    async function storedDocumentTrust(issueId: string) {
      const [row] = await db
        .select({ sourceTrust: documents.sourceTrust })
        .from(documents)
        .innerJoin(issueDocuments, eq(documents.id, issueDocuments.documentId))
        .where(and(eq(issueDocuments.issueId, issueId), eq(issueDocuments.key, DOCUMENT_KEY)));
      return row?.sourceTrust ?? null;
    }

    async function storedAttachmentRows(issueId: string) {
      return db
        .select({
          id: issueAttachments.id,
          sourceTrust: issueAttachments.sourceTrust,
          originalFilename: assets.originalFilename,
        })
        .from(issueAttachments)
        .innerJoin(assets, eq(issueAttachments.assetId, assets.id))
        .where(eq(issueAttachments.issueId, issueId));
    }

    function probeForAttachmentFilename(filename: string | null): string | null {
      if (filename === "quarantine-issue.txt") return PROBE.issueAttachment;
      if (filename === "quarantine-comment.txt") return PROBE.commentAttachment;
      return null;
    }

    it("CONTROL: the source company stores quarantined marks and the board export carries raw text", async () => {
      expect(source.commentId).toBeTruthy();
      expect(await storedCommentTrust(source.issue.id)).toMatchObject({
        preset: LOW_TRUST_REVIEW_PRESET,
        disposition: "quarantined",
      });
      expect(await storedDocumentTrust(source.issue.id)).toMatchObject({
        preset: LOW_TRUST_REVIEW_PRESET,
        disposition: "quarantined",
      });
      const attachmentRows = await storedAttachmentRows(source.issue.id);
      expect(attachmentRows).toHaveLength(2);
      for (const row of attachmentRows) {
        expect(row.sourceTrust).toMatchObject({
          preset: LOW_TRUST_REVIEW_PRESET,
          disposition: "quarantined",
        });
      }

      const serialized = JSON.stringify(exportedBundle);
      expect(serialized).toContain(PROBE.comment);
      expect(serialized).toContain(PROBE.document);
      const issueBlob = portableFileText(
        exportedBundle.files[`blobs/${source.issueAttachment.sha256}`],
      );
      const commentBlob = portableFileText(
        exportedBundle.files[`blobs/${source.commentAttachment.sha256}`],
      );
      expect(issueBlob).toContain(PROBE.issueAttachment);
      expect(commentBlob).toContain(PROBE.commentAttachment);
    });

    it("CONTROL: a standard agent in the source company reads placeholders and withheld content", async () => {
      const standardApp = createApp(
        db,
        storage,
        agentActor(source.company.id, source.agents.standard.id, source.runs.standard.id),
      );

      const comments = await request(standardApp).get(`/api/issues/${source.issue.id}/comments`);
      expect(comments.status, JSON.stringify(comments.body)).toBe(200);
      const commentRows: any[] = comments.body;
      expect(JSON.stringify(commentRows)).not.toContain(PROBE.comment);
      expect(JSON.stringify(commentRows)).toContain(LOW_TRUST_QUARANTINED_BODY);

      const doc = await request(standardApp).get(
        `/api/issues/${source.issue.id}/documents/${DOCUMENT_KEY}`,
      );
      expect(doc.status, JSON.stringify(doc.body)).toBe(200);
      expect(doc.body.body).toBe(LOW_TRUST_QUARANTINED_BODY);
      expect(JSON.stringify(doc.body)).not.toContain(PROBE.document);

      const attachments = await request(standardApp).get(
        `/api/issues/${source.issue.id}/attachments`,
      );
      expect(attachments.status, JSON.stringify(attachments.body)).toBe(200);
      const attachmentRows: any[] = attachments.body;
      for (const id of [source.issueAttachment.id, source.commentAttachment.id]) {
        const row = attachmentRows.find((candidate) => candidate?.id === id);
        expect(row, `source attachment row ${id}`).toBeTruthy();
        expect(isQuarantinedAttachment(row), JSON.stringify(row)).toBe(true);
      }

      for (const [id, probe] of [
        [source.issueAttachment.id, PROBE.issueAttachment],
        [source.commentAttachment.id, PROBE.commentAttachment],
      ] as const) {
        const content = await readBinary(
          request(standardApp).get(`/api/attachments/${id}/content`),
        );
        expect(content.status, responseText(content)).toBe(403);
        expect(responseText(content)).not.toContain(probe);
      }
    });

    describe("new_company import", () => {
      it("RED: keeps the comment placeholder and stored sourceTrust on the imported comment", async () => {
        const stored = await storedCommentTrust(newTarget.issueId);
        const standardApp = createApp(
          db,
          storage,
          agentActor(newTarget.companyId, newTarget.reader.agentId, newTarget.reader.runId),
        );
        const response = await request(standardApp).get(
          `/api/issues/${newTarget.issueId}/comments`,
        );
        expect(response.status, JSON.stringify(response.body)).toBe(200);
        const rows: any[] = Array.isArray(response.body) ? response.body : [];
        const imported = rows.find((row) =>
          row?.body === PROBE.comment || row?.body === LOW_TRUST_QUARANTINED_BODY || row?.sourceTrust,
        ) ?? rows[0];

        expect.soft(stored, "stored sourceTrust on imported comment").toMatchObject({
          preset: LOW_TRUST_REVIEW_PRESET,
          disposition: "quarantined",
        });
        expect.soft(imported, `imported comment row: ${JSON.stringify(imported)}`).toBeTruthy();
        expect.soft(
          imported?.body,
          `standard agent read imported comment as: ${JSON.stringify(imported?.body)}`,
        ).toBe(LOW_TRUST_QUARANTINED_BODY);
        expect.soft(JSON.stringify(response.body)).not.toContain(PROBE.comment);
      });

      it("RED: keeps the document placeholder and stored sourceTrust on the imported document", async () => {
        const stored = await storedDocumentTrust(newTarget.issueId);
        const standardApp = createApp(
          db,
          storage,
          agentActor(newTarget.companyId, newTarget.reader.agentId, newTarget.reader.runId),
        );
        const response = await request(standardApp).get(
          `/api/issues/${newTarget.issueId}/documents/${DOCUMENT_KEY}`,
        );
        expect(response.status, JSON.stringify(response.body)).toBe(200);

        expect.soft(stored, "stored sourceTrust on imported document").toMatchObject({
          preset: LOW_TRUST_REVIEW_PRESET,
          disposition: "quarantined",
        });
        expect.soft(
          response.body.body,
          `standard agent read imported document body as: ${JSON.stringify(response.body.body)}`,
        ).toBe(LOW_TRUST_QUARANTINED_BODY);
        expect.soft(JSON.stringify(response.body)).not.toContain(PROBE.document);
      });

      it("RED: keeps the quarantine mark on imported attachments in the standard agent attachment list", async () => {
        const storedRows = await storedAttachmentRows(newTarget.issueId);
        expect(storedRows).toHaveLength(2);
        const standardApp = createApp(
          db,
          storage,
          agentActor(newTarget.companyId, newTarget.reader.agentId, newTarget.reader.runId),
        );
        const response = await request(standardApp).get(
          `/api/issues/${newTarget.issueId}/attachments`,
        );
        expect(response.status, JSON.stringify(response.body)).toBe(200);
        const rows: any[] = Array.isArray(response.body) ? response.body : [];
        for (const stored of storedRows) {
          const row = rows.find((candidate) => candidate?.id === stored.id);
          expect.soft(stored.sourceTrust, `stored sourceTrust on imported attachment ${stored.originalFilename}`).toMatchObject({
            preset: LOW_TRUST_REVIEW_PRESET,
            disposition: "quarantined",
          });
          expect.soft(row, `imported attachment row ${stored.id}`).toBeTruthy();
          expect.soft(
            isQuarantinedAttachment(row),
            `standard agent attachment list row: ${JSON.stringify(row)}`,
          ).toBe(true);
        }
      });

      it("RED: withholds imported attachment content from a standard agent", async () => {
        const storedRows = await storedAttachmentRows(newTarget.issueId);
        expect(storedRows).toHaveLength(2);
        const standardApp = createApp(
          db,
          storage,
          agentActor(newTarget.companyId, newTarget.reader.agentId, newTarget.reader.runId),
        );
        for (const stored of storedRows) {
          const probe = probeForAttachmentFilename(stored.originalFilename);
          expect(probe, `probe for ${stored.originalFilename}`).toBeTruthy();
          const response = await readBinary(
            request(standardApp).get(`/api/attachments/${stored.id}/content`),
          );
          const text = responseText(response);
          expect.soft(
            response.status,
            `standard agent downloaded imported ${stored.originalFilename} raw (${response.status}): ${text.slice(0, 200)}`,
          ).toBe(403);
          expect.soft(
            text,
            `standard agent downloaded imported ${stored.originalFilename} raw (${response.status}): ${text.slice(0, 200)}`,
          ).not.toContain(probe);
        }
      });
    });

    describe("existing_company import", () => {
      it("RED: keeps the comment placeholder and stored sourceTrust on the imported comment", async () => {
        const stored = await storedCommentTrust(existingTarget.issueId);
        const standardApp = createApp(
          db,
          storage,
          agentActor(existingTarget.companyId, existingTarget.reader.agentId, existingTarget.reader.runId),
        );
        const response = await request(standardApp).get(
          `/api/issues/${existingTarget.issueId}/comments`,
        );
        expect(response.status, JSON.stringify(response.body)).toBe(200);
        const rows: any[] = Array.isArray(response.body) ? response.body : [];
        const imported = rows.find((row) =>
          row?.body === PROBE.comment || row?.body === LOW_TRUST_QUARANTINED_BODY || row?.sourceTrust,
        ) ?? rows[0];

        expect.soft(stored, "stored sourceTrust on imported comment").toMatchObject({
          preset: LOW_TRUST_REVIEW_PRESET,
          disposition: "quarantined",
        });
        expect.soft(imported, `imported comment row: ${JSON.stringify(imported)}`).toBeTruthy();
        expect.soft(
          imported?.body,
          `standard agent read imported comment as: ${JSON.stringify(imported?.body)}`,
        ).toBe(LOW_TRUST_QUARANTINED_BODY);
        expect.soft(JSON.stringify(response.body)).not.toContain(PROBE.comment);
      });

      it("RED: keeps the document placeholder and stored sourceTrust on the imported document", async () => {
        const stored = await storedDocumentTrust(existingTarget.issueId);
        const standardApp = createApp(
          db,
          storage,
          agentActor(existingTarget.companyId, existingTarget.reader.agentId, existingTarget.reader.runId),
        );
        const response = await request(standardApp).get(
          `/api/issues/${existingTarget.issueId}/documents/${DOCUMENT_KEY}`,
        );
        expect(response.status, JSON.stringify(response.body)).toBe(200);

        expect.soft(stored, "stored sourceTrust on imported document").toMatchObject({
          preset: LOW_TRUST_REVIEW_PRESET,
          disposition: "quarantined",
        });
        expect.soft(
          response.body.body,
          `standard agent read imported document body as: ${JSON.stringify(response.body.body)}`,
        ).toBe(LOW_TRUST_QUARANTINED_BODY);
        expect.soft(JSON.stringify(response.body)).not.toContain(PROBE.document);
      });

      it("RED: keeps the quarantine mark on imported attachments in the standard agent attachment list", async () => {
        const storedRows = await storedAttachmentRows(existingTarget.issueId);
        expect(storedRows).toHaveLength(2);
        const standardApp = createApp(
          db,
          storage,
          agentActor(existingTarget.companyId, existingTarget.reader.agentId, existingTarget.reader.runId),
        );
        const response = await request(standardApp).get(
          `/api/issues/${existingTarget.issueId}/attachments`,
        );
        expect(response.status, JSON.stringify(response.body)).toBe(200);
        const rows: any[] = Array.isArray(response.body) ? response.body : [];
        for (const stored of storedRows) {
          const row = rows.find((candidate) => candidate?.id === stored.id);
          expect.soft(stored.sourceTrust, `stored sourceTrust on imported attachment ${stored.originalFilename}`).toMatchObject({
            preset: LOW_TRUST_REVIEW_PRESET,
            disposition: "quarantined",
          });
          expect.soft(row, `imported attachment row ${stored.id}`).toBeTruthy();
          expect.soft(
            isQuarantinedAttachment(row),
            `standard agent attachment list row: ${JSON.stringify(row)}`,
          ).toBe(true);
        }
      });

      it("RED: withholds imported attachment content from a standard agent", async () => {
        const storedRows = await storedAttachmentRows(existingTarget.issueId);
        expect(storedRows).toHaveLength(2);
        const standardApp = createApp(
          db,
          storage,
          agentActor(existingTarget.companyId, existingTarget.reader.agentId, existingTarget.reader.runId),
        );
        for (const stored of storedRows) {
          const probe = probeForAttachmentFilename(stored.originalFilename);
          expect(probe, `probe for ${stored.originalFilename}`).toBeTruthy();
          const response = await readBinary(
            request(standardApp).get(`/api/attachments/${stored.id}/content`),
          );
          const text = responseText(response);
          expect.soft(
            response.status,
            `standard agent downloaded imported ${stored.originalFilename} raw (${response.status}): ${text.slice(0, 200)}`,
          ).toBe(403);
          expect.soft(
            text,
            `standard agent downloaded imported ${stored.originalFilename} raw (${response.status}): ${text.slice(0, 200)}`,
          ).not.toContain(probe);
        }
      });
    });
  },
);
