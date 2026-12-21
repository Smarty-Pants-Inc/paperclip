import { randomUUID } from "node:crypto";
import { eq } from "drizzle-orm";
import { afterAll, beforeAll, describe, expect, it } from "vitest";
import {
  agents,
  authUsers,
  companies,
  createDb,
  documentRevisions,
  documents,
  heartbeatRuns,
  issueDocuments,
  issues,
  projects,
} from "@paperclipai/db";
import { LOW_TRUST_REVIEW_PRESET, type SourceTrustMetadata } from "@paperclipai/shared";
import {
  LOW_TRUST_QUARANTINED_BODY,
  buildLowTrustSourceTrust,
  buildPromotedSourceTrust,
} from "../source-trust.js";
import { PaperclipRunnerToolAuthority } from "./paperclip-runner-tool-authority.js";
import {
  getEmbeddedPostgresTestSupport,
  startEmbeddedPostgresTestDatabase,
} from "../../__tests__/helpers/embedded-postgres.js";

const embeddedPostgresSupport = await getEmbeddedPostgresTestSupport();
const describeEmbeddedPostgres = embeddedPostgresSupport.supported ? describe : describe.skip;

type RevisionSeed = {
  body: string;
  title?: string;
  changeSummary?: string | null;
  createdByAgentId?: string | null;
  createdByUserId?: string | null;
  createdByRunId?: string | null;
  at?: Date;
};

describeEmbeddedPostgres("document revision source trust", () => {
  let db!: ReturnType<typeof createDb>;
  let tempDb: Awaited<ReturnType<typeof startEmbeddedPostgresTestDatabase>> | null = null;

  beforeAll(async () => {
    tempDb = await startEmbeddedPostgresTestDatabase("paperclip-document-revision-trust-");
    db = createDb(tempDb.connectionString);
  }, 20_000);

  afterAll(async () => {
    await tempDb?.cleanup();
  });

  async function createScenario() {
    const companyId = randomUUID();
    const prefix = `DR${randomUUID().slice(0, 6).toUpperCase()}`;
    await db.insert(companies).values({
      id: companyId,
      name: `Document revision trust ${prefix}`,
      issuePrefix: prefix,
      issueCounter: 1,
    });
    const [project] = await db
      .insert(projects)
      .values({ companyId, name: "Document revision trust project", status: "in_progress" })
      .returning();
    const createAgent = async (name: string, permissions: Record<string, unknown> = {}) => db
      .insert(agents)
      .values({
        companyId,
        name,
        role: "engineer",
        adapterType: "paperclip_runner",
        adapterConfig: { provider: "codex" },
        runtimeConfig: {},
        status: "active",
        permissions,
      })
      .returning()
      .then(rows => rows[0]!);
    const reader = await createAgent("Reader");
    const trustedWriter = await createAgent("Trusted writer");
    const lowTrustWriter = await createAgent("Low-trust writer", {
      trustPreset: LOW_TRUST_REVIEW_PRESET,
      authorizationPolicy: {
        trustPreset: LOW_TRUST_REVIEW_PRESET,
        trustBoundary: {
          mode: LOW_TRUST_REVIEW_PRESET,
          companyId,
          projectIds: [project!.id],
        },
      },
    });
    const [issue] = await db
      .insert(issues)
      .values({
        companyId,
        projectId: project!.id,
        issueNumber: 1,
        identifier: `${prefix}-1`,
        title: "Judge each document revision by its own provenance",
        status: "in_progress",
        workMode: "standard",
        assigneeAgentId: reader.id,
      })
      .returning();
    const createRun = async (agentId: string) => db
      .insert(heartbeatRuns)
      .values({
        companyId,
        agentId,
        status: "running",
        runtimeMode: "native",
        nativeIssueId: issue!.id,
        invocationSource: "assignment",
        triggerDetail: "system",
        contextSnapshot: { issueId: issue!.id },
      })
      .returning()
      .then(rows => rows[0]!);
    const readerRun = await createRun(reader.id);
    const trustedRun = await createRun(trustedWriter.id);
    const lowTrustRun = await createRun(lowTrustWriter.id);
    await db
      .update(issues)
      .set({ assigneeAgentId: reader.id, executionRunId: readerRun.id })
      .where(eq(issues.id, issue!.id));

    const boardUserId = randomUUID();
    await db.insert(authUsers).values({
      id: boardUserId,
      name: "Board reviewer",
      email: `${boardUserId}@example.test`,
      createdAt: new Date(),
      updatedAt: new Date(),
    });

    const authority = new PaperclipRunnerToolAuthority(db, {
      companyId,
      agentId: reader.id,
      issueId: issue!.id,
      runId: readerRun.id,
    });

    async function insertDocument(input: {
      key: string;
      revisions: RevisionSeed[];
      sourceTrust?: SourceTrustMetadata | null;
    }) {
      const [document] = await db
        .insert(documents)
        .values({
          companyId,
          title: "Synthetic document",
          latestBody: input.revisions[0]!.body,
          latestRevisionNumber: input.revisions.length,
          sourceTrust: input.sourceTrust ?? null,
        })
        .returning();
      const revisions = await db
        .insert(documentRevisions)
        .values(input.revisions.map((revision, index) => ({
          companyId,
          documentId: document!.id,
          revisionNumber: index + 1,
          title: revision.title ?? `Revision ${index + 1}`,
          format: "markdown",
          body: revision.body,
          changeSummary: revision.changeSummary ?? `Summary ${index + 1}`,
          createdByAgentId: revision.createdByAgentId ?? null,
          createdByUserId: revision.createdByUserId ?? null,
          createdByRunId: revision.createdByRunId ?? null,
          createdAt: revision.at ?? new Date(),
        })))
        .returning();
      const latest = revisions[revisions.length - 1]!;
      await db
        .update(documents)
        .set({ latestRevisionId: latest.id, latestBody: latest.body })
        .where(eq(documents.id, document!.id));
      await db.insert(issueDocuments).values({
        companyId,
        issueId: issue!.id,
        documentId: document!.id,
        key: input.key,
      });
      return { document: document!, revisions };
    }

    async function readRevisions(key: string) {
      const result = (await authority.execute({
        tool: "list_document_revisions",
        callId: randomUUID(),
        arguments: { key },
      })) as {
        revisions: Array<{
          id: string;
          revisionNumber: number;
          body: string;
          title: string | null;
          changeSummary: string | null;
        }>;
      };
      return result.revisions;
    }

    async function readDocuments() {
      const result = (await authority.execute({
        tool: "list_documents",
        callId: randomUUID(),
        arguments: {},
      })) as {
        documents: Array<{
          key: string;
          id: string;
          title: string | null;
          body: string;
          sourceTrust: unknown;
        }>;
      };
      return result.documents;
    }

    return {
      companyId,
      issue: issue!,
      reader,
      trustedWriter,
      lowTrustWriter,
      readerRun,
      trustedRun,
      lowTrustRun,
      boardUserId,
      authority,
      insertDocument,
      readRevisions,
      readDocuments,
    };
  }

  it("redacts a quarantined historical revision while keeping the later trusted revision visible", async () => {
    const fixture = await createScenario();
    await fixture.insertDocument({
      key: "low-then-trusted",
      revisions: [
        {
          body: "LOW_TRUST_FIRST_REVISION",
          createdByAgentId: fixture.lowTrustWriter.id,
          createdByRunId: fixture.lowTrustRun.id,
        },
        {
          body: "TRUSTED_SECOND_REVISION",
          createdByAgentId: fixture.trustedWriter.id,
          createdByRunId: fixture.trustedRun.id,
        },
      ],
    });

    const revisions = await fixture.readRevisions("low-then-trusted");
    const lowTrust = revisions.find(revision => revision.revisionNumber === 1)!;
    const trusted = revisions.find(revision => revision.revisionNumber === 2)!;
    expect(lowTrust).toMatchObject({
      body: LOW_TRUST_QUARANTINED_BODY,
      title: null,
      changeSummary: null,
    });
    expect(trusted).toMatchObject({
      body: "TRUSTED_SECOND_REVISION",
      title: "Revision 2",
      changeSummary: "Summary 2",
    });
  });

  it("keeps an earlier trusted revision visible when a later low-trust revision quarantines the document", async () => {
    const fixture = await createScenario();
    const { document } = await fixture.insertDocument({
      key: "trusted-then-low",
      revisions: [
        {
          body: "TRUSTED_FIRST_REVISION",
          createdByAgentId: fixture.trustedWriter.id,
          createdByRunId: fixture.trustedRun.id,
        },
        {
          body: "LOW_TRUST_SECOND_REVISION",
          createdByAgentId: fixture.lowTrustWriter.id,
          createdByRunId: fixture.lowTrustRun.id,
        },
      ],
    });
    await db
      .update(documents)
      .set({
        sourceTrust: buildLowTrustSourceTrust({
          issueId: fixture.issue.id,
          runId: fixture.lowTrustRun.id,
          agentId: fixture.lowTrustWriter.id,
        }),
      })
      .where(eq(documents.id, document.id));

    const revisions = await fixture.readRevisions("trusted-then-low");
    const trusted = revisions.find(revision => revision.revisionNumber === 1)!;
    const lowTrust = revisions.find(revision => revision.revisionNumber === 2)!;
    expect(trusted).toMatchObject({
      body: "TRUSTED_FIRST_REVISION",
      title: "Revision 1",
      changeSummary: "Summary 1",
    });
    expect(lowTrust).toMatchObject({
      body: LOW_TRUST_QUARANTINED_BODY,
      title: null,
      changeSummary: null,
    });
  });

  it("keeps a promoted document revision visible", async () => {
    const fixture = await createScenario();
    const { document } = await fixture.insertDocument({
      key: "promoted-revision",
      revisions: [{
        body: "PROMOTED_REVISION_BODY",
        createdByAgentId: fixture.lowTrustWriter.id,
        createdByRunId: fixture.lowTrustRun.id,
      }],
    });
    await db
      .update(documents)
      .set({
        sourceTrust: buildPromotedSourceTrust({
          sourceIssueId: fixture.issue.id,
          sourceArtifactKind: "document",
          sourceArtifactId: document.id,
          promotedByActorType: "user",
          promotedByActorId: fixture.boardUserId,
        }),
      })
      .where(eq(documents.id, document.id));

    const [revision] = await fixture.readRevisions("promoted-revision");
    expect(revision).toMatchObject({
      body: "PROMOTED_REVISION_BODY",
      title: "Revision 1",
      changeSummary: "Summary 1",
    });
  });

  it("judges revisions by provenance when the document has no source trust", async () => {
    const fixture = await createScenario();
    await fixture.insertDocument({
      key: "no-document-source-trust",
      sourceTrust: null,
      revisions: [
        {
          body: "TRUSTED_WITHOUT_DOCUMENT_TRUST",
          createdByAgentId: fixture.trustedWriter.id,
          createdByRunId: fixture.trustedRun.id,
        },
      ],
    });

    const [revision] = await fixture.readRevisions("no-document-source-trust");
    expect(revision).toMatchObject({
      body: "TRUSTED_WITHOUT_DOCUMENT_TRUST",
      title: "Revision 1",
      changeSummary: "Summary 1",
    });
  });

  it("keeps a board user's later revision visible while the earlier low-trust revision stays quarantined", async () => {
    const fixture = await createScenario();
    await fixture.insertDocument({
      key: "low-then-board-user",
      sourceTrust: null,
      revisions: [
        {
          body: "LOW_TRUST_HISTORY_REVISION",
          createdByAgentId: fixture.lowTrustWriter.id,
          createdByRunId: fixture.lowTrustRun.id,
        },
        {
          body: "BOARD_USER_REVISION",
          createdByUserId: fixture.boardUserId,
        },
      ],
    });

    const revisions = await fixture.readRevisions("low-then-board-user");
    const lowTrust = revisions.find(revision => revision.revisionNumber === 1)!;
    const boardUser = revisions.find(revision => revision.revisionNumber === 2)!;
    expect(lowTrust).toMatchObject({
      body: LOW_TRUST_QUARANTINED_BODY,
      title: null,
      changeSummary: null,
    });
    expect(boardUser).toMatchObject({
      body: "BOARD_USER_REVISION",
      title: "Revision 2",
      changeSummary: "Summary 2",
    });
  });

  it("RED: list_documents redacts a latest low-trust revision when the document has no source trust, and keeps low-trust and trusted readers raw", async () => {
    const fixture = await createScenario();
    await fixture.insertDocument({
      key: "low-trust-list-document",
      sourceTrust: null,
      revisions: [{
        body: "LOW_TRUST_LIST_DOCUMENT_BODY",
        createdByAgentId: fixture.lowTrustWriter.id,
        createdByRunId: fixture.lowTrustRun.id,
      }],
    });
    await fixture.insertDocument({
      key: "trusted-list-document",
      sourceTrust: null,
      revisions: [{
        body: "TRUSTED_LIST_DOCUMENT_BODY",
        createdByAgentId: fixture.trustedWriter.id,
        createdByRunId: fixture.trustedRun.id,
      }],
    });

    const documents = await fixture.readDocuments();
    const quarantined = documents.find(document => document.key === "low-trust-list-document");
    const trusted = documents.find(document => document.key === "trusted-list-document");
    expect(quarantined).toMatchObject({
      key: "low-trust-list-document",
      title: null,
      body: LOW_TRUST_QUARANTINED_BODY,
    });
    expect(JSON.stringify(quarantined)).not.toContain("LOW_TRUST_LIST_DOCUMENT_BODY");
    expect(trusted).toMatchObject({
      key: "trusted-list-document",
      title: "Synthetic document",
      body: "TRUSTED_LIST_DOCUMENT_BODY",
    });

    await db
      .update(issues)
      .set({
        assigneeAgentId: fixture.lowTrustWriter.id,
        executionRunId: fixture.lowTrustRun.id,
        checkoutRunId: fixture.lowTrustRun.id,
      })
      .where(eq(issues.id, fixture.issue.id));
    const lowTrustAuthority = new PaperclipRunnerToolAuthority(db, {
      companyId: fixture.companyId,
      agentId: fixture.lowTrustWriter.id,
      issueId: fixture.issue.id,
      runId: fixture.lowTrustRun.id,
    });
    const lowTrustResult = (await lowTrustAuthority.execute({
      tool: "list_documents",
      callId: randomUUID(),
      arguments: {},
    })) as { documents: Array<{ key: string; body: string }> };
    expect(
      lowTrustResult.documents.find(document => document.key === "low-trust-list-document")?.body,
    ).toBe("LOW_TRUST_LIST_DOCUMENT_BODY");
  });
});
