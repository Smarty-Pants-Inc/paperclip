import { randomUUID } from "node:crypto";
import { eq } from "drizzle-orm";
import { afterAll, beforeAll, describe, expect, it } from "vitest";
import {
  agents,
  companies,
  createDb,
  documents,
  heartbeatRuns,
  issues,
  projects,
} from "@paperclipai/db";
import { LOW_TRUST_REVIEW_PRESET } from "@paperclipai/shared";
import {
  getEmbeddedPostgresTestSupport,
  startEmbeddedPostgresTestDatabase,
  type EmbeddedPostgresTestDatabase,
} from "./helpers/embedded-postgres.js";
import { documentService } from "../services/documents.js";
import {
  LOW_TRUST_QUARANTINED_BODY,
  buildPromotedSourceTrust,
  buildSourceTrustReader,
  type SourceTrustReader,
} from "../services/source-trust.js";

const embeddedPostgresSupport = await getEmbeddedPostgresTestSupport();
const describeEmbeddedPostgres = embeddedPostgresSupport.supported
  ? describe
  : describe.skip;

let temporary: EmbeddedPostgresTestDatabase | null = null;
let db: ReturnType<typeof createDb>;

type Scenario = {
  companyId: string;
  projectId: string;
  issueId: string;
  reader: { agentId: string; runId: string };
  trustedWriter: { agentId: string; runId: string };
  lowTrustWriter: { agentId: string; runId: string };
  readers: {
    board: SourceTrustReader;
    lowTrust: SourceTrustReader;
    standard: SourceTrustReader;
  };
};

async function createScenario(): Promise<Scenario> {
  const companyId = randomUUID();
  const projectId = randomUUID();
  const issueId = randomUUID();
  const prefix = `DR${companyId.slice(0, 6).toUpperCase()}`;
  await db.insert(companies).values({
    id: companyId,
    name: `Document reader trust ${prefix}`,
    issuePrefix: prefix,
    issueCounter: 1,
  });
  await db.insert(projects).values({
    id: projectId,
    companyId,
    name: "Document reader trust project",
    status: "in_progress",
  });
  const createAgent = (name: string, permissions: Record<string, unknown> = {}) =>
    db
      .insert(agents)
      .values({
        companyId,
        name,
        role: "engineer",
        adapterType: "process",
        adapterConfig: {},
        runtimeConfig: {},
        permissions,
        status: "active",
      })
      .returning()
      .then((rows) => rows[0]!);
  const reader = await createAgent("Standard reader");
  const trustedWriter = await createAgent("Trusted writer");
  const lowTrustWriter = await createAgent("Low-trust writer", {
    trustPreset: LOW_TRUST_REVIEW_PRESET,
    authorizationPolicy: {
      trustPreset: LOW_TRUST_REVIEW_PRESET,
      trustBoundary: {
        mode: LOW_TRUST_REVIEW_PRESET,
        companyId,
        projectIds: [projectId],
      },
    },
  });
  const [issue] = await db
    .insert(issues)
    .values({
      id: issueId,
      companyId,
      projectId,
      title: "Per-revision document trust",
      status: "in_progress",
      workMode: "standard",
      assigneeAgentId: reader.id,
    })
    .returning();
  const createRun = (agentId: string) =>
    db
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
      .then((rows) => rows[0]!);
  const readerRun = await createRun(reader.id);
  const trustedRun = await createRun(trustedWriter.id);
  const lowTrustRun = await createRun(lowTrustWriter.id);

  const readers = {
    board: await buildSourceTrustReader({
      db,
      issue: issue!,
      actor: { actorType: "user", actorId: "board-user", agentId: null, runId: null },
    }),
    lowTrust: await buildSourceTrustReader({
      db,
      issue: issue!,
      actor: {
        actorType: "agent",
        actorId: lowTrustWriter.id,
        agentId: lowTrustWriter.id,
        runId: lowTrustRun.id,
      },
    }),
    standard: await buildSourceTrustReader({
      db,
      issue: issue!,
      actor: {
        actorType: "agent",
        actorId: reader.id,
        agentId: reader.id,
        runId: readerRun.id,
      },
    }),
  };

  return {
    companyId,
    projectId,
    issueId,
    reader: { agentId: reader.id, runId: readerRun.id },
    trustedWriter: { agentId: trustedWriter.id, runId: trustedRun.id },
    lowTrustWriter: { agentId: lowTrustWriter.id, runId: lowTrustRun.id },
    readers,
  };
}

describeEmbeddedPostgres("low-trust document reader trust", () => {
  beforeAll(async () => {
    temporary = await startEmbeddedPostgresTestDatabase(
      "low-trust-document-reader-trust-",
    );
    db = createDb(temporary.connectionString);
  }, 90_000);

  afterAll(async () => {
    await temporary?.cleanup();
  });

  it("shows a trusted latest revision after an older quarantined revision and redacts the old revision in the list", async () => {
    const f = await createScenario();
    const svc = documentService(db);
    const first = await svc.upsertIssueDocument({
      issueId: f.issueId,
      key: "low-then-trusted",
      title: "Low trust first",
      format: "markdown",
      body: "LOW_TRUST_FIRST_REVISION",
      changeSummary: "Low-trust summary",
      createdByAgentId: f.lowTrustWriter.agentId,
      createdByRunId: f.lowTrustWriter.runId,
    });
    const second = await svc.upsertIssueDocument({
      issueId: f.issueId,
      key: "low-then-trusted",
      title: "Trusted latest",
      format: "markdown",
      body: "TRUSTED_SECOND_REVISION",
      changeSummary: "Trusted summary",
      baseRevisionId: first.document.latestRevisionId,
      createdByAgentId: f.trustedWriter.agentId,
      createdByRunId: f.trustedWriter.runId,
    });

    const current = await svc.getIssueDocumentByKey(
      f.issueId,
      "low-then-trusted",
      f.readers.standard,
    );
    expect(current).toMatchObject({
      title: "Trusted latest",
      body: "TRUSTED_SECOND_REVISION",
      latestRevisionId: second.document.latestRevisionId,
    });

    const revisions = await svc.listIssueDocumentRevisions(
      f.issueId,
      "low-then-trusted",
      f.readers.standard,
    );
    const oldRevision = revisions.find((revision) => revision.revisionNumber === 1)!;
    const newRevision = revisions.find((revision) => revision.revisionNumber === 2)!;
    expect(oldRevision).toMatchObject({
      body: LOW_TRUST_QUARANTINED_BODY,
      title: null,
      changeSummary: null,
    });
    expect(newRevision).toMatchObject({
      body: "TRUSTED_SECOND_REVISION",
      title: "Trusted latest",
      changeSummary: "Trusted summary",
    });

    const oldPinned = await svc.getIssueDocumentRevision(
      f.issueId,
      "low-then-trusted",
      first.document.latestRevisionId!,
      f.readers.standard,
    );
    expect(oldPinned).toMatchObject({
      body: LOW_TRUST_QUARANTINED_BODY,
      title: null,
      changeSummary: null,
    });

    const boardCurrent = await svc.getIssueDocumentByKey(
      f.issueId,
      "low-then-trusted",
      f.readers.board,
    );
    expect(boardCurrent?.body).toBe("TRUSTED_SECOND_REVISION");
    const boardRevisions = await svc.listIssueDocumentRevisions(
      f.issueId,
      "low-then-trusted",
      f.readers.board,
    );
    expect(boardRevisions.find((revision) => revision.revisionNumber === 1)?.body)
      .toBe("LOW_TRUST_FIRST_REVISION");

    const lowTrustCurrent = await svc.getIssueDocumentByKey(
      f.issueId,
      "low-then-trusted",
      f.readers.lowTrust,
    );
    expect(lowTrustCurrent?.body).toBe("TRUSTED_SECOND_REVISION");
    const lowTrustRevisions = await svc.listIssueDocumentRevisions(
      f.issueId,
      "low-then-trusted",
      f.readers.lowTrust,
    );
    expect(lowTrustRevisions.find((revision) => revision.revisionNumber === 1)?.body)
      .toBe("LOW_TRUST_FIRST_REVISION");
  });

  it("redacts the current document and latest revision when a low-trust revision follows a trusted one", async () => {
    const f = await createScenario();
    const svc = documentService(db);
    const first = await svc.upsertIssueDocument({
      issueId: f.issueId,
      key: "trusted-then-low",
      title: "Trusted first",
      format: "markdown",
      body: "TRUSTED_FIRST_REVISION",
      changeSummary: "Trusted summary",
      createdByAgentId: f.trustedWriter.agentId,
      createdByRunId: f.trustedWriter.runId,
    });
    await svc.upsertIssueDocument({
      issueId: f.issueId,
      key: "trusted-then-low",
      title: "Low trust latest",
      format: "markdown",
      body: "LOW_TRUST_SECOND_REVISION",
      changeSummary: "Low-trust summary",
      baseRevisionId: first.document.latestRevisionId,
      createdByAgentId: f.lowTrustWriter.agentId,
      createdByRunId: f.lowTrustWriter.runId,
    });

    const current = await svc.getIssueDocumentByKey(
      f.issueId,
      "trusted-then-low",
      f.readers.standard,
    );
    expect(current).toMatchObject({
      title: null,
      body: LOW_TRUST_QUARANTINED_BODY,
    });
    expect(JSON.stringify(current)).not.toContain("LOW_TRUST_SECOND_REVISION");

    const revisions = await svc.listIssueDocumentRevisions(
      f.issueId,
      "trusted-then-low",
      f.readers.standard,
    );
    const oldRevision = revisions.find((revision) => revision.revisionNumber === 1)!;
    const newRevision = revisions.find((revision) => revision.revisionNumber === 2)!;
    expect(oldRevision).toMatchObject({
      body: "TRUSTED_FIRST_REVISION",
      title: "Trusted first",
      changeSummary: "Trusted summary",
    });
    expect(newRevision).toMatchObject({
      body: LOW_TRUST_QUARANTINED_BODY,
      title: null,
      changeSummary: null,
    });

    const currentPinned = await svc.getIssueDocumentRevision(
      f.issueId,
      "trusted-then-low",
      newRevision.id,
      f.readers.standard,
    );
    expect(currentPinned).toMatchObject({
      body: LOW_TRUST_QUARANTINED_BODY,
      title: null,
      changeSummary: null,
    });
  });

  it("keeps a promoted document revision visible to a higher-trust reader", async () => {
    const f = await createScenario();
    const svc = documentService(db);
    const saved = await svc.upsertIssueDocument({
      issueId: f.issueId,
      key: "promoted-revision",
      title: "Promoted plan",
      format: "markdown",
      body: "PROMOTED_REVISION_BODY",
      changeSummary: "Promoted summary",
      createdByAgentId: f.lowTrustWriter.agentId,
      createdByRunId: f.lowTrustWriter.runId,
    });
    await db
      .update(documents)
      .set({
        sourceTrust: buildPromotedSourceTrust({
          sourceIssueId: f.issueId,
          sourceArtifactKind: "document",
          sourceArtifactId: saved.document.id,
          promotedByActorType: "user",
          promotedByActorId: "board-user",
        }),
      })
      .where(eq(documents.id, saved.document.id));

    const current = await svc.getIssueDocumentByKey(
      f.issueId,
      "promoted-revision",
      f.readers.standard,
    );
    expect(current).toMatchObject({
      title: "Promoted plan",
      body: "PROMOTED_REVISION_BODY",
    });

    const revisions = await svc.listIssueDocumentRevisions(
      f.issueId,
      "promoted-revision",
      f.readers.standard,
    );
    expect(revisions).toHaveLength(1);
    expect(revisions[0]).toMatchObject({
      title: "Promoted plan",
      body: "PROMOTED_REVISION_BODY",
      changeSummary: "Promoted summary",
    });

    const pinned = await svc.getIssueDocumentRevision(
      f.issueId,
      "promoted-revision",
      saved.document.latestRevisionId!,
      f.readers.standard,
    );
    expect(pinned).toMatchObject({
      title: "Promoted plan",
      body: "PROMOTED_REVISION_BODY",
      changeSummary: "Promoted summary",
    });
  });
});
