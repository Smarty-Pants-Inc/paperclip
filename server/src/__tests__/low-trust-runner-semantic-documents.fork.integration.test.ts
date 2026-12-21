import { randomUUID } from "node:crypto";
import { eq } from "drizzle-orm";
import { afterAll, beforeAll, describe, expect, it } from "vitest";
import type { Db } from "@paperclipai/db";
import {
  agents,
  companies,
  createDb,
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
import { issueService } from "../services/issues.js";
import { LOW_TRUST_QUARANTINED_BODY } from "../services/source-trust.js";
import { PaperclipRunnerSemanticAuthority } from "../services/native-runtime/runner-semantic-authority.js";

const embeddedPostgresSupport = await getEmbeddedPostgresTestSupport();
const describeEmbeddedPostgres = embeddedPostgresSupport.supported
  ? describe
  : describe.skip;

if (!embeddedPostgresSupport.supported) {
  console.warn(
    `Skipping low-trust runner semantic document tests on this host: ${
      embeddedPostgresSupport.reason ?? "unsupported environment"
    }`,
  );
}

const DOCUMENT_CANARY = "QPROBE-SEM-81";
const COMMENT_CANARY = "QPROBE-SEM-81-COMMENT";
const DOCUMENT_KEY = "notes";

let temporary: EmbeddedPostgresTestDatabase | null = null;
let db: Db;

function lowTrustPolicy(companyId: string, projectId: string) {
  return {
    trustPreset: LOW_TRUST_REVIEW_PRESET,
    authorizationPolicy: {
      trustPreset: LOW_TRUST_REVIEW_PRESET,
      trustBoundary: {
        mode: LOW_TRUST_REVIEW_PRESET,
        companyId,
        projectIds: [projectId],
      },
    },
  };
}

type Fixture = {
  companyId: string;
  projectId: string;
  issueId: string;
  lowTrustAgentId: string;
  standardAgentId: string;
  lowTrustRunId: string;
  standardRunId: string;
};

async function fixture(): Promise<Fixture> {
  const companyId = randomUUID();
  const projectId = randomUUID();
  const issueId = randomUUID();
  const lowTrustAgentId = randomUUID();
  const standardAgentId = randomUUID();
  const lowTrustRunId = randomUUID();
  const standardRunId = randomUUID();
  const executionPolicy = lowTrustPolicy(companyId, projectId);

  await db.insert(companies).values({
    id: companyId,
    name: `Semantic trust ${companyId.slice(0, 8)}`,
    issuePrefix: `ST${companyId.slice(0, 6).toUpperCase()}`,
  });
  await db.insert(projects).values({
    id: projectId,
    companyId,
    name: "Semantic trust project",
    status: "in_progress",
  });
  await db.insert(agents).values([
    {
      id: lowTrustAgentId,
      companyId,
      name: "Low trust writer",
      role: "engineer",
      adapterType: "process",
      adapterConfig: {},
      runtimeConfig: {},
      permissions: executionPolicy,
      status: "active",
    },
    {
      id: standardAgentId,
      companyId,
      name: "Standard reader",
      role: "engineer",
      adapterType: "process",
      adapterConfig: {},
      runtimeConfig: {},
      permissions: {},
      status: "active",
    },
  ]);
  await db.insert(issues).values({
    id: issueId,
    companyId,
    projectId,
    title: "Shared review task",
    status: "in_progress",
    workMode: "standard",
    assigneeAgentId: lowTrustAgentId,
  });
  await db.insert(heartbeatRuns).values([
    {
      id: lowTrustRunId,
      companyId,
      agentId: lowTrustAgentId,
      status: "running",
      runtimeMode: "native",
      nativeIssueId: issueId,
      invocationSource: "assignment",
      triggerDetail: "system",
      contextSnapshot: { issueId, executionPolicy },
    },
    {
      id: standardRunId,
      companyId,
      agentId: standardAgentId,
      status: "running",
      runtimeMode: "native",
      nativeIssueId: issueId,
      invocationSource: "assignment",
      triggerDetail: "system",
      contextSnapshot: { issueId },
    },
  ]);
  await db
    .update(issues)
    .set({ executionRunId: lowTrustRunId })
    .where(eq(issues.id, issueId));

  const saved = await documentService(db).upsertIssueDocument({
    issueId,
    key: DOCUMENT_KEY,
    title: "Notes",
    format: "markdown",
    body: DOCUMENT_CANARY,
    createdByAgentId: lowTrustAgentId,
    createdByRunId: lowTrustRunId,
  });
  expect(saved.document.sourceTrust).toMatchObject({
    preset: LOW_TRUST_REVIEW_PRESET,
    disposition: "quarantined",
  });

  const comment = await issueService(db).addComment(
    issueId,
    COMMENT_CANARY,
    { agentId: lowTrustAgentId, runId: lowTrustRunId },
    { authorizationReason: "internal_agent_write" },
  );
  expect(comment.sourceTrust).toMatchObject({
    preset: LOW_TRUST_REVIEW_PRESET,
    disposition: "quarantined",
  });

  return {
    companyId,
    projectId,
    issueId,
    lowTrustAgentId,
    standardAgentId,
    lowTrustRunId,
    standardRunId,
  };
}

function authority(f: Fixture, reader: "low-trust" | "standard") {
  const lowTrust = reader === "low-trust";
  return new PaperclipRunnerSemanticAuthority(db, {
    companyId: f.companyId,
    issueId: f.issueId,
    agentId: lowTrust ? f.lowTrustAgentId : f.standardAgentId,
    runId: lowTrust ? f.lowTrustRunId : f.standardRunId,
  });
}

function dispatch(
  f: Fixture,
  semantic: PaperclipRunnerSemanticAuthority,
  runId: string,
  operationId: "get_task_history" | "read_document" | "list_document_revisions",
  input: Record<string, unknown>,
) {
  return semantic.dispatch({
    callId: randomUUID(),
    operationId,
    input,
    correlation: {
      runId,
      normalizedSessionId: randomUUID(),
      turnId: "turn",
      itemId: "item",
    },
  });
}

async function handTaskToStandardReader(f: Fixture) {
  await db
    .update(issues)
    .set({
      assigneeAgentId: f.standardAgentId,
      executionRunId: f.standardRunId,
    })
    .where(eq(issues.id, f.issueId));
}

describeEmbeddedPostgres("low-trust runner semantic document reads", () => {
  beforeAll(async () => {
    temporary = await startEmbeddedPostgresTestDatabase("low-trust-semantic-docs-");
    db = createDb(temporary.connectionString);
  }, 90_000);

  afterAll(async () => {
    await temporary?.cleanup();
  });

  it("control: L's own low-trust run reads QPROBE-SEM-81 raw", async () => {
    const f = await fixture();
    const semantic = authority(f, "low-trust");

    const document = await dispatch(f, semantic, f.lowTrustRunId, "read_document", {
      key: DOCUMENT_KEY,
    });
    expect(document).toMatchObject({ ok: true });
    expect(JSON.stringify(document)).toContain(DOCUMENT_CANARY);

    const revisions = await dispatch(
      f,
      semantic,
      f.lowTrustRunId,
      "list_document_revisions",
      { key: DOCUMENT_KEY },
    );
    expect(revisions).toMatchObject({ ok: true });
    expect(JSON.stringify(revisions)).toContain(DOCUMENT_CANARY);
  });

  it("control: S's run reading L's quarantined comment through the same authority gets the placeholder", async () => {
    const f = await fixture();
    await handTaskToStandardReader(f);
    const semantic = authority(f, "standard");

    const history = await dispatch(f, semantic, f.standardRunId, "get_task_history", {});
    expect(history).toMatchObject({
      ok: true,
      value: {
        comments: [
          expect.objectContaining({
            body: LOW_TRUST_QUARANTINED_BODY,
            sourceTrust: expect.objectContaining({
              preset: LOW_TRUST_REVIEW_PRESET,
              disposition: "quarantined",
            }),
          }),
        ],
      },
    });
    expect(JSON.stringify(history)).not.toContain(COMMENT_CANARY);
  });

  it("RED: S's read_document has no QPROBE-SEM-81", async () => {
    const f = await fixture();
    await handTaskToStandardReader(f);
    const semantic = authority(f, "standard");

    const document = await dispatch(f, semantic, f.standardRunId, "read_document", {
      key: DOCUMENT_KEY,
    });
    expect(document).toMatchObject({ ok: true });
    expect(JSON.stringify(document)).not.toContain(DOCUMENT_CANARY);
  });

  it("RED: S's list_document_revisions has no QPROBE-SEM-81", async () => {
    const f = await fixture();
    await handTaskToStandardReader(f);
    const semantic = authority(f, "standard");

    const revisions = await dispatch(
      f,
      semantic,
      f.standardRunId,
      "list_document_revisions",
      { key: DOCUMENT_KEY },
    );
    expect(revisions).toMatchObject({ ok: true });
    expect(JSON.stringify(revisions)).not.toContain(DOCUMENT_CANARY);
  });
});
