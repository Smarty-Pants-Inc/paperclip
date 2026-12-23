import { randomUUID } from "node:crypto";
import { mkdtemp, rm } from "node:fs/promises";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { eq, inArray } from "drizzle-orm";
import express from "express";
import request from "supertest";
import { afterAll, beforeAll, describe, expect, it, vi } from "vitest";
import { agents, authUsers, companies, companyMemberships, createDb, heartbeatRuns } from "@paperclipai/db";
import { getEmbeddedPostgresTestSupport, startEmbeddedPostgresTestDatabase } from "./helpers/embedded-postgres.js";
import { errorHandler } from "../middleware/index.js";
import { agentRoutes } from "../routes/agents.js";
import { REDACTED_EVENT_VALUE, redactNativeResultText } from "../redaction.js";
import { createRunSecretRedactionRegistry } from "../services/run-secret-redaction.js";

// A native run stored before its result was masked on write keeps the agent's reported check as received. Every read
// that serves the run masks that stored copy as the write path now does; the stored row stays as it was.
// All values here are made up.
const PATTERN_SECRET = "q9Zt2Lw8Rk4Vn7Xb1Cy5Hd3Jf6Gm0Ps8Ta2Ue4Wo";
const BEARER_SECRET = "madeupbearer9X7c1Qp4Lz8";
const REGISTERED_SECRET = "pclp-made-up-registered-7f3k2q9z";
const quotedCheck = [
  "cat > /tmp/env.sh <<'EOF'",
  `export AWS_SECRET_ACCESS_KEY="${PATTERN_SECRET}"`,
  "export REGION=us-east-1",
  "EOF",
  `curl -H "Authorization: Bearer ${BEARER_SECRET}" https://example.test/health`,
].join("\n");

function storedBeforeWriteMasking() {
  const nativeResult = {
    schema: "paperclip.native-result.v1",
    summary: `Checked the deploy env with ${REGISTERED_SECRET}.`,
    reportedWorkDisposition: "completed",
    evidence: [],
    artifacts: [],
    verification: [{ commandOrCheck: quotedCheck, outcome: "passed" }],
  };
  return {
    summary: `Ran: ${quotedCheck}`,
    nativeResult,
    nativeTerminal: { runTerminalState: "completed", result: nativeResult },
    verificationCaveats: [{ check: quotedCheck, caveat: "unverified" }],
    ignoredAttentionRequests: [{ reason: `needs AWS_SECRET_ACCESS_KEY=${PATTERN_SECRET} to deploy` }],
    costUsd: 0.12,
  };
}

const ordinaryResult = {
  summary: "Updated the README and ran the tests.",
  nativeResult: {
    schema: "paperclip.native-result.v1",
    summary: "Updated the README and ran the tests.",
    reportedWorkDisposition: "completed",
    verification: [{ commandOrCheck: "pnpm test -- README", outcome: "passed" }],
  },
  costUsd: 0.03,
};

const externalDatabaseUrl = process.env.PAPERCLIP_SERVED_RESULT_MASKING_TEST_DATABASE_URL;
const support = externalDatabaseUrl ? { supported: true } : await getEmbeddedPostgresTestSupport();
const describeEmbeddedPostgres = support.supported ? describe : describe.skip;

describeEmbeddedPostgres("a run's stored result as served", { concurrent: false }, () => {
  let db!: ReturnType<typeof createDb>;
  let tempDb: Awaited<ReturnType<typeof startEmbeddedPostgresTestDatabase>> | null = null;
  let directory = "";

  beforeAll(async () => {
    directory = await mkdtemp(join(tmpdir(), "served-result-masking-"));
    vi.stubEnv("PAPERCLIP_HOME", directory);
    vi.stubEnv("PAPERCLIP_SECRETS_MASTER_KEY_FILE", join(directory, "master.key"));
    vi.stubEnv("PAPERCLIP_SECRETS_MASTER_KEY", "");
    if (!externalDatabaseUrl) tempDb = await startEmbeddedPostgresTestDatabase("served-result-masking-");
    db = createDb(externalDatabaseUrl ?? tempDb!.connectionString);
  }, 120_000);

  afterAll(async () => {
    await tempDb?.cleanup();
    vi.unstubAllEnvs();
    if (directory) await rm(directory, { recursive: true, force: true });
  });

  async function seed() {
    const companyId = randomUUID(), agentId = randomUUID(), userId = `owner-${randomUUID()}`;
    const [secretRunId, ordinaryRunId, maskedRunId] = [randomUUID(), randomUUID(), randomUUID()];
    await db.insert(companies).values({ id: companyId, name: "Served Mask", issuePrefix: `SM${companyId.slice(0, 4)}`,
      requireBoardApprovalForNewAgents: false });
    await db.insert(authUsers).values({ id: userId, name: "Owner", email: `${userId}@example.test`, emailVerified: true,
      createdAt: new Date(), updatedAt: new Date() });
    await db.insert(companyMemberships).values({ companyId, principalType: "user", principalId: userId, status: "active",
      membershipRole: "operator" });
    await db.insert(agents).values({ id: agentId, companyId, name: "Native", role: "engineer", adapterType: "process",
      adapterConfig: {}, runtimeConfig: {}, permissions: {} });
    const startedAt = new Date("2026-12-15T11:54:00.000Z"), finishedAt = new Date("2026-12-15T11:58:00.000Z");
    const run = (id: string, resultJson: Record<string, unknown>) => ({ id, companyId, agentId, scopeKind: "company" as const,
      issueId: null, invocationSource: "timer", status: "succeeded", runtimeMode: "native", startedAt, finishedAt,
      resultJson, contextSnapshot: { wakeReason: "heartbeat_timer" } });
    await db.insert(heartbeatRuns).values([
      run(secretRunId, storedBeforeWriteMasking()),
      run(ordinaryRunId, ordinaryResult),
      run(maskedRunId, redactNativeResultText(storedBeforeWriteMasking())),
    ]);
    await createRunSecretRedactionRegistry(db).register(companyId, secretRunId, REGISTERED_SECRET);
    return { companyId, userId, secretRunId, ordinaryRunId, maskedRunId };
  }

  function boardApp(companyId: string, userId: string) {
    const app = express();
    app.use(express.json());
    app.use((req, _res, next) => {
      req.actor = { type: "board", userId, companyIds: [companyId], source: "session", isInstanceAdmin: false };
      next();
    });
    app.use("/api", agentRoutes(db));
    app.use(errorHandler);
    return app;
  }

  const storedRows = (ids: string[]) => db.select({ id: heartbeatRuns.id, resultJson: heartbeatRuns.resultJson })
    .from(heartbeatRuns).where(inArray(heartbeatRuns.id, ids)).orderBy(heartbeatRuns.id);

  it("masks a pattern secret in a stored result on the run page and the run list, and leaves the row as stored", async () => {
    const f = await seed();
    const before = await storedRows([f.secretRunId, f.ordinaryRunId, f.maskedRunId]);
    const app = boardApp(f.companyId, f.userId);

    const detail = await request(app).get(`/api/heartbeat-runs/${f.secretRunId}`).expect(200);
    const list = await request(app).get(`/api/companies/${f.companyId}/heartbeat-runs`).expect(200);
    const listed = (list.body as Array<{ id: string; resultJson: unknown }>).find((run) => run.id === f.secretRunId);
    expect(listed).toBeDefined();

    // The run page serves the whole result; the list serves its summary fields.
    for (const served of [detail.body.resultJson, listed!.resultJson]) {
      const text = JSON.stringify(served);
      expect(text).not.toContain(PATTERN_SECRET);
      expect(text).not.toContain(BEARER_SECRET);
      expect(text).not.toContain(REGISTERED_SECRET);
      expect(text).toContain(REDACTED_EVENT_VALUE);
      expect((served as { summary: string }).summary).toContain("export REGION=us-east-1");
      expect((served as { costUsd: number }).costUsd).toBe(0.12);
    }
    const check = (detail.body.resultJson as { nativeResult: { verification: Array<{ commandOrCheck: string }> } })
      .nativeResult.verification[0]!.commandOrCheck;
    expect(check).toContain("export REGION=us-east-1");
    expect(check).toContain("https://example.test/health");

    // Nothing stored changed: the masked copy exists only in the response.
    expect(await storedRows([f.secretRunId, f.ordinaryRunId, f.maskedRunId])).toEqual(before);
    expect(JSON.stringify(before.find((row) => row.id === f.secretRunId)!.resultJson)).toContain(PATTERN_SECRET);
  });

  it("serves a result without secrets, and one masked on write, exactly as stored", async () => {
    const f = await seed();
    const app = boardApp(f.companyId, f.userId);
    const [stored] = await db.select({ resultJson: heartbeatRuns.resultJson }).from(heartbeatRuns)
      .where(eq(heartbeatRuns.id, f.maskedRunId));

    expect((await request(app).get(`/api/heartbeat-runs/${f.ordinaryRunId}`).expect(200)).body.resultJson)
      .toEqual(ordinaryResult);
    expect((await request(app).get(`/api/heartbeat-runs/${f.maskedRunId}`).expect(200)).body.resultJson)
      .toEqual(stored!.resultJson);
    const list = (await request(app).get(`/api/companies/${f.companyId}/heartbeat-runs`).expect(200)).body as
      Array<{ id: string; resultJson: unknown }>;
    expect(list.find((run) => run.id === f.ordinaryRunId)!.resultJson)
      .toEqual({ summary: ordinaryResult.summary, costUsd: ordinaryResult.costUsd });
    expect(list.find((run) => run.id === f.maskedRunId)!.resultJson)
      .toEqual({ summary: (stored!.resultJson as { summary: string }).summary, costUsd: 0.12 });
  });
});
