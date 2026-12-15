import { randomUUID } from "node:crypto";
import { afterAll, afterEach, beforeAll, beforeEach, describe, expect, it, vi } from "vitest";
import { eq } from "drizzle-orm";
import {
  agents,
  companies,
  createDb,
  EMBEDDED_POSTGRES_TEST_TIMEOUT_MS,
  environmentLeases,
  heartbeatRuns,
  issueRecoveryActions,
  issues,
  nativeRunFinalizations,
} from "@paperclipai/db";
import { startEmbeddedPostgresTestDatabase } from "../../__tests__/helpers/embedded-postgres.js";
import { requestProviderLimitResumeRetry, NATIVE_PROVIDER_USAGE_LIMIT } from "./provider-limit-resume.js";
import { resetAbandonedNativeOwnerReleaseForTests } from "./native-failed-run-owner-release.js";

import * as controllerProcess from "../controller-process-identity.js";

describe("a provider-limit reset never asks for the Retry of a run a person stopped", () => {
  let temporary: Awaited<ReturnType<typeof startEmbeddedPostgresTestDatabase>> | null = null;
  let db: ReturnType<typeof createDb>;
  let companyId: string;
  let agentId: string;

  beforeAll(async () => {
    temporary = await startEmbeddedPostgresTestDatabase("paperclip-native-owner-release-");
    db = createDb(temporary.connectionString);
  }, EMBEDDED_POSTGRES_TEST_TIMEOUT_MS);
  afterAll(async () => temporary?.cleanup());
  // The release deadline is instance-wide; keep each case's rows to itself.
  afterEach(async () => {
    resetAbandonedNativeOwnerReleaseForTests();
    await db.delete(environmentLeases);
    await db.delete(nativeRunFinalizations);
  });

  beforeEach(async () => {
    companyId = randomUUID();
    agentId = randomUUID();
    await db.insert(companies).values({ id: companyId, name: "Owner release", issuePrefix: `OR${companyId.slice(0, 6)}` });
    await db.insert(agents).values({ id: agentId, companyId, name: "Resume agent", adapterType: "codex_local", status: "running" });
  });

  async function nativeRun(input: {
    status: string;
    errorCode?: string;
    error?: string;
    coordinator: Partial<typeof nativeRunFinalizations.$inferInsert>;
    runId?: string;
  }) {
    const issueId = randomUUID();
    const runId = input.runId ?? randomUUID();
    await db.insert(issues).values({ id: issueId, companyId, title: "Resume the native run", status: "in_progress",
      assigneeAgentId: agentId, workMode: "standard" });
    await db.insert(heartbeatRuns).values({
      id: runId, companyId, agentId, nativeIssueId: issueId, status: input.status, runtimeMode: "native",
      runtimeModeResolvedAt: new Date(), contextSnapshot: { issueId },
      startedAt: new Date(), finishedAt: input.status === "running" ? null : new Date(),
      errorCode: input.errorCode ?? null, error: input.error ?? null,
      runnerProfileJson: {
        mode: "native",
        nativeExecutionInput: { schema: "paperclip.native-execution-input.v1", binding: { runId } },
        sessionCheckpoint: { backendKind: "codex_app_server", sessionId: "persisted-session", identity: { runId },
          providerSessionId: "provider-session", activeTurnId: "active-turn" },
      },
    });
    const current = await controllerProcess.currentControllerProcess();
    expect(current.hostHash).not.toBe("unknown");
    await db.insert(nativeRunFinalizations).values({ runId, companyId, issueId, phase: "observed", attempt: 1,
      controllerHostHash: current.hostHash, ...input.coordinator } as typeof nativeRunFinalizations.$inferInsert);
    return { runId, issueId };
  }

  const coordinator = async (runId: string) =>
    (await db.select().from(nativeRunFinalizations).where(eq(nativeRunFinalizations.runId, runId)))[0]!;


  async function waiting(resultJson?: Record<string, unknown>) {
    const made = await nativeRun({ status: "failed", errorCode: NATIVE_PROVIDER_USAGE_LIMIT, error: "usage limit",
      coordinator: { phase: "terminal_failure", recoveryState: "blocked" } });
    if (resultJson) await db.update(heartbeatRuns).set({ resultJson }).where(eq(heartbeatRuns.id, made.runId));
    const [action] = await db.insert(issueRecoveryActions).values({ companyId, sourceIssueId: made.issueId, kind: "active_run_watchdog",
      ownerType: "board", nextAction: "Retry when capacity is available", cause: NATIVE_PROVIDER_USAGE_LIMIT, fingerprint: randomUUID(), status: "active", wakePolicy: null,
      evidence: { runId: made.runId } } as typeof issueRecoveryActions.$inferInsert).returning();
    return action!.id;
  }

  it.each([
    ["a Stop of the waiting run (startupCancellation by the board, retry cancellation)", { startupCancellation: { requestedAt: new Date().toISOString(),
      requestedBy: { type: "board", userId: "operator" }, retryCancellation: true } }],
    ["a turn-only Stop", { personStop: { requestedAt: new Date().toISOString() } }],
  ])("%s: no Retry is requested at the reset", async (_name, resultJson) => {
    const actionId = await waiting(resultJson);
    expect(await requestProviderLimitResumeRetry(db, { companyId, actionId })).toEqual({ requested: false, reason: "stopped_by_person" });
  });

  it("a waiting run nobody stopped is still considered for its Retry", async () => {
    const actionId = await waiting();
    expect(await requestProviderLimitResumeRetry(db, { companyId, actionId })).not.toEqual({ requested: false, reason: "stopped_by_person" });
  });
});
