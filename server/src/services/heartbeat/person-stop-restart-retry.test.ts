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
  issues,
  nativeRunFinalizations,
} from "@paperclipai/db";
import { startEmbeddedPostgresTestDatabase } from "../../__tests__/helpers/embedded-postgres.js";
import { requestInterruptedNativeTurnRetry } from "./restart-interrupted-turn.js";
import { resetAbandonedNativeOwnerReleaseForTests } from "../native-runtime/native-failed-run-owner-release.js";

import * as controllerProcess from "../controller-process-identity.js";

describe("a restart recovery never asks for the Retry of a run a person stopped", () => {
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


  const lost = (resultJson?: Record<string, unknown>) => nativeRun({ status: "failed", errorCode: "native_session_interrupted",
    error: "runner_continuity_break_archive_failed", coordinator: { phase: "terminal_failure", recoveryState: "blocked" } })
    .then(async made => { if (resultJson) await db.update(heartbeatRuns).set({ resultJson }).where(eq(heartbeatRuns.id, made.runId)); return made; });

  it.each([
    ["a pending turn-only Stop (interrupt pending)", { personStop: { requestedAt: new Date().toISOString(), pending: [{ id: "press" }] } }],
    ["a confirmed turn-only Stop", { personStop: { requestedAt: new Date().toISOString() } }],
    ["a person's cancel of the run", { cancelledByActorType: "user", cancelledByUserId: "operator" }],
  ])("%s: no Retry is requested for the failed run", async (_name, resultJson) => {
    const { runId } = await lost(resultJson);
    expect(await requestInterruptedNativeTurnRetry(db, runId)).toEqual({ requested: false, reason: "stopped_by_person" });
  });

  it("a reattachment loss nobody stopped is still considered for its Retry", async () => {
    const { runId } = await lost();
    expect(await requestInterruptedNativeTurnRetry(db, runId)).not.toEqual({ requested: false, reason: "stopped_by_person" });
  });
});
