import { randomUUID } from "node:crypto";
import { afterAll, afterEach, beforeAll, beforeEach, describe, expect, it } from "vitest";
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
import { sql } from "drizzle-orm";
import { runStoppedByPerson, personStoppedResultSql } from "../person-stop-result.js";
import { continuesAutomatically, continuesAutomaticallySql } from "../continuation-cause.js";
import { nativeRunHasStopRequest } from "./native-tool-receipt-limit.js";
import { resetAbandonedNativeOwnerReleaseForTests } from "./native-failed-run-owner-release.js";

import * as controllerProcess from "../controller-process-identity.js";

describe("every automatic-continuation lane reads a person's Stop the same way (SQL and code twins agree on real rows)", () => {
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


  const now = new Date().toISOString();
  // [label, result_json, a person stopped it]
  const shapes: Array<[string, Record<string, unknown>, boolean]> = [
    ["nothing recorded", {}, false],
    ["turn-only Stop, confirmed", { personStop: { requestedAt: now } }, true],
    ["turn-only Stop, still settling", { personStop: { requestedAt: now, pending: [{ id: "press" }] } }, true],
    ["turn-only mark kept only for returned input (no press)", { personStop: { requestedAt: now, pending: [] } }, false],
    ["held Stop", { personStopHeld: { requestedAt: now } }, true],
    ["person's startup cancellation", { startupCancellation: { requestedAt: now, requestedBy: { type: "board", userId: "operator" } } }, true],
    ["system startup cancellation (startup timeout, budget, pause fence)", { startupCancellation: { requestedAt: now, beforeNativeSelection: false } }, false],
    ["retirement-retry Stop", { retirementRetryStop: { requestedAt: now } }, true],
    ["operator interrupt", { operatorInterrupted: true }, true],
    ["person's run cancel", { cancelledByActorType: "user", cancelledByUserId: "operator" }, true],
    ["cancellation by a user", { cancellation: { source: "operator", expected: true, initiator: { type: "user", id: "operator" }, reason: "Stop", recordedAt: now } }, true],
    ["cancellation by an agent", { cancellation: { source: "control_plane", expected: true, initiator: { type: "agent", id: "a" }, reason: "Stop", recordedAt: now } }, true],
    ["a pause's system cancellation", { cancellation: { source: "control_plane", expected: true, initiator: { type: "system" }, reason: "Cancelled due to agent lifecycle stop", recordedAt: now },
      pauseStop: { holds: ["company_paused"] } }, false],
  ];

  it.each(shapes)("%s", async (_label, resultJson, stopped) => {
    // errorCode controller_lease_lost is a restart-class failure: a system cause that continues automatically unless a person stopped the run.
    const { runId } = await nativeRun({ status: "failed", errorCode: "controller_lease_lost", error: "controller_lease_lost",
      coordinator: { phase: "terminal_failure", recoveryState: "blocked" } });
    await db.update(heartbeatRuns).set({ resultJson, retryOfRunId: null }).where(eq(heartbeatRuns.id, runId));
    const [row] = await db.select().from(heartbeatRuns).where(eq(heartbeatRuns.id, runId));
    const [viaSql] = (await db.execute(sql`select ${personStoppedResultSql(sql`coalesce(r.result_json, '{}'::jsonb)`)} as stopped,
      ${continuesAutomaticallySql("r")} as continues, ${continuesAutomaticallySql("r", { personStop: false })} as "continuesByCause" from heartbeat_runs r where r.id = ${runId}`)) as unknown as Array<{ stopped: boolean; continues: boolean; continuesByCause: boolean }>;
    // The code reading and the SQL reading agree, and both say what the shape is.
    expect(runStoppedByPerson(row!)).toBe(stopped);
    expect(viaSql!.stopped).toBe(stopped);
    expect(continuesAutomatically(row! as never)).toBe(Boolean(viaSql!.continues));
    expect(continuesAutomatically(row! as never)).toBe(!stopped);
    // The GitHub response's publication timing reads the cause alone, so a person's Stop does not change when it is published.
    expect(Boolean(viaSql!.continuesByCause)).toBe(true);
    // The capacity-retry / resume-refused lanes' stop check reads every shape the common reading does.
    if (stopped) expect(nativeRunHasStopRequest(row!.resultJson)).toBe(true);
  });
});
