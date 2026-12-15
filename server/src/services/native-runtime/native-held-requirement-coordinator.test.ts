import { randomUUID } from "node:crypto";
import { agents, companies, createDb, heartbeatRuns, issues, nativeRunFinalizations } from "@paperclipai/db";
import { eq } from "drizzle-orm";
import { afterAll, beforeAll, describe, expect, it } from "vitest";
import { getEmbeddedPostgresTestSupport, startEmbeddedPostgresTestDatabase } from "../../__tests__/helpers/embedded-postgres.js";
import { NativeResumeRequirementUnmetError } from "../../vendor/paperclip-runner/index.js";
import { settleHeldResumeRequirement } from "./native-session-executor.js";

const support = await getEmbeddedPostgresTestSupport();

// A conversation refused on resume is held before this attempt claims the run's coordinator. A coordinator an
// earlier attempt of the same run left retryable must not schedule another resume: it settles terminal, typed.
describe.skipIf(!support.supported)("an early resume-requirement hold settles the run's coordinator", () => {
  let database: Awaited<ReturnType<typeof startEmbeddedPostgresTestDatabase>>;
  let db: ReturnType<typeof createDb>;
  beforeAll(async () => {
    database = await startEmbeddedPostgresTestDatabase("held-requirement-coordinator-");
    db = createDb(database.connectionString);
  }, 60_000);
  afterAll(async () => {
    await db?.$client.end();
    await database?.cleanup();
  });

  async function runWithCoordinator(coordinator: { phase: "retryable_failure" | "committed" | "observed"; leased?: boolean;
    lease?: { owner: string; bootId: string }; attempt?: number }) {
    const [company] = await db.insert(companies).values({ name: "Held", issuePrefix: `H${Math.floor(Math.random() * 1e6)}` }).returning();
    const [agent] = await db.insert(agents).values({ companyId: company.id, name: "Pi agent" }).returning();
    const [issue] = await db.insert(issues).values({ companyId: company.id, title: "Refused chat" }).returning();
    const [run] = await db.insert(heartbeatRuns).values({ companyId: company.id, agentId: agent.id, status: "running",
      runtimeMode: "native", nativeIssueId: issue.id }).returning();
    await db.insert(nativeRunFinalizations).values({ runId: run.id, companyId: company.id, issueId: issue.id, phase: coordinator.phase,
      failureCode: coordinator.phase === "retryable_failure" ? "native_session_interrupted" : null,
      nextAttemptAt: coordinator.phase === "retryable_failure" ? new Date(Date.now() + 30_000) : null,
      ...(coordinator.attempt !== undefined ? { attempt: coordinator.attempt } : {}),
      ...(coordinator.leased ? { leaseOwner: "another-worker", leaseExpiresAt: new Date(Date.now() + 60_000) } : {}),
      ...(coordinator.lease ? { leaseOwner: coordinator.lease.owner, leaseExpiresAt: new Date(Date.now() + 60_000),
        controllerBootId: coordinator.lease.bootId } : {}) });
    return run.id;
  }
  const unmet = () => new NativeResumeRequirementUnmetError({ normalizedSessionId: randomUUID(), providerSessionId: "p-a",
    refusedRunId: randomUUID() }, "a kept warm session of this conversation is held; it was not closed or attached");

  it("settles an earlier attempt's retryable coordinator terminal with the typed refusal and no next attempt", async () => {
    const runId = await runWithCoordinator({ phase: "retryable_failure" });
    const error = unmet();
    expect(await settleHeldResumeRequirement(db, runId, error)).toBe(error);
    const [row] = await db.select().from(nativeRunFinalizations).where(eq(nativeRunFinalizations.runId, runId));
    expect(row).toMatchObject({ phase: "terminal_failure", recoveryState: "blocked", failureCode: "native_checkpoint_resume_refused",
      nextAttemptAt: null });
    expect(row.failureDetail).toMatchObject({ recoverable: false, checkpointResumeRefusal: { reason: "pi_history_resume_refused",
      boundProviderSessionId: "p-a" } });
  });

  // Runtime selection inserts the first attempt's coordinator as observed (attempt 0) before execution starts.
  it("settles a first attempt's unclaimed observed coordinator and keeps the bound owner on the run row", async () => {
    const runId = await runWithCoordinator({ phase: "observed" });
    await settleHeldResumeRequirement(db, runId, unmet());
    const [row] = await db.select().from(nativeRunFinalizations).where(eq(nativeRunFinalizations.runId, runId));
    expect(row).toMatchObject({ phase: "terminal_failure", failureCode: "native_checkpoint_resume_refused", nextAttemptAt: null });
    const [run] = await db.select().from(heartbeatRuns).where(eq(heartbeatRuns.id, runId));
    expect(run.resultJson).toMatchObject({ checkpointResumeRefusal: { reason: "pi_history_resume_refused", boundProviderSessionId: "p-a" } });
  });

  // Scheduled recovery leases the coordinator to this process for exactly this execution before it runs.
  it("settles this run's own scheduled resume lease, never another holder's", async () => {
    const own = await runWithCoordinator({ phase: "observed", attempt: 2, lease: { owner: "runner-1:resume:abc", bootId: "boot-1" } });
    await settleHeldResumeRequirement(db, own, unmet(), { runnerInstanceId: "runner-1", controllerBootId: "boot-1" });
    expect((await db.select().from(nativeRunFinalizations).where(eq(nativeRunFinalizations.runId, own)))[0])
      .toMatchObject({ phase: "terminal_failure", failureCode: "native_checkpoint_resume_refused" });
    const foreign = await runWithCoordinator({ phase: "observed", attempt: 2, lease: { owner: "runner-2:resume:abc", bootId: "boot-1" } });
    const [before] = await db.select().from(nativeRunFinalizations).where(eq(nativeRunFinalizations.runId, foreign));
    await settleHeldResumeRequirement(db, foreign, unmet(), { runnerInstanceId: "runner-1", controllerBootId: "boot-1" });
    expect((await db.select().from(nativeRunFinalizations).where(eq(nativeRunFinalizations.runId, foreign)))[0]).toEqual(before);
  });

  it("leaves a coordinator another worker holds, and any settled one, untouched", async () => {
    for (const coordinator of [{ phase: "retryable_failure" as const, leased: true }, { phase: "observed" as const, leased: true },
      { phase: "committed" as const }]) {
      const runId = await runWithCoordinator(coordinator);
      const [before] = await db.select().from(nativeRunFinalizations).where(eq(nativeRunFinalizations.runId, runId));
      await settleHeldResumeRequirement(db, runId, unmet());
      const [after] = await db.select().from(nativeRunFinalizations).where(eq(nativeRunFinalizations.runId, runId));
      expect(after).toEqual(before);
    }
  });
});
