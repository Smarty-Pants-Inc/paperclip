import { randomUUID } from "node:crypto";
import { agents, companies, createDb, environmentLeases, environments, heartbeatRuns, issues } from "@paperclipai/db";
import { afterAll, beforeAll, describe, expect, it } from "vitest";
import { getEmbeddedPostgresTestSupport, startEmbeddedPostgresTestDatabase } from "../__tests__/helpers/embedded-postgres.js";
import { workspaceRecoveryNextAction, UNRESTORED_FILES_NEXT_ACTION } from "./legacy-execution-recovery.js";
import { retainedSourceFallbackText } from "./workspace-recovery-fallback.js";
import { runLostItsSandbox, SANDBOX_LOST_FALLBACK_TEXT, SANDBOX_LOST_NEXT_ACTION } from "./sandbox-loss.js";

const support = await getEmbeddedPostgresTestSupport();

// R0d RED6: a box deleted mid-turn showed 'The task's saved files could not be put back after the run stopped. They
// are kept where they were and are not applied. Press Retry…', then 'Paperclip could not verify the previous run's
// unsaved files…'. Neither is true for a deleted box: its unsaved files went with it, and the task already continues
// from the last save.
describe.skipIf(!support.supported)("a run whose box was lost", () => {
  let database: Awaited<ReturnType<typeof startEmbeddedPostgresTestDatabase>>;
  let db: ReturnType<typeof createDb>;
  beforeAll(async () => {
    database = await startEmbeddedPostgresTestDatabase("sandbox-loss-");
    db = createDb(database.connectionString);
  }, 60_000);
  afterAll(async () => {
    await db?.$client.end();
    await database?.cleanup();
  });

  async function runWithLease(failureReason: string | null, errorCode: string | null = "native_session_interrupted") {
    const [company] = await db.insert(companies).values({ name: "Lost box", issuePrefix: `L${Math.floor(Math.random() * 1e6)}` }).returning();
    const [agent] = await db.insert(agents).values({ companyId: company.id, name: "Agent" }).returning();
    const [issue] = await db.insert(issues).values({ companyId: company.id, title: "Chat" }).returning();
    const [environment] = await db.insert(environments).values({ companyId: company.id, name: `Sandbox ${randomUUID()}`, driver: "sandbox" }).returning();
    const [run] = await db.insert(heartbeatRuns).values({ companyId: company.id, agentId: agent.id, status: "failed", errorCode,
      contextSnapshot: { issueId: issue.id } }).returning();
    await db.insert(environmentLeases).values({ companyId: company.id, environmentId: environment.id, issueId: issue.id,
      heartbeatRunId: run.id, status: "released", leasePolicy: "retain_on_failure", provider: "boat", providerLeaseId: `bx_${randomUUID().slice(0, 8)}`,
      failureReason });
    return run;
  }

  it("tells the person the computer was lost with its unsaved files, not that they are kept", async () => {
    const lost = await runWithLease("workspace_source_unavailable");
    expect(await runLostItsSandbox(db, lost)).toBe(true);
    expect(await workspaceRecoveryNextAction(db, lost)).toBe(SANDBOX_LOST_NEXT_ACTION);
    // The transport's typed loss names it too, before any lease settles.
    const typed = await runWithLease(null, "runner_sandbox_lost");
    expect(await workspaceRecoveryNextAction(db, typed)).toBe(SANDBOX_LOST_NEXT_ACTION);
  });

  it("keeps the retained-files text when the box still holds them", async () => {
    const kept = await runWithLease("sandbox_stop_pending");
    expect(await runLostItsSandbox(db, kept)).toBe(false);
    expect(await workspaceRecoveryNextAction(db, kept)).toBe(UNRESTORED_FILES_NEXT_ACTION);
  });

  it("names the lost box when the task continues from its last save", () => {
    expect(retainedSourceFallbackText({ could: "could not verify", captured: false, sandboxLost: true })).toBe(SANDBOX_LOST_FALLBACK_TEXT);
    expect(retainedSourceFallbackText({ could: "could not verify", captured: false, sandboxLost: false }))
      .toMatch(/could not verify the previous run's unsaved files/);
    expect(retainedSourceFallbackText({ could: "could not verify", captured: true, sandboxLost: false }))
      .toMatch(/attached to the task, unapplied/);
  });
});
