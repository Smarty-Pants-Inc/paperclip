// Fork: a turn broke off and its files were saved. Until Retry keeps the task's folder, no page and no agent reads that Retry goes on from them: the
// words name the message instead. Everything else stays: the Retry button, the hold, and what the rows hold.
// Real PostgreSQL, the real routes and the real readers. The rows are captured ones (helpers/try-again-held-task-rows.ts), with the run's end changed.
import { randomUUID } from "node:crypto";
import express from "express";
import request from "supertest";
import { eq, sql } from "drizzle-orm";
import { afterAll, beforeAll, describe, expect, it } from "vitest";
import { companies, createDb, EMBEDDED_POSTGRES_TEST_TIMEOUT_MS, environmentLeases, heartbeatRunEvents, heartbeatRuns, issueRecoveryActions } from "@paperclipai/db";
import { errorHandler } from "../middleware/index.js";
import { agentRoutes } from "../routes/agents.js";
import { issueRoutes } from "../routes/issues.js";
import { getExecutionBlocker } from "../services/execution-blocker.js";
import { buildHeartbeatRunStatusLiveEventPayload } from "../services/heartbeat-run-status-payload.js";
import { trueRecoveredWords } from "../services/recovered-work-words.fork.js";
import { RECOVERED_WORK_RETRY_MESSAGE, recoveredWorkMessage } from "../services/workspace-recovery-receipt.js";
import { getEmbeddedPostgresTestSupport, startEmbeddedPostgresTestDatabase } from "./helpers/embedded-postgres.js";
import { TRY_AGAIN_HELD_TASK_IDS, TRY_AGAIN_HELD_TASK_ROWS } from "./helpers/try-again-held-task-rows.js";

const support = await getEmbeddedPostgresTestSupport();
const UUID = /[0-9a-f]{8}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{12}/g;
const OLD = "Saved work recovered. Retry continues from it.", WORDS = "Saved work recovered. Send a message to continue.";

it("knows the sentence as the server builds it, and says the house's own words", () => {
  expect(RECOVERED_WORK_RETRY_MESSAGE, "upstream has other words now: this fork file must follow, or go").toBe(OLD);
  expect(recoveredWorkMessage("cancelled", false)).toBe(WORDS);
  expect(trueRecoveredWords(OLD)).toBe(WORDS);
  for (const other of ["Saved work recovered.", "Recovering saved work…", null, undefined]) expect(trueRecoveredWords(other)).toBe(other);
});

describe.skipIf(!support.supported)("a task whose turn broke off and whose files were saved", () => {
  let database: Awaited<ReturnType<typeof startEmbeddedPostgresTestDatabase>>;
  let db: ReturnType<typeof createDb>;
  beforeAll(async () => {
    database = await startEmbeddedPostgresTestDatabase("recovered-work-words-");
    db = createDb(database.connectionString);
  }, EMBEDDED_POSTGRES_TEST_TIMEOUT_MS);
  afterAll(async () => {
    await db?.$client.end({ timeout: 5 });
    await database?.cleanup();
  });

  async function task() {
    const fresh = new Map<string, string>();
    const remap = (text: string) => text.replace(UUID, id => fresh.get(id) ?? (fresh.set(id, randomUUID()), fresh.get(id)!));
    const ids = JSON.parse(remap(JSON.stringify(TRY_AGAIN_HELD_TASK_IDS))) as Record<keyof typeof TRY_AGAIN_HELD_TASK_IDS, string>;
    const rows = JSON.parse(remap(JSON.stringify(TRY_AGAIN_HELD_TASK_ROWS))) as typeof TRY_AGAIN_HELD_TASK_ROWS;
    await db.insert(companies).values({ id: ids.companyId, name: "Saved", defaultResponsibleUserId: "board", issuePrefix: `W${ids.companyId.slice(0, 6)}` });
    for (const [table, list] of Object.entries(rows)) await db.execute(sql`insert into ${sql.identifier(table)}
      select * from json_populate_recordset(null::${sql.identifier(table)}, ${JSON.stringify(list)}::json)`);
    // The turn broke off by itself. Its sandbox is put away, and the hold of its files is the only one.
    const [run] = await db.update(heartbeatRuns).set({ status: "failed", errorCode: "native_provider_process_crashed", error: "The provider's program ended.",
      startedAt: new Date(Date.now() - 300_000), finishedAt: new Date(Date.now() - 200_000), resultJson: sql`${heartbeatRuns.resultJson} - 'nativeCancellation'` })
      .where(eq(heartbeatRuns.id, ids.runId)).returning();
    await db.update(environmentLeases).set({ status: "expired", cleanupStatus: "success" }).where(eq(environmentLeases.id, ids.leaseId));
    await db.delete(issueRecoveryActions).where(eq(issueRecoveryActions.id, ids.holdId));
    const [hold] = await db.select().from(issueRecoveryActions).where(eq(issueRecoveryActions.sourceIssueId, ids.issueId));
    // A next start was refused because of the hold. Its row, its log and the hold itself keep the sentence of that day.
    const refusedId = randomUUID(), at = new Date(Date.now() - 100_000);
    await db.insert(heartbeatRuns).values({ id: refusedId, companyId: ids.companyId, agentId: run!.agentId, issueId: ids.issueId, status: "cancelled", runtimeMode: "legacy",
      errorCode: "execution_reconciliation_required", error: OLD, invocationSource: "automation", contextSnapshot: { issueId: ids.issueId }, createdAt: at, finishedAt: at,
      resultJson: { stopReason: "execution_reconciliation_required", timeoutSource: "stale_queued_run_gate", executionWait: { issueId: ids.issueId, recoveryActionId: hold!.id } } });
    await db.insert(heartbeatRunEvents).values({ companyId: ids.companyId, runId: refusedId, agentId: run!.agentId, seq: 1, eventType: "lifecycle", stream: "system", level: "warn", message: OLD });
    await db.update(issueRecoveryActions).set({ nextAction: OLD }).where(eq(issueRecoveryActions.id, hold!.id));
    const as = (actor: Record<string, unknown>) => {
      const app = express();
      app.use(express.json(), (req, _res, next) => { (req as unknown as { actor: unknown }).actor = actor; next(); });
      app.use("/api", issueRoutes(db, {} as never), agentRoutes(db));
      return app.use(errorHandler);
    };
    return { ...ids, agentId: run!.agentId, refusedId, actionId: hold!.id, she: as({ type: "board", source: "local_implicit", userId: "board" }),
      agent: as({ type: "agent", agentId: run!.agentId, companyId: ids.companyId, runId: ids.runId, source: "agent_jwt" }) };
  }

  it("names the message on the task, where Retry is still offered, and changes no row", async () => {
    const t = await task();
    expect(await getExecutionBlocker(db, t.companyId, t.issueId), "the case is the one of the sentence").toMatchObject({ canRetry: true, nextAction: OLD });
    const page = await request(t.she).get(`/api/issues/${t.issueId}`).expect(200);
    expect(page.body.executionBlocker).toMatchObject({ canRetry: true, runId: t.runId, recoveryActionId: t.actionId, nextAction: WORDS,
      workspaceRecovery: { status: "recovered", message: WORDS } });
    expect(page.text).not.toContain("Retry continues");
    expect((await db.select({ said: issueRecoveryActions.nextAction }).from(issueRecoveryActions).where(eq(issueRecoveryActions.id, t.actionId)))[0]!.said).toBe(OLD);
  });

  it("names it on the refused run too: its page, its log, the agent's list of runs, and the note that pops up", async () => {
    const t = await task();
    const run = await request(t.she).get(`/api/heartbeat-runs/${t.refusedId}`).expect(200);
    expect(run.body.error).toBe(WORDS);
    const log = await request(t.she).get(`/api/heartbeat-runs/${t.refusedId}/events`).expect(200);
    expect(log.body.map((event: { message: string }) => event.message)).toEqual([WORDS]);
    const list = await request(t.she).get(`/api/companies/${t.companyId}/heartbeat-runs?agentId=${t.agentId}`).expect(200);
    expect(list.text).toContain(t.refusedId);
    expect(list.text).not.toContain("Retry continues");
    const [row] = await db.select().from(heartbeatRuns).where(eq(heartbeatRuns.id, t.refusedId));
    expect(buildHeartbeatRunStatusLiveEventPayload(row!).error).toBe(WORDS);
    expect(row!.error, "the row stays as it is").toBe(OLD);
  });

  it("names it where a start is refused: to a person who starts the agent on the task, and to an agent that wants to take the task out of Blocked", async () => {
    const t = await task();
    const start = await request(t.she).post(`/api/agents/${t.agentId}/wakeup`).send({ source: "on_demand", triggerDetail: "manual", reason: "manual", payload: { issueId: t.issueId } });
    expect(start.body, start.text).toMatchObject({ status: "skipped", message: WORDS });
    const refused = await request(t.agent).patch(`/api/issues/${t.issueId}`).send({ status: "in_progress" });
    expect([refused.status, refused.body.error, refused.body.details?.nextAction], refused.text).toEqual([409, `Issue stays blocked until its execution recovery hold is released. ${WORDS}`, WORDS]);
  });
});
