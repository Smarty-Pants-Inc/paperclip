// test-budget:allow-standalone-db: fork-only caught RED (a cold box's "starting_environment" reached the API process only when workspace preparation's source-lock transaction committed, about 15 s late); run-startup-stage.test.ts is an upstream file that fork cases may not extend
//
// Fork-only: under cross-process work the browser's socket is on the API process, which sees a live event only
// through the publication stream. Workspace preparation runs inside a source-lock transaction, and the box's
// acquisition happens inside it. A startup stage is never stored, so it must not wait for that commit; an event
// that names stored rows still does. The database and its transaction are real.
import { randomUUID } from "node:crypto";
import { sql } from "drizzle-orm";
import { afterAll, beforeAll, describe, expect, it } from "vitest";
import { createDb, EMBEDDED_POSTGRES_TEST_TIMEOUT_MS } from "@paperclipai/db";
import { recoveryPostgresSupport as support, startRecoveryPostgres } from "../__tests__/helpers/recovery-postgres.js";
import { publishLiveEvent, subscribeCompanyLivePublications } from "./live-events.js";
import { beginRunStartupStages, clearAllRunStartupStages, noteRunStartupStep } from "./run-startup-stage.js";

const databaseSuite = support.supported ? describe : describe.skip;

databaseSuite("startup stages reach other processes while a transaction is open", () => {
  let db!: ReturnType<typeof createDb>;
  let stopDb: (() => Promise<void>) | undefined;
  beforeAll(async () => {
    const started = await startRecoveryPostgres("startup-stage-publication");
    stopDb = started.cleanup; db = createDb(started.connectionString);
  }, EMBEDDED_POSTGRES_TEST_TIMEOUT_MS);
  afterAll(async () => {
    clearAllRunStartupStages();
    await stopDb?.();
  });

  it("publishes the environment stage before the transaction around the acquisition commits", async () => {
    const companyId = randomUUID();
    const run = { id: randomUUID(), companyId, agentId: randomUUID(), issueId: randomUUID() };
    const stages: unknown[] = [];
    const statuses: unknown[] = [];
    const unsubscribe = subscribeCompanyLivePublications(event => {
      if (event.companyId !== companyId) return;
      if (event.type === "heartbeat.run.startup_stage") stages.push(event.payload.stage);
      if (event.type === "agent.status") statuses.push(event.payload.status);
    });
    try {
      beginRunStartupStages(run);
      await db.transaction(async tx => {
        await tx.execute(sql`select 1`);
        noteRunStartupStep(run.id, "heartbeat.prepare.workspace_environment_acquire");
        publishLiveEvent({ companyId, type: "agent.status", payload: { agentId: run.agentId, status: "running" } });
        // The box is still starting and the transaction is open: the API process already has the stage.
        expect(stages).toContain("starting_environment");
        // An event that may name rows this transaction writes still waits for its commit.
        expect(statuses).toEqual([]);
      });
      expect(statuses).toEqual(["running"]);
    } finally {
      unsubscribe();
    }
  });
});
