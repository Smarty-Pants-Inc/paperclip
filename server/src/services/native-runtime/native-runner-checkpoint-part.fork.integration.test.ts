// test-budget:allow-standalone-db: fork-only case for reading one stored checkpoint record back; the owning suites are upstream-mirrored files that fork cases do not enter.
import { randomUUID } from "node:crypto";
import { afterAll, beforeAll, describe, expect, it } from "vitest";
import { agents, companies, createDb, heartbeatRuns, issues } from "@paperclipai/db";
import { startEmbeddedPostgresTestDatabase } from "../../__tests__/helpers/embedded-postgres.js";
import { insertMigratedNativeRunnerCheckpoint, loadNativeRunnerCheckpointPart } from "./native-runner-checkpoint.js";

// The control plane keeps an acknowledged tool answer as a digest in memory and, when it rewrites a whole checkpoint, reads that command's
// whole record back through this function. Real database, real encryption: what was stored is what is read, only for the run it belongs to.
describe("one stored checkpoint record", () => {
  let temporary: Awaited<ReturnType<typeof startEmbeddedPostgresTestDatabase>>;
  let db: ReturnType<typeof createDb>;
  const companyId = randomUUID(), agentId = randomUUID(), issueId = randomUUID(), runId = randomUUID(), otherRunId = randomUUID();

  beforeAll(async () => {
    temporary = await startEmbeddedPostgresTestDatabase("checkpoint-part-");
    db = createDb(temporary.connectionString);
    await db.insert(companies).values({ id: companyId, name: "Checkpoint part", issuePrefix: "CPP" });
    await db.insert(agents).values({ id: agentId, companyId, name: "Worker", adapterType: "paperclip_runner", status: "running" });
    await db.insert(issues).values({ id: issueId, companyId, title: "Task", status: "in_progress", assigneeAgentId: agentId, workMode: "standard" });
    for (const id of [runId, otherRunId]) {
      await db.insert(heartbeatRuns).values({ id, companyId, agentId, status: "running", runtimeMode: "native", nativeIssueId: issueId, nativeSessionId: randomUUID() });
    }
  }, 120_000);
  afterAll(async () => { await temporary?.cleanup(); });

  it("reads back the record that was stored, and nothing for another run or another part", async () => {
    const whole = JSON.stringify({ commandId: "command_1", status: "completed", payload: { result: { text: "r".repeat(200_000) } } });
    const checkpoint = { runId, records: new Map([["command:1", whole], ["cursor", "{}"]]) };
    await db.transaction(tx => insertMigratedNativeRunnerCheckpoint(tx, { companyId, issueId, runId }, checkpoint as never));
    expect(await loadNativeRunnerCheckpointPart(db, { companyId, issueId, runId }, "command:1")).toBe(whole);
    expect(await loadNativeRunnerCheckpointPart(db, { companyId, issueId, runId }, "command:2")).toBeNull();
    expect(await loadNativeRunnerCheckpointPart(db, { companyId, issueId, runId: otherRunId }, "command:1")).toBeNull();
    // The record is bound to its run: the same material read under another binding does not decrypt to it.
    await expect(loadNativeRunnerCheckpointPart(db, { companyId: randomUUID(), issueId, runId }, "command:1")).resolves.toBeNull();
  }, 60_000);
});
