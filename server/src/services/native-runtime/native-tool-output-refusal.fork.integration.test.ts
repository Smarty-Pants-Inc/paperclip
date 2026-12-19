// test-budget:allow-standalone-db: loss of a custody page across native terminal writes requires real PostgreSQL.
import { randomUUID } from "node:crypto";
import { eq, sql } from "drizzle-orm";
import { heartbeatRuns, nativeRunFinalizations } from "@paperclipai/db";
import { expect, it } from "vitest";
import { describeEmbeddedPostgres, nativeRestartFixture } from "../../__tests__/helpers/native-restart.js";
import { persistToolOutputRefusal } from "./native-runner-checkpoint.js";
import { preserveWorkspaceRestoreRecoveryMetadataSql } from "../legacy-workspace-restore-recovery.js";

describeEmbeddedPostgres("controller disposition refusal", () => {
  const fixture = nativeRestartFixture();
  it.each(["succeeded", "cancelled"] as const)("survives %s and late completion without changing the turn", async status => {
    const { db, issueId, runId } = await fixture.seedRun(`REFUSAL-${status}`);
    const { companyId, successor } = fixture.current;
    const owner = { companyId, issueId, runId, authorityRunId: runId, bootId: successor.bootId,
      generation: 1, leaseOwner: "refusal-controller" };
    await db.update(nativeRunFinalizations).set({ controllerBootId: owner.bootId, controllerPid: successor.pid,
      controllerProcessStartedAt: successor.processStartedAt, controllerGeneration: owner.generation,
      leaseOwner: owner.leaseOwner, leaseExpiresAt: new Date(Date.now() + 60_000) }).where(eq(nativeRunFinalizations.runId, runId));
    const run = eq(heartbeatRuns.id, runId);
    const readRun = async () => (await db.select().from(heartbeatRuns).where(run))[0]!;
    const pages = async () => [...await db.execute(sql`select *, xmin::text as inserted_by from tool_output_refusals
      where company_id=${companyId} and run_id=${runId}`)];
    const page = { runId, code: "tool_output_custody_disposition_unmatched" as const, ref: "f".repeat(64) };
    expect(await pages()).toEqual([]);
    await expect(persistToolOutputRefusal(db, owner, page)).rejects.toThrow(); // not Pi
    await db.update(heartbeatRuns).set({ driverKind: "pi_rpc" }).where(run);
    const before = await readRun();
    await expect(persistToolOutputRefusal(db, { ...owner, companyId: randomUUID() }, page)).rejects.toThrow();
    await expect(persistToolOutputRefusal(db, { ...owner, generation: 2 }, page)).rejects.toThrow();
    await expect(persistToolOutputRefusal(db, owner, { ...page, runId: randomUUID() })).rejects.toThrow();
    await expect(persistToolOutputRefusal(db, owner, { ...page, ref: "not a digest" })).rejects.toThrow();
    expect(await pages()).toEqual([]);
    await persistToolOutputRefusal(db, owner, page);
    const written = await pages();
    expect(written).toEqual([{ company_id: companyId, run_id: runId, code: page.code, ref: page.ref,
      created_at: expect.anything(), inserted_by: expect.any(String) }]);
    await persistToolOutputRefusal(db, owner, page);
    expect(await pages()).toEqual(written);
    expect(await readRun()).toEqual(before);
    await db.update(heartbeatRuns).set({ status, finishedAt: new Date(), resultJson: { status } }).where(run);
    expect(await pages()).toEqual(written);
    await db.update(heartbeatRuns).set({ resultJson: preserveWorkspaceRestoreRecoveryMetadataSql({ late: true }) }).where(run);
    expect(await readRun()).toMatchObject({ status, resultJson: { late: true } });
    expect(await pages()).toEqual(written);
  });
});
