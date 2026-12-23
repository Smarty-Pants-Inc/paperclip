// Fork: the check of the folder at the end of a turn also runs when that turn goes on in the Runner of the turn before.
import { existsSync } from "node:fs";
import { readFile } from "node:fs/promises";
import { join } from "node:path";
import { and, asc, eq } from "drizzle-orm";
import { afterEach, beforeEach, expect } from "vitest";
import { executionWorkspaces, executionWorkspaceSnapshots, heartbeatRunEvents, issues } from "@paperclipai/db";
import { describeEmbeddedPostgres, nativeRestartFixture, realProcessIt } from "../../__tests__/helpers/native-restart.js";
import { boxSupported, objectStorage, refusingSandboxTask } from "../../__tests__/helpers/refusing-sandbox-provider.fork.js";
import { WORKSPACE_SAVE_CHECK_EVENT_TYPE } from "./native-workspace-save-check.js";

describeEmbeddedPostgres("the check of the folder at the end of a turn", () => {
  const fixture = nativeRestartFixture();
  objectStorage(fixture);
  const boxIt = boxSupported ? realProcessIt : realProcessIt.skip;
  let t: Awaited<ReturnType<typeof refusingSandboxTask>>;
  beforeEach(async () => { if (boxSupported) t = await refusingSandboxTask(fixture); });
  afterEach(async () => { await t?.close(); });

  const checks = async (runId: string) => (await t.db.select().from(heartbeatRunEvents).where(and(eq(heartbeatRunEvents.companyId, t.companyId),
    eq(heartbeatRunEvents.runId, runId), eq(heartbeatRunEvents.eventType, WORKSPACE_SAVE_CHECK_EVENT_TYPE))).orderBy(asc(heartbeatRunEvents.seq)))
    .map(({ payload }) => [payload!.outcome, payload!.reason]);
  async function turn(words: string) {
    await t.say(words); await t.drain();
    return (await t.runs()).at(-1)!;
  }
  const workspace = async () => {
    const [row] = await t.db.select({ workspace: executionWorkspaces }).from(issues)
      .innerJoin(executionWorkspaces, eq(executionWorkspaces.id, issues.executionWorkspaceId)).where(eq(issues.id, t.issueId));
    return row!.workspace;
  };

  boxIt.each([["first turn", 0], ["turn after it, in the same Runner", 1], ["third one, in the same Runner", 2]])(
    "tells the agent in the %s what the save would refuse, and the agent mends it", async (_, earlier) => {
    const before = [];
    for (let n = 0; n < earlier; n++) before.push(await turn(`Check ${n}.`));
    for (const run of before) expect(await checks(run.id)).toEqual([["passed", null]]);
    await t.writeUnportableNameOnNextTurn();
    const run = await turn("Check May.");
    // All of it in one Runner of one box, and one conversation.
    expect(new Set([...before, run].map(({ runnerInstanceId }) => runnerInstanceId)).size).toBe(1);
    expect(t.boxes.size).toBe(1);
    expect(await t.opens()).toHaveLength(1);
    expect(await checks(run.id)).toEqual([["refused", "unsupported_filename"], ["passed", null]]);
    expect(await t.refusals()).toHaveLength(1);
    expect((await t.turns()).map(({ before: known }) => known)).toEqual([...before, run].map((_run, n) => n));
    // The save after the turn takes the folder as the agent left it.
    expect(run.status, run.error ?? "").toBe("succeeded");
    const { metadata, providerRef } = await workspace(), { snapshotId, dirty } = metadata!.remoteWorkspace as { snapshotId: string; dirty: boolean };
    const folder = [...t.boxes.values()][0]!.outside(providerRef!);
    expect(existsSync(join(folder, "not\\portable.txt"))).toBe(false);
    expect(await readFile(join(folder, "portable.txt"), "utf8")).toBe("March");
    expect(dirty).toBe(false);
    expect((await t.db.select().from(executionWorkspaceSnapshots).where(eq(executionWorkspaceSnapshots.id, snapshotId)))[0]).toMatchObject({ status: "committed", sourceRunId: run.id });
  }, 180_000);
});
