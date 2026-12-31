// Fork: a turn fails, and then the save of the task's files fails too. The server saves them again later and settles the run from its
// record. The run must then say the same as after a save that went well: why the turn failed and, for Pi, whether it is tried again.
// The next run is told why, never the part about the retry. Real queue, workers, PostgreSQL, executor, Runner and save; the sandbox
// provider and the model are stand-ins.
import { readdir, readFile, writeFile } from "node:fs/promises";
import { join } from "node:path";
import { eq, sql } from "drizzle-orm";
import { afterEach, beforeEach, expect } from "vitest";
import { JsonRpcCallError, PLUGIN_RPC_ERROR_CODES } from "@paperclipai/plugin-sdk";
import { heartbeatRunEvents, heartbeatRuns } from "@paperclipai/db";
import { describeEmbeddedPostgres, nativeRestartFixture, realProcessIt } from "../../__tests__/helpers/native-restart.js";
import { boxSupported, objectStorage, refusingSandboxTask } from "../../__tests__/helpers/refusing-sandbox-provider.fork.js";
import { serverWorksUntil } from "../../__tests__/helpers/server-background-work.fork.js";

const SCHEDULED = " Paperclip scheduled one automatic retry.";
const REASONS = {
  "the Runner is lost": { key: "nativeRunnerLost", said: "The runner was lost in the middle of the turn. ", note: "" },
  "Pi ends": { key: "nativePiTurnFailure", said: "Pi, the program that runs the agent, ended in the middle of the turn (SIGKILL). ", note: SCHEDULED },
  "the history store does not confirm the turn": { key: "nativePiTurnFailure",
    said: "The history store did not confirm this turn, so the turn was ended (seal_tool_call:deadline_7500ms). ", note: SCHEDULED },
} as const;

describeEmbeddedPostgres("why a turn failed, once its files are saved", () => {
  const fixture = nativeRestartFixture();
  objectStorage(fixture);
  const boxIt = boxSupported ? realProcessIt : realProcessIt.skip;
  let t: Awaited<ReturnType<typeof refusingSandboxTask>>;
  beforeEach(async () => {
    if (!boxSupported) return;
    t = await refusingSandboxTask(fixture);
    t.provider.reopenRecordedFolder = true;
  });
  afterEach(async () => { await t?.close(); });

  /** The turn of a person's message fails in this way, and the sandbox refuses the first saves of its files. */
  async function failTurn(reason: keyof typeof REASONS, refusals: number) {
    const saves: string[] = [];
    t.provider.needs = async command => {
      if (!command.includes("/archive.cjs") || !command.includes("/workspace-snapshots/") || !(await t.turns()).length) return 0;
      saves.push(saves.length < refusals ? "refused" : "made");
      if (saves.length <= refusals) throw new JsonRpcCallError({ code: PLUGIN_RPC_ERROR_CODES.WORKER_ERROR, message: "Archive command unavailable" });
      return 0;
    };
    const inTurn = reason !== "the history store does not confirm the turn";
    await (inTurn ? t.endlessNextTurn() : t.refuseNextTurn("unconfirmed"));
    await t.say("Check April.");
    const draining = t.drain();
    if (inTurn) {
      await expect.poll(async () => (await t.db.select({ event: heartbeatRunEvents.eventType }).from(heartbeatRunEvents)
        .where(eq(heartbeatRunEvents.runId, (await t.runs())[0]!.id))).map(row => row.event), { timeout: 90_000 }).toContain("turn.started");
      // The program that starts again does not know the turn any more, so nobody reports it as lost.
      const files = [...t.boxes.values()][0]!.outside("/box");
      const state = join(files, (await readdir(files, { recursive: true })).find(name => name.endsWith("pi-sessions/model/provider.json"))!);
      await writeFile(state, JSON.stringify({ ...JSON.parse(await readFile(state, "utf8")), activeTurnId: null }));
      if (reason === "Pi ends") t.crashPi(); else for (const box of t.boxes.values()) box.crashRunner();
    }
    await draining;
    const first = async () => (await t.runs())[0]!;
    return { saves, first };
  }
  const seen = async (saves: string[]) => JSON.stringify({ saves, runs: (await t.runs()).map(run => [run.status, run.nativePhase, run.errorCode, run.error]) }, null, 1);
  const count = (text: string, words: string) => text.split(words).length - 1;
  /** The person reads why it failed, and for Pi once that it is tried again. The next run is told why, and not that. */
  async function expectReason(reason: keyof typeof REASONS, failed: { error: string | null; resultJson: Record<string, unknown> | null }) {
    const { said, note, key } = REASONS[reason];
    expect(failed.error?.startsWith(said), failed.error ?? "no error").toBe(true);
    expect(count(failed.error!, said)).toBe(1);
    expect(count(failed.error!, SCHEDULED)).toBe(note ? 1 : 0);
    expect(failed.error!.endsWith(note)).toBe(true);
    expect(failed.resultJson?.[key]).toMatchObject({ openCalls: 0 });
    await expectTold(reason);
  }
  async function expectTold(reason: keyof typeof REASONS) {
    const [, next] = await t.turns();
    expect(next!.text).toContain(`- previous turn failed: ${REASONS[reason].said}`);
    expect(next!.text).not.toContain(SCHEDULED.trim());
  }
  const goesOn = async () => (await t.runs())[1]?.status === "succeeded";

  const kinds = Object.keys(REASONS) as (keyof typeof REASONS)[];
  boxIt.each([["at once", 0], ["at the second try", 1]].flatMap(([when, refusals]) => kinds.map(reason => [reason, when as string, refusals as number] as const)))(
    "says why, to the person and to the next run: %s, and the files are saved %s", async (reason, _when, refusals) => {
    const { saves, first } = await failTurn(reason, refusals);
    // The save that failed leaves the run open; the server's own worker tries it again 30 seconds later.
    if (refusals) expect(await first(), await seen(saves)).toMatchObject({ status: "running", nativePhase: "retryable_failure", error: null });
    await serverWorksUntil(t, goesOn, 120_000);
    expect(await goesOn(), await seen(saves)).toBe(true);
    expect(saves.slice(0, refusals + 1)).toEqual([...Array(refusals).fill("refused"), "made"]);
    expect((await first()).status).toBe("failed");
    await expectReason(reason, await first());
  }, 300_000);

  boxIt("keeps the error of the save when every try of it fails, and the next run is still told why the turn failed", async () => {
    const { saves, first } = await failTurn("Pi ends", 3);
    await serverWorksUntil(t, async () => (await first()).status !== "running", 180_000);
    const failed = await first();
    expect(saves.slice(0, 3)).toEqual(["refused", "refused", "refused"]);
    expect(failed, await seen(saves)).toMatchObject({ status: "failed", errorCode: "native_workspace_sync_out_retry_exhausted" });
    expect(failed.error).toMatch(/^Saving the workspace failed after 3 attempts\./);
    expect(failed.error).not.toMatch(/middle of the turn|automatic retry/);
    await t.say("Go on.");
    await serverWorksUntil(t, goesOn, 120_000);
    expect(await goesOn(), await seen(saves)).toBe(true);
    await expectTold("Pi ends");
  }, 400_000);

  boxIt("goes on as before when the reason cannot be stored ahead of the save", async () => {
    // A sequence keeps its count when the write that raised it is undone.
    await t.db.execute(sql`create sequence refused_reasons`);
    await t.db.execute(sql`create function refuse_reason() returns trigger language plpgsql as $$ begin
      perform nextval('refused_reasons'); raise exception 'the reason cannot be stored'; end $$`);
    await t.db.execute(sql`create trigger refuse_reason before update on heartbeat_runs for each row
      when (new.status = 'running' and new.result_json ? 'nativePiTurnFailure') execute function refuse_reason()`);
    try {
      const { saves, first } = await failTurn("Pi ends", 0);
      await serverWorksUntil(t, goesOn, 120_000);
      expect(await goesOn(), await seen(saves)).toBe(true);
      expect(await t.db.execute(sql`select last_value::int as tries, is_called from refused_reasons`)).toMatchObject([{ tries: 1, is_called: true }]);
      await expectReason("Pi ends", await first());
    } finally {
      await t.db.execute(sql`drop trigger refuse_reason on heartbeat_runs`);
      await t.db.execute(sql`drop function refuse_reason()`);
      await t.db.execute(sql`drop sequence refused_reasons`);
    }
  }, 300_000);
});
