// Fork: the sandbox of a conversation is destroyed, and no save of it can be opened: every copy, in the store and on this server, is
// damaged or gone. Nothing can bring the conversation back, so the person's message is answered in a new one, and the task says so. Real
// queue, worker, PostgreSQL, object store, executor and Runner; only the provider and the model are stand-ins.
import { readdirSync, writeFileSync } from "node:fs";
import { join } from "node:path";
import { and, asc, eq } from "drizzle-orm";
import { expect } from "vitest";
import { heartbeatRunEvents, issueComments, nativeHarnessBackups } from "@paperclipai/db";
import { describeEmbeddedPostgres, nativeRestartFixture, realProcessIt } from "../../__tests__/helpers/native-restart.js";
import { boxSupported, objectStorage, refusingSandboxTask } from "../../__tests__/helpers/refusing-sandbox-provider.fork.js";
import { serverWorksUntil } from "../../__tests__/helpers/server-background-work.fork.js";
import { resetBacklogContinuationPacingForTests } from "../fresh-continuation-fallback.js";
import { onlyCopyWait } from "../reusable-sandbox-resume-replacement.js";

const WORDS = "Please go on.";

describeEmbeddedPostgres("a conversation whose sandbox is destroyed", () => {
  const fixture = nativeRestartFixture();
  objectStorage(fixture);
  const boxIt = boxSupported ? realProcessIt : realProcessIt.skip;

  const NEW = "New session · Your saved conversation couldn't be opened, so this answer comes in a new conversation. Earlier messages are still available.";
  /** One answered turn whose every save was refused. */
  const neverSaved = async () => {
    const t = await refusingSandboxTask(fixture);
    resetBacklogContinuationPacingForTests(t.db);
    let refused = 0;
    t.provider.refuse = ({ direction, to }) => direction === "out" && to.includes("/failover-backups/") && ++refused > 0;
    await t.say("Check March.");
    expect((await t.drain()).at(-1)!.status).toBe("succeeded");
    await expect.poll(() => refused, { timeout: 15_000 }).toBeGreaterThan(0);
    expect((await t.db.select().from(nativeHarnessBackups).where(eq(nativeHarnessBackups.issueId, t.issueId))).filter(row => row.status === "current"), "no save").toEqual([]);
    return t;
  };
  /** What the person reads meanwhile, as states of the run. */
  const connection = async (t: Awaited<ReturnType<typeof refusingSandboxTask>>) => (await t.db.select().from(heartbeatRunEvents)
    .where(and(eq(heartbeatRunEvents.runId, (await t.runs())[1]!.id), eq(heartbeatRunEvents.eventType, "native.runner_connection"))).orderBy(asc(heartbeatRunEvents.seq)))
    .map(event => event.payload?.state).filter(state => state === "not_responding" || state === "back");
  const answered = async (t: Awaited<ReturnType<typeof refusingSandboxTask>>, skipMs?: number) => {
    await t.drain();
    if (!await t.heard(WORDS)) await serverWorksUntil(t, async () => await t.heard(WORDS) > 0, 120_000, skipMs);
    const runs = await t.runs(), notices = (await t.db.select().from(issueComments).where(eq(issueComments.issueId, t.issueId))).map(row => row.body).filter(body => body.startsWith("New session"));
    return { runs, notices, opens: (await t.opens()).map(open => open.event), seen: runs.map(run => `${run.status} ${run.errorCode ?? "-"} ${run.error ?? ""}`).join("\n") };
  };

  boxIt("answers at once in a new conversation when no save was ever made", async () => {
    const t = await neverSaved();
    try {
      for (const [id, box] of [...t.boxes]) { t.boxes.delete(id); await box.stop(); }
      await t.say(WORDS);
      const { runs, notices, opens, seen } = await answered(t);
      expect(await t.heard(WORDS), seen).toBe(1);
      expect(runs, seen).toHaveLength(2);
      expect(opens, seen).toEqual(["start", "start"]);
      expect(notices).toEqual([NEW]);
    } finally { await t.close(); }
  }, 300_000);

  // The sandbox can be there, with the only copy of the turn: "expired" and a failed check don't say that it is gone.
  boxIt.each([["answers its wake with expired", "expired"], ["fails its check", "mismatch"], ["does not start", "refused"]] as const)("asks a sandbox that %s again, and answers in a new conversation when the wait is over", async (_how, wake) => {
    const t = await neverSaved(), usual = { ...onlyCopyWait };
    try {
      const [box] = [...t.boxes.keys()];
      Object.assign(onlyCopyWait, { ms: 25_000, everyMs: 8_000 });
      t.provider.resume = () => wake;
      t.provider.inspect = () => "active";
      const since = Date.now();
      await t.say(WORDS);
      const { runs, notices, opens, seen } = await answered(t, 0);
      expect(await t.heard(WORDS), seen).toBe(1);
      expect(runs.at(-1)!.status, seen).toBe("succeeded");
      expect(Date.now() - since, "not before the wait is over").toBeGreaterThanOrEqual(25_000);
      expect(runs, "one start that waits, not one a minute").toHaveLength(2);
      expect(await connection(t)).toEqual(["not_responding"]);
      expect(opens, seen).toEqual(["start", "start"]);
      expect(notices).toEqual([NEW]);
      expect(t.boxes.has(box!), "the sandbox with the only copy is kept").toBe(true);
    } finally { Object.assign(onlyCopyWait, usual); await t.close(); }
  }, 300_000);

  boxIt("goes on in the same conversation when the sandbox comes back in that time", async () => {
    const t = await neverSaved(), usual = { ...onlyCopyWait };
    try {
      Object.assign(onlyCopyWait, { ms: 25_000, everyMs: 8_000 });
      let asked = 0;
      t.provider.resume = () => ++asked <= 2 ? "expired" : undefined as never;
      t.provider.inspect = () => "active";
      await t.say(WORDS);
      const { notices, opens, seen } = await answered(t, 0);
      expect(await t.heard(WORDS), seen).toBe(1);
      expect(opens.filter(event => event === "start"), seen).toHaveLength(1);
      expect((await t.turns()).at(-1)!.before).toBe(1);
      expect(notices).toEqual([]);
      expect(await connection(t)).toEqual(["not_responding", "back"]);
    } finally { Object.assign(onlyCopyWait, usual); await t.close(); }
  }, 300_000);

  boxIt.each(["damaged", "gone from the store"])("answers the person's message in a new conversation when every save is %s", async how => {
    const t = await refusingSandboxTask(fixture);
    try {
      resetBacklogContinuationPacingForTests(t.db);
      await t.say("Check March.");
      expect((await t.drain()).at(-1)!.status).toBe("succeeded");
      await expect.poll(async () => (await t.db.select().from(nativeHarnessBackups).where(eq(nativeHarnessBackups.issueId, t.issueId))).map(row => row.status),
        { timeout: 15_000 }).toContain("current");
      for (const { reference } of await t.db.select().from(nativeHarnessBackups).where(eq(nativeHarnessBackups.issueId, t.issueId))) {
        const object = `${process.env.PAPERCLIP_STORAGE_S3_ENDPOINT}/${process.env.PAPERCLIP_STORAGE_S3_BUCKET}/${(reference as { objectKey: string }).objectKey}`;
        expect((await fetch(object)).status, "the save is there").toBe(200);
        expect((await fetch(object, how === "damaged" ? { method: "PUT", body: "damaged" } : { method: "DELETE" })).ok).toBe(true);
      }
      for (const name of readdirSync(t.controller, { recursive: true }).map(String)) {
        if (name.includes("failover-backups") && name.endsWith("runner-state.json")) writeFileSync(join(t.controller, name), "{}");
      }
      for (const [id, box] of [...t.boxes]) { t.boxes.delete(id); await box.stop(); }
      await t.say(WORDS);
      await t.drain();
      if (!await t.heard(WORDS)) await serverWorksUntil(t, async () => await t.heard(WORDS) > 0, 200_000);
      const runs = await t.runs(), seen = runs.map(run => `${run.status} ${run.errorCode ?? "-"} fresh=${run.contextSnapshot?.forceFreshSession} ${run.error ?? ""}`).join("\n")
        + JSON.stringify((await t.holds()).map(hold => [hold.kind, hold.cause, hold.status, hold.outcome]));
      expect(await t.heard(WORDS), seen).toBe(1);
      expect(runs.at(-1)!.status, seen).toBe("succeeded");
      expect((await t.opens()).map(open => open.event), seen).toEqual(["start", "start"]);
      expect(runs, "at the first try").toHaveLength(2);
      const notices = (await t.db.select().from(issueComments).where(eq(issueComments.issueId, t.issueId))).map(row => row.body).filter(body => body.startsWith("New session"));
      expect(notices).toEqual([NEW]);
    } finally { await t.close(); }
  }, 420_000);
});
