// Fork: two tasks of one agent work in the same folder, and so in the same sandbox. The one that worked there last has no save that
// opens. That says nothing about the other one: its conversation is saved, and goes on from that save when the sandbox is replaced. Real queue,
// worker, PostgreSQL, object store, executor and Runner; only the provider and the model are stand-ins.
import { randomUUID } from "node:crypto";
import { readdirSync, writeFileSync } from "node:fs";
import { join } from "node:path";
import { and, eq, sql } from "drizzle-orm";
import { afterEach, beforeEach, expect } from "vitest";
import { environments, issueComments, issues, nativeHarnessBackups } from "@paperclipai/db";
import { describeEmbeddedPostgres, nativeRestartFixture, realProcessIt } from "../../__tests__/helpers/native-restart.js";
import { boxSupported, objectStorage, refusingSandboxTask } from "../../__tests__/helpers/refusing-sandbox-provider.fork.js";
import { serverWorksUntil } from "../../__tests__/helpers/server-background-work.fork.js";
import { onlyCopyWait } from "../reusable-sandbox-resume-replacement.js";

const WORDS = "And what about May?";

describeEmbeddedPostgres("a saved task beside one without a save that opens, in one sandbox", () => {
  const fixture = nativeRestartFixture(), usual = { ...onlyCopyWait };
  objectStorage(fixture);
  const boxIt = boxSupported ? realProcessIt : realProcessIt.skip;
  let t: Awaited<ReturnType<typeof refusingSandboxTask>>;
  beforeEach(async () => {
    if (boxSupported) t = await refusingSandboxTask(fixture);
    Object.assign(onlyCopyWait, { ms: 3_000, everyMs: 1_000 });
  });
  afterEach(async () => { Object.assign(onlyCopyWait, usual); await t?.close(); }, 180_000);

  const saves = async (issueId: string) => (await t.db.select({ status: nativeHarnessBackups.status }).from(nativeHarnessBackups).where(eq(nativeHarnessBackups.issueId, issueId))).map(row => row.status);

  boxIt.each((["never saved", "saved, and the save is damaged"] as const).flatMap(neighbour => ["no longer fits its settings", "answers its wake with expired", "does not start"].map(how => [how, neighbour] as const)))(
    "is never told that its save couldn't be opened when the sandbox %s and the other task was %s", async (how, neighbour) => {
    await t.say("Check March.");
    const first = (await t.drain()).at(-1)!;
    expect(first.status, first.error ?? "first turn").toBe("succeeded");
    await expect.poll(() => saves(t.issueId), { timeout: 15_000 }).toEqual(["current"]);
    const [box] = [...t.boxes.keys()], other = randomUUID();
    const [task] = await t.db.select().from(issues).where(eq(issues.id, t.issueId));
    await t.db.insert(issues).values({ id: other, companyId: t.companyId, title: "Another matter", status: "in_progress", priority: "medium", assigneeAgentId: t.agentId,
      responsibleUserId: t.owner, createdByUserId: t.owner, projectId: task!.projectId, executionWorkspaceId: task!.executionWorkspaceId,
      executionWorkspacePreference: "reuse_existing", executionWorkspaceSettings: task!.executionWorkspaceSettings });
    // From the other task's turn on, or once that is saved, no save gets out of this sandbox.
    let closed = neighbour === "never saved";
    let refused = 0;
    t.provider.refuse = async ({ providerLeaseId, direction, to }) => providerLeaseId === box && direction === "out" && to.includes("/failover-backups/")
      && closed && await t.heard("Another matter.") > 0 && ++refused > 0;
    t.workOn(other);
    await t.say("Another matter.");
    const second = (await t.drain()).at(-1)!;
    expect(second.status, second.error ?? "the other task").toBe("succeeded");
    if (closed) await expect.poll(() => refused, { timeout: 15_000 }).toBeGreaterThan(0);
    else {
      await expect.poll(() => saves(other), { timeout: 15_000 }).toEqual(["current"]);
      closed = true;
      const [{ reference } = { reference: null }] = await t.db.select({ reference: nativeHarnessBackups.reference }).from(nativeHarnessBackups).where(eq(nativeHarnessBackups.issueId, other));
      expect((await fetch(`${process.env.PAPERCLIP_STORAGE_S3_ENDPOINT}/${process.env.PAPERCLIP_STORAGE_S3_BUCKET}/${(reference as { objectKey: string }).objectKey}`,
        { method: "PUT", body: "damaged" })).ok).toBe(true);
      // The copies on this server as well. The first task's save opens out of the store.
      for (const name of readdirSync(t.controller, { recursive: true }).map(String)) {
        if (name.includes("failover-backups") && name.endsWith("runner-state.json")) writeFileSync(join(t.controller, name), "{}");
      }
    }
    expect([...t.boxes.keys()], "both work in one sandbox").toEqual([box]);
    if (neighbour === "never saved") expect(await saves(other)).toEqual([]);

    if (how === "no longer fits its settings") {
      await t.db.update(environments).set({ config: sql`${environments.config} || '{"from":"box:second"}'::jsonb` }).where(eq(environments.id, t.environmentId));
    } else {
      t.provider.resume = () => how === "does not start" ? "refused" : "expired";
      t.provider.inspect = () => "active";
    }
    t.workOn(t.issueId);
    await t.say(WORDS);
    await t.drain();
    if (!await t.heard(WORDS)) await serverWorksUntil(t, async () => await t.heard(WORDS) > 0, 120_000);
    const runs = await t.runs(), seen = runs.map(run => `${run.status} ${run.errorCode ?? "-"} ${run.error ?? ""}`).join("\n");
    expect(await t.heard(WORDS), seen).toBe(1);
    expect.soft(runs, seen).toHaveLength(3);
    const told = (await t.db.select({ body: issueComments.body }).from(issueComments).where(and(eq(issueComments.issueId, t.issueId), eq(issueComments.authorType, "system")))).map(row => row.body);
    if (neighbour === "never saved") {
      expect.soft(runs.at(-1)!.nativeSessionId, "its own conversation").toBe(first.nativeSessionId);
      expect.soft((await t.turns()).at(-1)!.before, "it knows the turn before").toBe(1);
      expect.soft(told, "nothing is lost, and nothing is said").toEqual([]);
    }
    // A damaged save on the sandbox's last lease still begins the conversation anew, for either task. But nobody has tried this one's save.
    else expect.soft(told).toEqual(["New session · Earlier messages are still available."]);
    expect([...t.boxes.keys()].filter(id => id !== box), "in another sandbox").toHaveLength(1);
    expect(t.boxes.has(box!), "the only copy of the other task's turn is there").toBe(true);
  }, 240_000);
});
