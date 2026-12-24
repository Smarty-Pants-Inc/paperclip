// Fork: two tasks of one agent can work in the same folder, and then in the same sandbox. Each has a conversation of its own. When
// that sandbox is replaced while one of them works, the other one's conversation goes on from its own save, in whichever sandbox the
// folder is by then. Real queue, worker, PostgreSQL, object store, executor and Runner; only the provider and the model are stand-ins.
import { randomUUID } from "node:crypto";
import { eq, sql } from "drizzle-orm";
import { afterEach, beforeEach, expect } from "vitest";
import { environments, issues, nativeHarnessBackups } from "@paperclipai/db";
import { describeEmbeddedPostgres, nativeRestartFixture, realProcessIt } from "../../__tests__/helpers/native-restart.js";
import { boxSupported, objectStorage, refusingSandboxTask } from "../../__tests__/helpers/refusing-sandbox-provider.fork.js";
import { closeWarmNativeSessionsForEnvironment } from "./native-session-executor.js";

describeEmbeddedPostgres("two tasks of one agent in the same folder", () => {
  const fixture = nativeRestartFixture();
  objectStorage(fixture);
  const boxIt = boxSupported ? realProcessIt : realProcessIt.skip;
  let t: Awaited<ReturnType<typeof refusingSandboxTask>>;
  beforeEach(async () => { if (boxSupported) t = await refusingSandboxTask(fixture); });
  afterEach(async () => { await t?.close(); }, 180_000);

  /** One answered message, and its save. */
  async function turn(words: string) {
    await t.say(words);
    const last = (await t.drain()).at(-1)!;
    expect(last.status, `${words}: ${last.error}`).toBe("succeeded");
    await expect.poll(async () => (await t.db.select().from(nativeHarnessBackups).where(eq(nativeHarnessBackups.runId, last.id)))
      .map(row => row.status), { timeout: 60_000, message: `"${words}" is saved` }).toEqual(["current"]);
    return last;
  }
  const newest = () => [...t.boxes.keys()].at(-1)!;
  const newBox = (image: string) => t.db.update(environments).set({ config: sql`${environments.config} || ${JSON.stringify({ from: `box:${image}` })}::jsonb` }).where(eq(environments.id, t.environmentId));
  const idle = () => closeWarmNativeSessionsForEnvironment({ db: t.db, environmentId: t.environmentId, reason: "idle expiry" });

  boxIt.each(["the same sandbox", "the sandbox that came for the other task", "a third sandbox", "the sandbox that came when a wake said expired"])("goes on in %s", async where => {
    const first = await turn("Check March.");
    const old = newest();
    const [task] = await t.db.select().from(issues).where(eq(issues.id, t.issueId)), other = randomUUID();
    await t.db.insert(issues).values({ id: other, companyId: t.companyId, title: "Another matter", status: "in_progress", priority: "medium", assigneeAgentId: t.agentId,
      responsibleUserId: t.owner, createdByUserId: t.owner, projectId: task!.projectId, executionWorkspaceId: task!.executionWorkspaceId,
      executionWorkspacePreference: "reuse_existing", executionWorkspaceSettings: task!.executionWorkspaceSettings });
    await idle();
    t.workOn(other);
    await turn("Another matter.");
    expect(newest(), "both work in one sandbox").toBe(old);
    if (where !== "the same sandbox") {
      if (where.endsWith("expired")) { await idle(); t.provider.resume = () => "expired"; t.provider.inspect = () => "active"; }
      else await newBox("second");
      await turn("The other matter goes on.");
      expect(newest()).not.toBe(old);
      t.provider.resume = undefined;
    }
    await idle();
    if (where === "a third sandbox") await newBox("third");
    t.workOn(t.issueId);
    const back = await turn("Please go on.");
    expect(back.nativeSessionId, "its own conversation").toBe(first.nativeSessionId);
    expect((await t.turns()).at(-1)!.before, "it knows the turn before").toBe(1);
    await turn("And one more.");
    expect((await t.turns()).at(-1)!.before).toBe(2);
    // The other one goes on as well, and knows its own turns.
    await idle();
    t.workOn(other);
    await turn("And the other matter once more.");
    expect((await t.turns()).at(-1)!.before).toBe(where === "the same sandbox" ? 1 : 2);
  }, 240_000);
});
