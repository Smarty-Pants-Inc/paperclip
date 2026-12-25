// Fork: a provider refused a task's text, and the task waits for another one. When that one is done, the same text must not go to the
// same provider again by itself, also when the refused conversation can't be found any more. Real queue, worker, PostgreSQL, executor and
// Runner; the sandbox provider and the model are stand-ins. The model's provider refuses every turn.
import { randomUUID } from "node:crypto";
import { existsSync } from "node:fs";
import { join } from "node:path";
import { and, eq } from "drizzle-orm";
import { afterEach, expect } from "vitest";
import { agentTaskSessions, agentWakeupRequests, issueRelations, issues, nativeHarnessBackups } from "@paperclipai/db";
import { describeEmbeddedPostgres, nativeRestartFixture, realProcessIt } from "../../__tests__/helpers/native-restart.js";
import { boxSupported, objectStorage, refusingSandboxTask } from "../../__tests__/helpers/refusing-sandbox-provider.fork.js";
import { serverWorksUntil } from "../../__tests__/helpers/server-background-work.fork.js";
import { REFUSED_TEXT_STANDS_REASON } from "../issue-dependency-wakeups.js";
import { issueService } from "../issues.js";
import { closeWarmNativeSessionsForEnvironment } from "./native-session-executor.js";

describeEmbeddedPostgres("a refused task whose last blocker closes", () => {
  const fixture = nativeRestartFixture();
  objectStorage(fixture);
  let t: Awaited<ReturnType<typeof refusingSandboxTask>>, armed: ReturnType<typeof setInterval> | undefined;
  afterEach(async () => { clearInterval(armed); await t?.close(); });

  (boxSupported ? realProcessIt : realProcessIt.skip).each<[string, () => Promise<unknown>, number]>([
    ["the refused conversation is still saved", async () => undefined, 0],
    ["the refused conversation is gone", async () => { await t.db.delete(agentTaskSessions).where(eq(agentTaskSessions.companyId, t.companyId)); }, 0],
    ["a person has begun a fresh session since", async () => { expect(await t.heartbeat.resetRuntimeSession(t.agentId, { taskKey: t.issueId })).toMatchObject({ clearedTaskSessions: 1 }); }, 1],
  ])("%s", async (_name, since, more) => {
    t = await refusingSandboxTask(fixture);
    t.provider.reopenRecordedFolder = true;
    await t.say("Check March.");
    const first = (await t.drain())[0]!;
    expect(first.status, first.error ?? "first turn").toBe("succeeded");
    await expect.poll(async () => (await t.db.select().from(nativeHarnessBackups).where(and(eq(nativeHarnessBackups.issueId, t.issueId), eq(nativeHarnessBackups.status, "current")))).length, { timeout: 60_000 }).toBe(1);
    // The task waits for another one, and a person's message starts a run on it.
    const other = randomUUID();
    await t.db.insert(issues).values({ id: other, companyId: t.companyId, title: "Close March", status: "in_progress", responsibleUserId: t.owner });
    await t.db.insert(issueRelations).values({ companyId: t.companyId, issueId: other, relatedIssueId: t.issueId, type: "blocks" });
    const refuse = () => t.refuseNextTurn("at once");
    await refuse();
    armed = setInterval(() => { if (!existsSync(join(t.controller, "..", "model", "refuse-next-turn"))) void refuse().catch(() => undefined); }, 40);
    await t.say("Can you look at April as well?");
    await t.drain();
    await issueService(t.db).update(t.issueId, { status: "blocked" });
    await serverWorksUntil(t, async () => (await t.runs()).at(-1)!.finishedAt !== null, 60_000);
    expect((await t.runs()).at(-1)!.resultJson, "refused").toMatchObject({ providerFailure: { providerCode: "provider_policy_refusal" } });
    const turns = (await t.turns()).length;
    await closeWarmNativeSessionsForEnvironment({ db: t.db, environmentId: t.environmentId, reason: "idle expiry" });
    await since();
    await issueService(t.db).update(other, { status: "done" });
    await t.heartbeat.reconcileResolvedDependencyWakes({ companyId: t.companyId, blockerIssueId: other });
    const held = async () => (await t.db.select().from(agentWakeupRequests).where(and(eq(agentWakeupRequests.agentId, t.agentId), eq(agentWakeupRequests.reason, REFUSED_TEXT_STANDS_REASON)))).length > 0;
    await serverWorksUntil(t, async () => await held() || (await t.turns()).length > turns, 60_000);
    expect((await t.turns()).length - turns, "turns that the provider got after the refusal").toBe(more);
    const [task] = await t.db.select().from(issues).where(eq(issues.id, t.issueId));
    if (!more) expect(task).toMatchObject({ status: "blocked", unblockDescriptor: { owner: "board" } });
  }, 300_000);
});
