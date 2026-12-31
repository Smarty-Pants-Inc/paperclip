// Fork: a comment on a task that another one blocks starts its agent for an answer only; the task stays blocked. The provider ended before
// it opened the saved conversation. Nothing resumed it, the comment was not heard, and the next message began a new conversation.
import { randomUUID } from "node:crypto";
import { readFile, writeFile } from "node:fs/promises";
import { join } from "node:path";
import { eq } from "drizzle-orm";
import { expect } from "vitest";
import { agents, issueComments, issueRelations, issues } from "@paperclipai/db";
import { describeEmbeddedPostgres, realProcessIt } from "../../__tests__/helpers/native-restart.js";
import { piConversationFixture } from "../../__tests__/helpers/pi-crash-continuation.fork.js";
import { deliverReconciledExecutions, settleUnrecoverableExecutions } from "../execution-recovery-resolution.js";
import { issueService } from "../issues.js";

describeEmbeddedPostgres("a start that only answers a comment on a blocked task, whose provider ended at the opening", () => {
  const open = piConversationFixture();
  /** The provider counts the violet ledger in what each turn gets. */
  async function fallen(by: "person" | "agent") {
    const t = await open("workspace"), { db, heartbeat, companyId, issueId, owner } = t, colleague = randomUUID();
    const [other] = await db.insert(issues).values({ companyId, title: "Get the March file", status: "todo" }).returning();
    await db.insert(issueRelations).values({ companyId, issueId: other!.id, relatedIssueId: issueId, type: "blocks" });
    await db.update(issues).set({ status: "blocked" }).where(eq(issues.id, issueId));
    if (by === "agent") await db.insert(agents).values({ id: colleague, companyId, name: "Colleague", role: "engineer", adapterType: "process", adapterConfig: {}, runtimeConfig: {} });
    const say = async (body: string) => {
      const [comment] = await db.insert(issueComments).values({ companyId, issueId, body,
        ...(by === "agent" ? { authorType: "agent", authorAgentId: colleague } : { authorType: "user", authorUserId: owner }) }).returning();
      await heartbeat.wakeup(t.agentId, { source: "automation", triggerDetail: "system", reason: "issue_commented", requestedByActorType: by === "agent" ? "agent" : "user",
        requestedByActorId: by === "agent" ? colleague : owner, payload: { issueId, commentId: comment!.id, mutation: "comment" },
        contextSnapshot: { issueId, taskId: issueId, wakeCommentId: comment!.id, source: "issue.comment", wakeReason: "issue_commented" } });
    };
    await writeFile(t.mode, "timeout");
    await say("Check the violet ledger");
    const crashed = (await t.drain()).at(-1)!;
    expect(crashed).toMatchObject({ status: "failed", errorCode: "native_provider_process_crashed", contextSnapshot: { dependencyBlockedInteraction: true } });
    const pass = async () => {
      await settleUnrecoverableExecutions(db, new Date());
      await deliverReconciledExecutions(db, heartbeat.wakeup);
      return t.drain();
    };
    const task = async () => (await db.select().from(issues).where(eq(issues.id, issueId)))[0]!;
    return { ...t, other: other!.id, say, pass, task, heard: async () => (await readFile(join(t.root, "deliveries"), "utf8")).trim().split("\n").map(Number) };
  }

  realProcessIt.each(["person", "agent"] as const)("answers the comment once in the same conversation, and the task stays blocked: %s", async by => {
    const t = await fallen(by);
    expect((await t.task()).status).toBe("blocked");
    await writeFile(t.mode, "ok");
    await t.pass();
    const runs = await t.pass();
    expect.soft(runs.slice(2).map(run => [run.status, run.contextSnapshot?.dependencyBlockedInteraction])).toEqual([["succeeded", true]]);
    expect.soft(await t.heard()).toEqual([0, 1]);
    expect.soft(await t.opens()).toEqual(["thread/start:-", t.resume, t.resume]);
    expect(await t.task()).toMatchObject({ status: "blocked", executionRunId: null, checkoutRunId: null });
    expect((await t.holds()).filter(hold => hold.status === "active")).toEqual([]);
  }, 180_000);

  realProcessIt("answers the comment as well when the other task is done meanwhile", async () => {
    const t = await fallen("person");
    await t.db.update(issues).set({ status: "done", completedAt: new Date() }).where(eq(issues.id, t.other));
    await writeFile(t.mode, "ok");
    for (let n = 0; n < 2; n++) await t.pass();
    expect.soft((await t.runs()).slice(2).map(run => run.status)).toEqual(["succeeded"]);
    expect.soft(await t.heard()).toEqual([0, 1]);
    expect(await t.opens()).toEqual(["thread/start:-", t.resume, t.resume]);
  }, 180_000);

  realProcessIt("does not go on once a person decided about the task", async () => {
    const t = await fallen("person");
    await issueService(t.db).update(t.issueId, { status: "backlog", actorUserId: t.owner } as never);
    await writeFile(t.mode, "ok");
    for (let n = 0; n < 2; n++) await t.pass();
    expect((await t.runs()).slice(2).filter(run => run.startedAt)).toEqual([]);
    expect(await t.opens()).toEqual(["thread/start:-", t.resume]);
  }, 180_000);
});
