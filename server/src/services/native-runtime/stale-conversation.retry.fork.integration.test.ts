// The first Retry goes on in a new conversation. A closed or paused task stays as it is, and a stop from before /new counts for nothing.
import { randomUUID } from "node:crypto";
import { eq } from "drizzle-orm";
import request from "supertest";
import { expect } from "vitest";
import { issues, issueTreeHolds } from "@paperclipai/db";
import { describeEmbeddedPostgres, realProcessIt } from "../../__tests__/helpers/native-restart.js";
import { staleConversation, second, guard, t, app, url, retry, saved, tick, revived, between, stopped,
  answered } from "../../__tests__/helpers/stale-conversation.fork.js";

describeEmbeddedPostgres("a saved conversation behind the server's record", () => {
  staleConversation();

  realProcessIt.each(["revived task", "between task", "between chat"])("one Retry answers in a new conversation: %s", async scenario => {
    await saved(scenario === "between chat", scenario !== "revived task");
    if (scenario === "revived task") await revived();
    else await between();
    const old = await stopped();
    expect((await retry()).status).toBe(202);
    await answered(old);
  }, 600_000);

  realProcessIt("a stop from before /new doesn't count for a Retry after it", async () => {
    await saved(true);
    await between();
    await stopped();
    await request(app).post(`${url()}/comments`).send({ body: "/new", clientRequestId: randomUUID() }).expect(201);
    await t.drain();
    const [task] = await t.db.select().from(issues).where(eq(issues.id, t.issueId));
    t.provider.refuse = ({ direction, to }) => direction === "in" && to.includes("/sessions/");
    await t.say(second, { conversationMode: true, conversationSessionGeneration: task!.conversationSessionGeneration });
    expect((await t.drain()).at(-1)!.status).toBe("failed");
    t.provider.refuse = () => false;
    expect((await retry()).status).toBe(202);
    await expect.poll(async () => { await tick(true); return await t.heard(second) > 0 && (await t.runs()).at(-1)!.status === "succeeded"; }, guard).toBe(true);
    // The page would say otherwise that the saved conversation couldn't be opened.
    expect((await t.runs()).at(-1)!.contextSnapshot).not.toHaveProperty("refusedBackupSourceRunId");
  }, 600_000);

  realProcessIt.each(["closed", "paused"])("does not start a %s task on Retry", async state => {
    await saved(false, false);
    await revived();
    await stopped();
    const count = (await t.runs()).length;
    if (state === "closed") await t.db.update(issues).set({ status: "done", completedAt: new Date() }).where(eq(issues.id, t.issueId));
    else await t.db.insert(issueTreeHolds).values({ companyId: t.companyId, rootIssueId: t.issueId, mode: "pause", status: "active", reason: "Paused" });
    expect((await retry()).body.accepted).not.toBe(true);
    expect(await t.drain()).toHaveLength(count);
  }, 600_000);
});
