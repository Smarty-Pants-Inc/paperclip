// Fork: a message that its sender took back with a Stop is no request of a turn that works for somebody else: not when that person presses Retry, and
// not when it only had a picture. Real queue, Stop route, Retry, executor, Runner and PostgreSQL. The model is a stand-in that writes down what it is given.
import { randomUUID } from "node:crypto";
import { and, eq } from "drizzle-orm";
import express from "express";
import request from "supertest";
import { expect } from "vitest";
import { assets, authUsers, companyMemberships, heartbeatRuns, issueAttachments, issueComments, issues } from "@paperclipai/db";
import { describeEmbeddedPostgres, realProcessIt } from "../../__tests__/helpers/native-restart.js";
import { piConversationFixture } from "../../__tests__/helpers/pi-crash-continuation.fork.js";
import { agentRoutes } from "../../routes/agents.js";
import { NO_REQUEST_LEFT } from "../person-stop-result.js";
import { requestTaskRetry } from "../task-retry.js";

const APRIL = "Check April.", MAY = "Check May.";

describeEmbeddedPostgres("a message that its sender took back, in another person's turn", () => {
  const open = piConversationFixture();

  /** Ben asks for the task. While his start is prepared, Anna writes and presses Stop. */
  async function annaStops(body: string, picture = false, together = false) {
    const t = await open(), anna = t.owner, ben = randomUUID(), { db, companyId, agentId, issueId } = t;
    await db.insert(authUsers).values({ id: ben, name: "Ben", email: `${ben}@example.test`, emailVerified: true, createdAt: new Date(), updatedAt: new Date() });
    await db.insert(companyMemberships).values({ companyId, principalId: ben, principalType: "user", status: "active", membershipRole: "admin" });
    const start = async (person: string, commentId?: string) => {
      await t.heartbeat.wakeup(agentId, { source: commentId ? "automation" : "on_demand", triggerDetail: commentId ? "system" : "manual", reason: commentId ? "issue_commented" : "manual",
        requestedByActorType: "user", requestedByActorId: person, payload: { issueId, ...(commentId ? { commentId, mutation: "comment" } : {}) },
        contextSnapshot: { issueId, taskId: issueId, ...(commentId ? { wakeCommentId: commentId, source: "issue.comment", wakeReason: "issue_commented" } : {}) } });
    };
    const say = async (person: string, text: string, withPicture = false) => {
      const [comment] = await db.insert(issueComments).values({ companyId, issueId, authorType: "user", authorUserId: person, body: text }).returning();
      if (withPicture) {
        const [asset] = await db.insert(assets).values({ companyId, provider: "local_disk", objectKey: comment!.id, originalFilename: "april.png", contentType: "image/png", byteSize: 3,
          sha256: "0".repeat(64) }).returning();
        await db.insert(issueAttachments).values({ companyId, issueId, assetId: asset!.id, issueCommentId: comment!.id });
      }
      await start(person, comment!.id);
      return comment!.id;
    };
    const app = express().use(express.json(), (req, _res, next) => {
      req.actor = { type: "board", source: "session", userId: anna, companyIds: [companyId], isInstanceAdmin: true };
      next();
    }).use("/api", agentRoutes(db, {}));
    const reopen = () => db.update(issues).set({ status: "in_progress", completedAt: null }).where(eq(issues.id, issueId));
    let april = "", stopped = "";
    if (together) {
      // Both write before the start: one turn was to bring both.
      t.edits.holdClaim = true;
      await say(ben, MAY);
      april = await say(anna, body);
      t.edits.holdClaim = false;
    }
    t.edits.beforeDispatch = async () => {
      t.edits.beforeDispatch = undefined;
      stopped = (await t.runs()).at(-1)!.id;
      if (!together) april = await say(anna, body, picture);
      await request(app).post(`/api/heartbeat-runs/${stopped}/cancel`).send({}).expect(200);
    };
    if (!together) await start(ben);
    await t.drain();
    const [run] = await db.select().from(heartbeatRuns).where(and(eq(heartbeatRuns.id, stopped), eq(heartbeatRuns.companyId, companyId)));
    expect(run!.resultJson?.personStop, "her message went back to her").toMatchObject({ returned: [april] });
    const before = (await t.inputs()).length;
    /** What the next turn is given, and what it has to fulfil. */
    const next = async () => {
      await t.drain();
      const last = (await t.runs()).at(-1)!, inputs = await t.inputs();
      expect(last.status, last.error ?? "").toBe("succeeded");
      expect(inputs).toHaveLength(before + 1);
      const text = inputs.at(-1)!;
      return { text, asked: [...text.matchAll(/requirement\\*":\\*"(.*?)\\*"/g)].map(match => match[1]!) };
    };
    return { ...t, ben, anna, april, stopped, say, start, reopen, next,
      retry: async (person: string) => {
        const retry = await requestTaskRetry({ db, companyId, issueId, actorId: person, actorSource: "session", observedRunId: stopped, idempotencyKey: randomUUID() });
        expect(retry.accepted).toBe(true);
        await t.heartbeat.resumeTaskRetry(companyId, retry.requestId!);
      } };
  }

  realProcessIt("Ben's Retry of his start doesn't ask for it", async () => {
    const t = await annaStops(APRIL);
    await t.reopen();
    await t.retry(t.ben);
    const turn = await t.next();
    expect(turn.asked.join("\n")).not.toContain(APRIL);
    expect(turn.asked, "the task's own work, or a question to her").toEqual([NO_REQUEST_LEFT]);
    expect(turn.text).toMatch(/\[Its sender stopped this [^\]]*\] (\[No other message [^\]]*\] )?Check April\./);
  }, 180_000);

  realProcessIt("Ben's Retry asks for his own message only, when one start was to bring both", async () => {
    const t = await annaStops(APRIL, false, true);
    await t.reopen();
    await t.retry(t.ben);
    const turn = await t.next();
    expect(turn.asked.join("\n")).toContain(MAY);
    expect(turn.asked.join("\n")).not.toContain(APRIL);
    expect(turn.text.replace(/\[Its sender stopped this [^\]]*\] Check April\./g, "")).not.toContain(APRIL);
  }, 180_000);

  realProcessIt("Anna's own Retry asks for it again", async () => {
    const t = await annaStops(APRIL);
    await t.reopen();
    await t.retry(t.anna);
    const turn = await t.next();
    expect(turn.text).toContain(APRIL);
    expect(turn.text).not.toContain("Its sender stopped this");
  }, 180_000);

  realProcessIt("a picture without words that she took back is nothing to fulfil either", async () => {
    const t = await annaStops(" ", true);
    await t.reopen();
    await t.start(t.ben);
    const turn = await t.next();
    expect(turn.asked.join("\n")).not.toContain("Its sender stopped this");
    expect(turn.asked.join("\n")).toContain("Check March");
  }, 180_000);
});
