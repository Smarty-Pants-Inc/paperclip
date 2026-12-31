// A server that takes a run over can store the run's replies a second time: new events, each naming the same Runner event. A new
// conversation is told the last four replies, and each of them once.
import { randomUUID } from "node:crypto";
import { agents, authUsers, heartbeatRunEvents, heartbeatRuns, issueComments, issues, runIdentityContexts } from "@paperclipai/db";
import { expect, it } from "vitest";
import { buildNativeSessionHandoff } from "../services/native-runtime/native-session-handoff.js";
import { describeEmbeddedPostgres, seedCompanyWithBoardAccess, useEmbeddedPostgres } from "./helpers/route-test-harness.js";

describeEmbeddedPostgres("the replies a new conversation is told", () => {
  const ctx = useEmbeddedPostgres("paperclip-handoff-replies-");

  it.each([{ named: true, told: ["Reply 5", "Reply 4", "Reply 3", "Reply 2"] }, { named: false, told: ["Reply 5", "Reply 4", "Reply 3", "Reply 5"] }])(
    "takes a reply that was stored three times once when it names its Runner event: %o", async ({ named, told }) => {
      const { db } = ctx, { companyId, userId } = await seedCompanyWithBoardAccess(db, "Handoff");
      const [agent] = await db.insert(agents).values({ companyId, name: "Worker", adapterType: "paperclip_runner" }).returning();
      const issueId = randomUUID(), runId = randomUUID(), at = Date.now() - 60_000;
      await db.insert(issues).values({ id: issueId, companyId, title: "Replies", assigneeAgentId: agent!.id });
      await db.insert(issueComments).values({ companyId, issueId, authorUserId: userId, body: "Please answer.", createdAt: new Date(at) });
      await db.insert(heartbeatRuns).values({ id: runId, companyId, agentId: agent!.id, invocationSource: "on_demand", status: "running",
        nativeIssueId: issueId, contextSnapshot: { issueId }, createdAt: new Date(at) });
      const replies = [1, 2, 3, 4, 5];
      await db.insert(heartbeatRunEvents).values([...replies, 3, 4, 5, 3, 4, 5].map((reply, index) => ({
        companyId, runId, agentId: agent!.id, seq: index + 1, eventType: "item.completed", createdAt: new Date(at + 1_000 * (index + 1)),
        payload: { prpEvent: { schema: "paperclip.prp.event.v1", schemaVersion: 1, sourceKind: "runner", runId, eventType: "item.completed", itemId: `reply-${reply}`,
          ...(named ? { runnerDelivery: { sourceEventId: `runner:${reply}`, sourceSeq: reply, ordinal: 0 } } : {}),
          payload: { itemId: `reply-${reply}`, kind: "agentMessage", channel: "final", text: `Reply ${reply}` } } },
      })));
      const packet = await buildNativeSessionHandoff({ db, companyId, issueId, agentId: agent!.id, before: new Date() });
      const { entries } = JSON.parse(packet!.split("\n").at(-1)!) as { entries: Array<Record<string, unknown>> };
      expect(entries.filter(entry => entry.kind === "agent_reply").map(entry => entry.body)).toEqual(told);
      expect(packet).not.toContain("runner:");
    });

  // What the run posted stands on the task as a comment. Its other words are told only to the person it acted for all the time.
  it.each([["the same person", true], ["another person", false], ["the same person, after somebody else had steered into the run", false], ["nobody in particular", false]] as const)(
    "tells %s an earlier run's unposted words: %s", async (whom, told) => {
      const { db } = ctx, { companyId, userId } = await seedCompanyWithBoardAccess(db, "Handoff");
      const [agent] = await db.insert(agents).values({ companyId, name: "Worker", adapterType: "paperclip_runner" }).returning();
      const issueId = randomUUID(), runId = randomUUID(), other = randomUUID(), at = Date.now() - 60_000;
      await db.insert(authUsers).values({ id: other, name: "Other", email: `${other}@example.test`, emailVerified: true, createdAt: new Date(), updatedAt: new Date() });
      await db.insert(issues).values({ id: issueId, companyId, title: "Replies", assigneeAgentId: agent!.id });
      await db.insert(heartbeatRuns).values({ id: runId, companyId, agentId: agent!.id, invocationSource: "on_demand", status: "succeeded", responsibleUserId: userId,
        nativeIssueId: issueId, contextSnapshot: { issueId }, createdAt: new Date(at), finishedAt: new Date(at + 5_000),
        runnerProfileJson: { sessionCheckpoint: { semanticResult: { summary: "The summary that nobody posted." } } } });
      if (whom.includes("steered")) await db.insert(runIdentityContexts).values([["opening", userId], ["steering", other]].map(([cause, person], revision) => ({
        companyId, runId, revision: revision + 1, cause: cause!, correlationId: `${cause}:${runId}`, status: "accepted", responsibleUserId: person! })));
      await db.insert(issueComments).values([
        { companyId, issueId, authorUserId: userId, body: "Please answer.", createdAt: new Date(at) },
        { companyId, issueId, authorType: "agent", authorAgentId: agent!.id, createdByRunId: runId, body: "The answer that was posted.", createdAt: new Date(at + 4_000) }]);
      await db.insert(heartbeatRunEvents).values({ companyId, runId, agentId: agent!.id, seq: 1, eventType: "item.completed", createdAt: new Date(at + 1_000),
        payload: { prpEvent: { eventType: "item.completed", payload: { itemId: "draft", kind: "agentMessage", channel: "final", text: "The draft that nobody posted." } } } });
      const packet = await buildNativeSessionHandoff({ db, companyId, issueId, agentId: agent!.id, before: new Date(),
        person: whom === "another person" ? other : whom === "nobody in particular" ? null : userId });
      expect(packet).toContain("The answer that was posted.");
      for (const words of ["The draft that nobody posted.", "The summary that nobody posted."]) expect(packet!.includes(words), words).toBe(told);
    });
});
