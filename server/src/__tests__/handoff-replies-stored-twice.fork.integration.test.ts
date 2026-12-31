// A server that takes a run over can store the run's replies a second time: new events, each naming the same Runner event. A new
// conversation is told the last four replies, and each of them once.
import { randomUUID } from "node:crypto";
import { agents, heartbeatRunEvents, heartbeatRuns, issueComments, issues } from "@paperclipai/db";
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
});
