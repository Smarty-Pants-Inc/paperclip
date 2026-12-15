import { describe, expect, it } from "vitest";
import type { IssueQueuedCommentEntry, IssueQueuedCommentQueue } from "@paperclipai/shared";
import { normalizeIssueQueuedCommentQueue, queuedCommentHeldFromLiveReply } from "./issue-queued-comment-queue";

// A plain Send in a chat expects to join the live reply ("Sending into this reply"). When the server holds the
// message for its own run (automaticHold), the composer must stop showing it as joining this reply.
function queue(entries: Array<Partial<IssueQueuedCommentEntry> & { id: string }>,
  steeringDisposition: IssueQueuedCommentQueue["steeringDisposition"] = "available"): IssueQueuedCommentQueue {
  return {
    issueId: "issue-1", queueId: "queue-1", state: "deferred", targetRunId: "run-1", revision: "rev-1",
    protocol: "paperclip_runner_v1", steeringDisposition,
    entries: entries.map(({ id, ...extra }, position) => ({
      comment: { id, body: id, companyId: "company-1", issueId: "issue-1", authorType: "user", authorAgentId: null,
        authorUserId: "user-1", createdAt: new Date(), updatedAt: new Date() } as IssueQueuedCommentEntry["comment"],
      position, canEdit: true, canDiscard: true, ...extra,
    })),
  };
}

describe("a queued chat message the server holds from the live reply", () => {
  it("is held when its entry carries the server's hold, even while steering is available", () => {
    expect(queuedCommentHeldFromLiveReply(queue([{ id: "kiwi", automaticHold: "until_first_reply" }]), "kiwi")).toBe(true);
  });

  it("keeps today's rules otherwise", () => {
    expect(queuedCommentHeldFromLiveReply(queue([{ id: "kiwi" }]), "kiwi")).toBe(false);
    expect(queuedCommentHeldFromLiveReply(queue([{ id: "kiwi" }], "temporarily_unavailable"), "kiwi")).toBe(true);
    expect(queuedCommentHeldFromLiveReply(queue([{ id: "other" }]), "kiwi")).toBe(false);
    expect(queuedCommentHeldFromLiveReply(null, "kiwi")).toBe(false);
  });

  it("keeps the hold through the client's queue normalization", () => {
    const normalized = normalizeIssueQueuedCommentQueue(JSON.parse(JSON.stringify(
      queue([{ id: "kiwi", automaticHold: "until_first_reply" }]))), "issue-1");
    expect(normalized.entries[0]).toMatchObject({ automaticHold: "until_first_reply" });
  });
});
