
// Fork-only cases moved out of LiveUpdatesProvider.test.ts, which stays byte-equal to upstream
// paperclipai/paperclip. Setup and helpers are copied from that file.
// @vitest-environment node

const { getCommentMock } = vi.hoisted(() => ({
  getCommentMock: vi.fn(),
}));

vi.mock("../api/issues", () => ({
  issuesApi: {
    getComment: getCommentMock,
  },
}));

import { describe, expect, it, vi } from "vitest";
import { __liveUpdatesTestUtils } from "./LiveUpdatesProvider";
import { queryKeys } from "../lib/queryKeys";

describe("LiveUpdatesProvider issue invalidation", () => {
  it("keeps visible issue comment updates inactive-only instead of active refetching", () => {
    const invalidations: unknown[] = [];
    const queryClient = {
      getQueryCache: () => ({ findAll: () => [] }),
      invalidateQueries: (input: unknown) => {
        invalidations.push(input);
      },
      getQueryData: (key: unknown) => {
        if (JSON.stringify(key) === JSON.stringify(queryKeys.issues.detail("PAP-759"))) {
          return {
            id: "issue-1",
            identifier: "PAP-759",
            assigneeAgentId: "agent-1",
          };
        }
        return undefined;
      },
    };

    __liveUpdatesTestUtils.invalidateActivityQueries(
      queryClient as never,
      "company-1",
      {
        entityType: "issue",
        entityId: "issue-1",
        action: "issue.comment_added",
        actorType: "agent",
        actorId: "agent-1",
        details: {
          identifier: "PAP-759",
          commentId: "comment-1",
          bodySnippet: "New agent comment",
        },
      },
      { userId: null, agentId: null },
      { pathname: "/PAP/issues/PAP-759", isForegrounded: true },
    );

    expect(invalidations).toContainEqual({
      queryKey: queryKeys.issues.detail("issue-1"),
      refetchType: "inactive",
    });
    expect(invalidations).toContainEqual({
      queryKey: queryKeys.issues.activity("issue-1"),
      refetchType: "inactive",
    });
    expect(invalidations).toContainEqual({
      queryKey: queryKeys.issues.comments("issue-1"),
      refetchType: "inactive",
    });
    // A continuous run can save an answer without a terminal status event.
    // Its reply receipts must catch up without relying on the foreground poll.
    expect(invalidations).toContainEqual({ queryKey: queryKeys.issues.runs("issue-1") });
    expect(invalidations).toContainEqual({ queryKey: queryKeys.issues.runs("PAP-759") });
    for (const actorType of ["agent", "user"]) {
      invalidations.length = 0;
      __liveUpdatesTestUtils.invalidateActivityQueries(queryClient as never, "company-1", {
        entityType: "issue", entityId: "issue-1", action: "issue.comment_added", actorType,
        actorId: "agent-1", notificationDetails: { commentId: "comment-1" },
      }, { userId: null, agentId: null }, { pathname: "/PAP/issues/PAP-759", isForegrounded: false });
      expect(invalidations.some(input => JSON.stringify(input) === JSON.stringify({ queryKey: queryKeys.issues.runs("issue-1") })))
        .toBe(actorType === "agent");
    }
  });
});
