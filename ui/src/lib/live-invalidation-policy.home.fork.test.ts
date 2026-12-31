import { describe, expect, it } from "vitest";
import { shouldReconcileOnInitialHealthyOpen } from "./live-invalidation-policy";
import { queryKeys } from "./queryKeys";

describe("the redirect home while the live connection opens", () => {
  const fetching = { data: undefined, dataUpdatedAt: 0, fetchStatus: "fetching" };

  it("marks a question that is still open, as a change since it was sent would otherwise be missed", () => {
    const queryKey = queryKeys.primaryAgent.home("garden", "ava", 7);
    expect(shouldReconcileOnInitialHealthyOpen("garden", { queryKey, state: fetching })).toBe(true);
    expect(shouldReconcileOnInitialHealthyOpen("river", { queryKey, state: fetching })).toBe(false);
  });

  it("still skips the sidebar's own read under way", () => {
    const queryKey = queryKeys.primaryAgent.mine("garden", "ava");
    expect(shouldReconcileOnInitialHealthyOpen("garden", { queryKey, state: fetching })).toBe(false);
  });
});
