import { describe, expect, it } from "vitest";
import { githubAutomaticReviewEvent } from "./chat-github-events.js";

// Fork-only: GitHub cannot create a PR with labels, so `labeled` stands in for the lost `opened`.
function pullPayload(action: string, extra: Record<string, unknown> = {}) {
  return {
    action, repository: { id: 12, full_name: "Test/Repo" }, sender: { id: 77, login: "sender" },
    pull_request: {
      number: 2, title: "Change", body: null, draft: false,
      base: { sha: "a".repeat(40), ref: "main" }, head: { sha: "b".repeat(40), repo: { full_name: "Test/Repo" } },
      user: { id: 42, login: "author", type: "User" }, labels: [{ name: "native-sample" }],
    },
    ...extra,
  };
}

describe("GitHub pull request event parsing (labeled)", () => {
  it("turns a labeled delivery into the lost opened notice and names the added label", () => {
    expect(githubAutomaticReviewEvent(pullPayload("labeled", { label: { name: "native-sample" } }), "delivery"))
      .toMatchObject({ event: "opened", addedLabel: "native-sample", labels: ["native-sample"], headSha: "b".repeat(40), draft: false });
  });
  it("ignores a labeled delivery that names no label", () => {
    expect(githubAutomaticReviewEvent(pullPayload("labeled"), "delivery")).toBeNull();
  });
  it.each(["opened", "synchronize", "reopened", "ready_for_review"])("keeps %s as it is and names no added label", (action) => {
    const context = githubAutomaticReviewEvent(pullPayload(action, { label: { name: "native-sample" } }), "delivery")!;
    expect(context.event).toBe(action);
    expect(context).not.toHaveProperty("addedLabel");
  });
  it.each(["unlabeled", "edited", "closed"])("still drops %s", (action) => {
    expect(githubAutomaticReviewEvent(pullPayload(action, { label: { name: "native-sample" } }), "delivery")).toBeNull();
  });
});
