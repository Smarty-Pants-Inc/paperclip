import { createHash } from "node:crypto";
import { describe, expect, it } from "vitest";
import { defaultGitHubReviewPolicy, type GitHubChatConfiguration } from "@paperclipai/shared";
import {
  GITHUB_SAVED_REVIEW_INSTRUCTIONS_GUIDANCE,
  githubManualMessagePrompt,
  githubReviewConfigurationPrompt,
  githubSavedReviewInstructions,
} from "./chat-github-review-policy.js";

const sha256 = (text: string) => createHash("sha256").update(Buffer.from(text, "utf8")).digest("hex");

function configuration(repositories: GitHubChatConfiguration["repositories"]): GitHubChatConfiguration {
  return {
    version: 1,
    toolsEnabled: true,
    responsibleUserId: "owner-user",
    memberAccess: "all_linked",
    people: [],
    defaults: { ...defaultGitHubReviewPolicy(), instructions: "Default rules." },
    repositories,
  };
}

describe("saved review instructions told to a review run", () => {
  // Multi-byte text: the length is in UTF-8 bytes, not characters.
  const own = "Règles du dépôt — vérifier chaque ligne.\n";
  const other = "Other repository's rules.";
  const saved = configuration({
    "1200": { instructions: other },
    "97531": { instructions: own, ignoredPaths: ["private/**"] },
    "13": { ignoredPaths: ["vendor/**"] },
  });

  it("gives the revision and, for the defaults and this repository's block only, the name, sha256 and UTF-8 length", () => {
    expect(githubSavedReviewInstructions(saved, 35, "97531")).toEqual({
      configurationRevision: 35,
      blocks: [
        { block: "defaults.instructions", sha256: sha256("Default rules."), byteLength: 14 },
        { block: "repositories.97531.instructions", sha256: sha256(own), byteLength: Buffer.byteLength(own) },
      ],
    });
    expect(Buffer.byteLength(own)).toBeGreaterThan(own.length);
  });

  it("never carries another repository's block, the text of a block or any other saved field", () => {
    const result = JSON.stringify(githubSavedReviewInstructions(saved, 35, "97531"));
    for (const text of ["Default rules", "Règles", "Other repository", "1200", sha256(other), "private/**", "vendor/**", "owner-user"])
      expect(result).not.toContain(text);
    for (const block of githubSavedReviewInstructions(saved, 35, "97531").blocks)
      expect(Object.keys(block).sort()).toEqual(["block", "byteLength", "sha256"]);
  });

  it("gives only the defaults block to a repository without its own instructions", () => {
    const result = githubSavedReviewInstructions(saved, 7, "13");
    expect(result.blocks.map(block => block.block)).toEqual(["defaults.instructions"]);
  });

  it("digests an empty block, so an emptied block is told apart from an absent one", () => {
    const result = githubSavedReviewInstructions(configuration({ "5": { instructions: "" } }), 2, "5");
    expect(result.blocks[1]).toEqual({ block: "repositories.5.instructions", sha256: sha256(""), byteLength: 0 });
  });

  it("tells both review prompts what begin_review returns", () => {
    const policy = defaultGitHubReviewPolicy();
    expect(githubReviewConfigurationPrompt(policy, 35)).toContain(GITHUB_SAVED_REVIEW_INSTRUCTIONS_GUIDANCE);
    expect(githubManualMessagePrompt({
      event: "mention", policy, repository: "test/repo", thread: "thread",
      sender: { id: "42", login: "octocat" }, message: "please review",
    })).toContain(GITHUB_SAVED_REVIEW_INSTRUCTIONS_GUIDANCE);
    expect(GITHUB_SAVED_REVIEW_INSTRUCTIONS_GUIDANCE).toContain("never its text");
  });
});
