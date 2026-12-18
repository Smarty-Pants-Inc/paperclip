import { and, eq } from "drizzle-orm";
import { expect, it } from "vitest";
import { chatActions, heartbeatRuns, issues, projects, toolPolicies } from "@paperclipai/db";
import { githubChatReviewService } from "../../services/chat-github-reviews.js";
import { describeEmbeddedPostgres } from "./providers.js";
import { createChatChannelHarness } from "./harness.js";
import { createGitHubHarness } from "./github-harness.js";
import { createGitHubReviewHarness } from "./github-review-harness.js";

describeEmbeddedPostgres("staged bot replies after a project move", () => {
  const h = createChatChannelHarness();
  const reviews = createGitHubReviewHarness(h, createGitHubHarness(h));

  it.each([false, true])("rechecks a projectless admission against the destination's block: %s", async blocked => {
    const f = await reviews.toolReplyFixture();
    const db = h.db;
    const [project] = await db.insert(projects).values({ companyId: f.companyId, name: "Destination" }).returning();
    await db.update(heartbeatRuns).set({ contextSnapshot: { ...f.run.contextSnapshot, admittedProjectId: null } })
      .where(eq(heartbeatRuns.id, f.run.id));
    await db.update(issues).set({ projectId: project!.id }).where(eq(issues.id, f.session.issueId));
    if (blocked) await db.insert(toolPolicies).values({ companyId: f.companyId, name: "No publication here", policyType: "block",
      selectors: { projectId: project!.id, connectionId: f.endpoint.connectionId! } });
    // Use the existing local provider fixture. The real publication queue performs its own policy check after staging.
    await githubChatReviewService(db, f.providerFetch).execute(f.session, "comment", {
      body: "Checked the requested change.", idempotencyKey: "project-review",
    });
    const actions = await db.select().from(chatActions).where(and(eq(chatActions.endpointId, f.endpoint.id),
      eq(chatActions.kind, "github_review_publication")));
    expect(actions.map(action => action.status)).toEqual([blocked ? "cancelled" : "processed"]);
    expect(f.responseWrites).toHaveLength(blocked ? 0 : 1);
  });
});
