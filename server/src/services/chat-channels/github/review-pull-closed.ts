import { z } from "zod";
import { and, eq, inArray, isNull } from "drizzle-orm";
import { chatGitHubReviews, issues, type Db } from "@paperclipai/db";
import { logActivity } from "../../activity-log.js";
import { issueService } from "../../issues.js";

const closedPullSchema = z.object({
  action: z.literal("closed"),
  repository: z.object({ id: z.union([z.number().int(), z.string().min(1)]) }),
  pull_request: z.object({
    number: z.number().int().positive(),
    merged: z.boolean().optional(),
    merged_at: z.string().nullable().optional(),
    closed_at: z.string().nullable().optional(),
  }),
});

export function githubPullClosedEvent(payload: unknown) {
  const parsed = closedPullSchema.safeParse(payload);
  return parsed.success ? parsed.data : null;
}

/**
 * A closed or merged pull request needs no more review. Its rows still queued or running with no assessment
 * become `superseded`, and each such row's review task ends as done with one system comment. Rows with an
 * assessment keep their state. The comment is a system write, never a board user's, so the run's responsible
 * user does not change.
 */
export async function settleGitHubReviewsOfClosedPull(
  db: Db,
  endpoint: { id: string; companyId: string },
  event: NonNullable<ReturnType<typeof githubPullClosedEvent>>,
  now = new Date(),
) {
  const open = and(
    eq(chatGitHubReviews.companyId, endpoint.companyId),
    eq(chatGitHubReviews.endpointId, endpoint.id),
    eq(chatGitHubReviews.repositoryId, String(event.repository.id)),
    eq(chatGitHubReviews.pullNumber, event.pull_request.number),
    inArray(chatGitHubReviews.state, ["queued", "running"]),
    isNull(chatGitHubReviews.assessment),
  );
  const rows = await db.select({ id: chatGitHubReviews.id, issueId: chatGitHubReviews.issueId })
    .from(chatGitHubReviews).where(open);
  if (rows.length === 0) return;
  const merged = event.pull_request.merged === true;
  const when = new Date(event.pull_request.merged_at ?? event.pull_request.closed_at ?? now);
  const closedAt = (Number.isNaN(when.getTime()) ? now : when).toISOString();
  const tasks = issueService(db);
  for (const issueId of new Set(rows.map(row => row.issueId))) {
    const [task] = await db.select({ id: issues.id, status: issues.status, identifier: issues.identifier })
      .from(issues).where(and(eq(issues.id, issueId), eq(issues.companyId, endpoint.companyId)));
    if (!task || task.status === "done" || task.status === "cancelled") continue;
    await tasks.addComment(
      task.id,
      `Its pull request was ${merged ? "merged" : "closed"} at ${closedAt}; this review task ends.`,
      {},
      { authorType: "system" },
    );
    const updated = await tasks.update(task.id, { status: "done" });
    if (!updated) continue;
    await logActivity(db, {
      companyId: endpoint.companyId,
      actorType: "system",
      actorId: "github-pull-closed",
      action: "issue.updated",
      entityType: "issue",
      entityId: task.id,
      issueId: task.id,
      details: { status: "done", identifier: task.identifier, source: "github_pull_request_closed",
        _previous: { status: task.status } },
    });
  }
  await db.update(chatGitHubReviews).set({ state: "superseded", updatedAt: now })
    .where(and(inArray(chatGitHubReviews.id, rows.map(row => row.id)), open));
}
