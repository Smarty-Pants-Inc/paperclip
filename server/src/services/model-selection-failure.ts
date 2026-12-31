import { and, eq, isNull } from "drizzle-orm";
import { heartbeatRuns, issueComments, issues, type Db } from "@paperclipai/db";
import { PI_MODEL_PROVIDER_REQUIRED } from "../adapters/pi-model-selection.js";
import { ANTIGRAVITY_MODEL_NOT_GEMINI } from "./native-runtime/provider-profile.js";
import type { issueService } from "./issues.js";

type FailedSelectionRun = Pick<typeof heartbeatRuns.$inferSelect,
  "id" | "companyId" | "status" | "errorCode" | "error" | "contextSnapshot">;

export function isModelSelectionFailureCode(code: string | null | undefined) {
  return code === PI_MODEL_PROVIDER_REQUIRED || code === ANTIGRAVITY_MODEL_NOT_GEMINI;
}

/** Repairable, run-keyed notice; the issue lock fences concurrent finalizers/recovery. */
export async function ensureModelSelectionFailureNotice(
  db: Db,
  run: FailedSelectionRun,
  addComment: ReturnType<typeof issueService>["addComment"],
) {
  if (run.status !== "failed" || !isModelSelectionFailureCode(run.errorCode)) return;
  const issueId = run.contextSnapshot?.issueId;
  if (typeof issueId !== "string" || !issueId) return;
  await db.transaction(async tx => {
    const [issue] = await tx.select({ id: issues.id }).from(issues)
      .where(and(eq(issues.id, issueId), eq(issues.companyId, run.companyId))).for("update");
    if (!issue) return;
    const [existing] = await tx.select({ id: issueComments.id }).from(issueComments).where(and(
      eq(issueComments.companyId, run.companyId), eq(issueComments.issueId, issueId),
      eq(issueComments.createdByRunId, run.id), eq(issueComments.authorType, "system"),
      eq(issueComments.origin, "comment"), isNull(issueComments.deletedAt),
    )).limit(1);
    if (existing) return;
    const fallback = run.errorCode === ANTIGRAVITY_MODEL_NOT_GEMINI
      ? "Google Antigravity requires a Gemini model."
      : "Pi requires a provider/model selection before this message can run.";
    await addComment(issueId, run.error ?? fallback,
      { runId: run.id }, { authorType: "system" }, tx);
  });
}
