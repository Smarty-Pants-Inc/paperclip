import type { IssueComment } from "@paperclipai/shared";

/** The server marks a task-field refusal system-owned, but it is a person-facing diagnostic:
 * the thread views must keep it visible so the person sees which task field to change. */
export function isTaskFieldRefusalNotice(
  comment: Pick<IssueComment, "authorType" | "presentation" | "metadata">,
): boolean {
  if (comment.authorType !== "system") return false;
  if (comment.presentation?.kind !== "system_notice" || comment.presentation.title !== "Message not sent") return false;
  const rows = (comment.metadata?.sections ?? []).flatMap(section => section.rows ?? []);
  const failureCode = rows.find(row => row.type === "key_value" && row.label === "Failure code");
  return failureCode?.type === "key_value" && failureCode.value === "setup_failed";
}
