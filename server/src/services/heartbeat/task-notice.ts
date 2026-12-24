import { PRIMARY_AGENT_LINK_ORIGIN_KIND } from "@paperclipai/shared";

/**
 * Fork: what an agent has to know about its own task before it repeats or saves anything from it. Every turn on the task
 * says it, also the short turn of a kept conversation: an earlier turn can be compacted away. It names no reader.
 * The thread of a primary agent link is named by its kind, so also while the link is stopped and without the private mark.
 */
export function taskNotice(task: { visibility?: string | null; originKind?: string | null } | null | undefined): string | null {
  return [
    task?.visibility === "private" ? "This task is private." : null,
    task?.originKind === PRIMARY_AGENT_LINK_ORIGIN_KIND
      ? "This task is the thread between your person's agents in two companies. Save nothing from it to memory." : null,
  ].filter(Boolean).join(" ") || null;
}
