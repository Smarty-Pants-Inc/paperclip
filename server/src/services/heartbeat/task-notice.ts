/**
 * Fork: what an agent has to know about its own task before it repeats or saves anything from it. Every turn on the task
 * says it, also the short turn of a kept conversation: an earlier turn can be compacted away. It names no reader.
 */
export function taskNotice(task: { visibility?: string | null } | null | undefined): string | null {
  return task?.visibility === "private" ? "This task is private." : null;
}
