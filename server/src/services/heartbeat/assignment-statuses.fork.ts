import { parseObject } from "../../adapters/utils.js";

/**
 * Fork: the statuses that a task's opening shows beside its brief: the task's own, and those of the tasks above it. A run
 * records them with a digest of everything else in its assignment. When only statuses changed since the turn that a kept
 * conversation last got, its next turn names the change; the brief it holds is still right.
 */
export type AssignmentStatuses = { digest: string; task: string | null; parents: Array<{ task: string; status: string | null }> };
type Change = { from: string | null; to: string | null };
export type StatusChanges = { task?: Change; parents?: Array<{ task: string } & Change> };

const text = (value: unknown) => typeof value === "string" && value ? value : null;
const parentsOf = (value: unknown) => (Array.isArray(value) ? value : []).map(entry => {
  const parent = parseObject(entry);
  return { task: text(parent.task) ?? "", status: text(parent.status) };
});

export function assignmentStatuses(input: { digest: string; task: unknown; parents: unknown }): AssignmentStatuses {
  return { digest: input.digest, task: text(input.task), parents: parentsOf(input.parents) };
}

/** The statuses that changed, or null when anything else of the assignment changed too, or when the earlier run recorded none. */
export function statusChangesSince(recorded: unknown, current: AssignmentStatuses): StatusChanges | null {
  const saved = parseObject(recorded), parents = parentsOf(saved.parents);
  // Equal digests hold the same parents in the same order: their names are part of the brief.
  if (!text(saved.digest) || saved.digest !== current.digest || parents.length !== current.parents.length) return null;
  const before = text(saved.task);
  const changed = current.parents.flatMap((parent, index) => parent.status === parents[index]!.status ? []
    : [{ task: parent.task, from: parents[index]!.status, to: parent.status }]);
  return {
    ...(before === current.task ? {} : { task: { from: before, to: current.task } }),
    ...(changed.length ? { parents: changed } : {}),
  };
}
