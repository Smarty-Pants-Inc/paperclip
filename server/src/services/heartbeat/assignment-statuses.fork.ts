import { createHash } from "node:crypto";
import { parseObject } from "../../adapters/utils.js";

/**
 * Fork: the statuses that a task's opening shows beside its brief: the task's own, and those of the tasks above it. A run
 * records them with a digest of everything else in its assignment. When only statuses changed since the turn that a kept
 * conversation last got, its next turn names the change; the brief it holds is still right. Where that is not certain, or
 * a status may not be shown, nothing is compared and the turn is the long one.
 */
export type AssignmentStatuses = { digest: string; task: string | null; parents: Array<{ task: string; status: string | null }>;
  /** The digest of the workspace's branch that the conversation was last told. Only the long turn names it. */
  branch: string | null };

/**
 * What task-context.ts leaves for the comparison, for the start that this context object belongs to. In memory only: the
 * run's row keeps its context, and the mask leaves a status as it is (provider-input-redaction.ts, PROTOCOL_KEY).
 */
export const briefWithoutStatuses = new WeakMap<Record<string, unknown>, { sha256: string; parents: AssignmentStatuses["parents"] }>();

type Change = { from: string | null; to: string | null };
export type StatusChanges = { task?: Change; parents?: Array<{ task: string } & Change> };

const text = (value: unknown) => typeof value === "string" && value ? value : null;
const parentsOf = (value: unknown) => (Array.isArray(value) ? value : []).map(entry => {
  const parent = parseObject(entry);
  return { task: text(parent.task) ?? "", status: text(parent.status) };
});

/** The mask leaves a protocol value such as a status as it is, or refuses the whole input. Here each is asked for by itself, as text. */
type Mask = (text: string) => string;
const hidden = (mask: Mask, task: string | null, parents: AssignmentStatuses["parents"]) =>
  [task, ...parents.flatMap(parent => [parent.task, parent.status])].some(value => value !== null && mask(value) !== value);

/** Null when one of them holds a registered secret's value: a short turn would show it. */
export function assignmentStatuses(input: { digest: string; task: unknown; parents: unknown; branch: unknown; mask: Mask }): AssignmentStatuses | null {
  const task = text(input.task), parents = parentsOf(input.parents);
  return hidden(input.mask, task, parents) ? null
    : { digest: input.digest, task, parents, branch: text(input.branch) && createHash("sha256").update(String(input.branch)).digest("hex") };
}

/** What a short turn leaves known: the statuses of now, and the branch as the conversation was told it before. */
export function statusesAfterShortTurn(recorded: unknown, now: AssignmentStatuses | null): AssignmentStatuses | null {
  const saved = parseObject(recorded);
  return now && { ...now, branch: now.branch && (text(saved.branch) ?? "untold") };
}

/**
 * The statuses that changed, or null when anything else of the assignment changed too, or when the earlier run recorded none.
 * Only for two assignments that differ: when no status explains it, something else is behind it, and that is null as well.
 */
export function statusChangesSince(recorded: unknown, current: AssignmentStatuses, mask: Mask): StatusChanges | null {
  const saved = parseObject(recorded), parents = parentsOf(saved.parents);
  // Equal digests hold the same parents in the same order: their names are part of the brief.
  if (!text(saved.digest) || saved.digest !== current.digest || parents.length !== current.parents.length || text(saved.branch) !== current.branch) return null;
  const before = text(saved.task);
  // A value can be registered after the run that recorded it.
  if (hidden(mask, before, parents)) return null;
  const changed = current.parents.flatMap((parent, index) => parent.status === parents[index]!.status ? []
    : [{ task: parent.task, from: parents[index]!.status, to: parent.status }]);
  if (before === current.task && !changed.length) return null;
  return {
    ...(before === current.task ? {} : { task: { from: before, to: current.task } }),
    ...(changed.length ? { parents: changed } : {}),
  };
}
