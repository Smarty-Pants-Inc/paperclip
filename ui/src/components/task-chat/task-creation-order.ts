import type { TaskChatItem } from "./task-chat-model";

export type CreationCard = Extract<TaskChatItem, { kind: "task_handoff" | "task_created" | "project_created" }>;
export const isCreationCard = (item: TaskChatItem): item is CreationCard =>
  item.kind === "task_handoff" || item.kind === "task_created" || item.kind === "project_created";
const createdIdFor = (card: CreationCard) => card.kind === "task_handoff" ? card.handoff.issueId : card.kind === "task_created" ? card.task.id : card.projectId;
const toolFor = (card: CreationCard) => card.kind === "project_created" ? "create_project" : "create_task";
const timeFor = (card: CreationCard) => Date.parse(card.kind === "task_handoff" ? card.handoff.createdAt : card.timestamp);
export const creationRunIdFor = (card: CreationCard) => card.kind === "task_handoff" ? card.handoff.sourceRunId : card.originRunId;
const keyFor = (card: CreationCard) => `${creationRunIdFor(card)}:${createdIdFor(card)}`;
export type TaskCreationAnchors = Map<string, { id: string; atMs: number }>;

function confirmsTaskCreation(result: string, issueId: string): boolean {
  try {
    const receipt = JSON.parse(result) as { commandId?: unknown; disposition?: unknown; task?: { id?: unknown } } | null;
    return receipt?.commandId === `create-task:${issueId}`
      && receipt.disposition === "applied" && receipt.task?.id === issueId;
  } catch {
    return false;
  }
}

/** Resolve against the whole run so steering never resets creation ordinals. */
export function embedTaskHandoffsAtCreateBoundaries(
  segments: readonly (readonly TaskChatItem[])[],
  cards: readonly CreationCard[],
  anchors: TaskCreationAnchors = new Map(),
): TaskChatItem[][] {
  const unique = [...new Map(cards.map(card => [keyFor(card), card])).values()].sort((a, b) => timeFor(a) - timeFor(b));
  const cardIds = new Set(unique.map(card => card.id));
  const clean = segments.map(items => items.filter(item => !cardIds.has(item.id)));
  const positions = clean.flatMap((items, segment) => items.map((item, index) => {
    const activity = item.kind === "protocol" && item.surface === "provider_activity" && item.family === "tool_execution" ? item : null;
    const name = item.kind === "tool" ? item.rawName ?? item.name : activity?.details.find(detail => detail.label === "Name")?.value;
    const start = "startedAtMs" in item ? item.startedAtMs : "atMs" in item ? item.atMs : undefined;
    const end = item.kind === "tool" ? item.status === "in_progress" || item.status === "pending" ? undefined : item.finishedAtMs
      : activity?.status === "running" ? undefined : activity?.updatedAtMs;
    const authoredAt = "atMs" in item ? item.atMs : start;
    return { id: item.id, segment, index, start, end, authoredAt, tool: item.kind === "tool" || !!activity,
      creation: name?.replaceAll("-", "_").toLowerCase().match(/(?:^|[_.])(create_(?:task|project))$/)?.[1],
      completed: (item.kind === "tool" ? item.status : activity?.status) === "completed",
      result: item.kind === "tool" ? item.detail ?? "" : activity?.output ?? "" };
  }));
  const firstDated = positions.find(position => position.start != null);
  const calls = positions.filter(position => position.tool);
  const matched = unique.map(card => {
    const creations = calls.filter(call => call.creation === toolFor(card));
    if (card.kind === "task_created") {
      return card.originRunId ? creations.find(call => call.completed && confirmsTaskCreation(call.result, card.task.id)) : undefined;
    }
    const retained = anchors.get(keyFor(card));
    if (retained) return calls.find(call => call.id === retained.id);
    const names = (call: (typeof calls)[number]) => (call.start == null || call.start <= timeFor(card)) && call.result.includes(createdIdFor(card));
    // A script returns what the calls inside it returned. The card belongs to the call inside, which starts after the script.
    return creations.find(names) ?? calls.findLast(names);
  });
  const used = new Set(matched.filter(call => !!call));
  const after = new Map<string, CreationCard[]>();
  unique.forEach((card, ordinal) => {
    let call = matched[ordinal];
    if (card.kind === "task_created") {
      if (!call) return;
      const key = `${call.segment}:${call.index}`;
      const atMs = call.authoredAt ?? call.start ?? timeFor(card);
      after.set(key, [...(after.get(key) ?? []), { ...card, atMs }]);
      return;
    }
    const retained = anchors.get(keyFor(card));
    const at = timeFor(card);
    if (!call && !retained) {
      const creations = calls.filter(candidate => candidate.creation === toolFor(card));
      const own = creations[unique.slice(0, ordinal).filter(earlier => toolFor(earlier) === toolFor(card)).length];
      const available = creations.filter(candidate => !used.has(candidate) && (candidate.start == null || candidate.start <= at));
      call = available.includes(own) ? own : available[0];
      if (call) used.add(call);
    }
    const placementAt = retained?.atMs ?? at;
    const anchor = call ?? (!retained ? calls.findLast(candidate => candidate.start != null && candidate.start <= at && (candidate.end == null || candidate.end >= at)) : undefined)
      ?? positions.findLast(position => position.start != null && position.start <= placementAt);
    // A bounded log can start after earlier creations. Their cards belong
    // before the first surviving dated row, not after later creation cards.
    const before = !anchor && firstDated?.start != null && placementAt < firstDated.start ? firstDated : undefined;
    const segment = anchor?.segment ?? before?.segment ?? Math.max(0, clean.length - 1);
    const index = anchor?.index ?? (before?.index ?? clean[segment]?.length ?? 0) - 1;
    const key = `${segment}:${index}`;
    // Keep the card on the same heard-input side as its whole creating call,
    // even when the result arrives after another input acknowledgement.
    const atMs = retained?.atMs ?? call?.authoredAt ?? call?.start ?? at;
    // A transcript substitution may change result text, never creation ownership. A call that only ran at that
    // time, such as the script around a creating call that isn't drawn yet, is no owner.
    if (!retained && call) anchors.set(keyFor(card), { id: call.id, atMs });
    after.set(key, [...(after.get(key) ?? []), { ...card, atMs }]);
  });
  if (!clean.length) clean.push([]);
  return clean.map((items, segment) => [
    ...(after.get(`${segment}:-1`) ?? []),
    ...items.flatMap((item, index) => [item, ...(after.get(`${segment}:${index}`) ?? [])]),
  ]);
}

/** Suggestions retain this owner when acceptance morphs them into created tasks. */
export function taskCreationSourceRunId(item: TaskChatItem): string | null {
  if (item.kind === "task_handoff") return item.handoff.sourceRunId ?? null;
  if (item.kind === "interaction" && item.interaction.kind === "suggest_tasks") {
    return item.interaction.sourceRunId ?? null;
  }
  return null;
}

/**
 * A task card closes its source agent turn, including its final reply and every
 * steering segment. Run ownership is explicit; unavailable history and older
 * handoffs without provenance keep their existing chronological slots.
 * Apply before settled turns merge so a card also preserves its run boundary.
 */
export function orderTaskCreationItems(
  items: TaskChatItem[],
  sourceRunByItemId: ReadonlyMap<string, string>,
): TaskChatItem[] {
  const lastItemByRun = new Map<string, string>();
  for (const item of items) {
    const runId = sourceRunByItemId.get(item.id);
    if (runId) lastItemByRun.set(runId, item.id);
  }
  const cardsByAnchor = new Map<string, TaskChatItem[]>();
  const relocated = new Set<string>();
  for (const item of items) {
    const runId = taskCreationSourceRunId(item);
    const anchorId = runId ? lastItemByRun.get(runId) : undefined;
    if (!anchorId) continue;
    const cards = cardsByAnchor.get(anchorId) ?? [];
    cards.push(item);
    cardsByAnchor.set(anchorId, cards);
    relocated.add(item.id);
  }
  if (relocated.size === 0) return items;
  return items.flatMap(item => relocated.has(item.id)
    ? []
    : [item, ...(cardsByAnchor.get(item.id) ?? [])]);
}
