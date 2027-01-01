import { expect, it } from "vitest";
import type { ExecutionContinuationEnvelope } from "@paperclipai/shared";
import { buildNativeContinuationPrompt, fitsShortTurn, NATIVE_CONTINUATION_PROMPT_MAX_BYTES, newestInShortTurn } from "./native-continuation.js";
import { openingHistory } from "./opening-history-receipt.js";

// Fork: more new messages than one short turn holds. This plays many random backlogs turn by turn, each turn with the receipt of the one
// before, as execution-continuation.ts does. Whatever the sizes, each backlog has to come to an end: every message comes whole, once, or the
// turn that shows it cut says that it does not come again. One that joined an earlier turn at work is read already: a turn names it as
// that or leaves it out, and never owes it. The real provider's side is in long-task-short-turn.fork.integration.test.ts.
type Message = ExecutionContinuationEnvelope["messages"][number];
type Shown = Message & { bodyTruncated?: boolean };
const ISSUE = "00000000-0000-4000-8000-000000000000", AGENT = "agent", TAKEN_BACK = "[Its sender stopped this before it was read.] ";
const SIZES = [[50, 3_000], [1_900, 2_100], [2_800, 6_000], [16_100, 45_000], [100_000, 130_000], [240_000, 256_500], [50, 256_500], [300_000, 400_000]] as const;

/** The same backlogs in every run. */
function random(seed: number) {
  const next = () => (seed = (seed * 1_103_515_245 + 12_345) % 2_147_483_648) / 2_147_483_648;
  next();
  return { next, pick: <T>(list: readonly T[]) => list[Math.floor(next() * list.length)]! };
}

function play(seed: number) {
  const { next, pick } = random(seed * 104_729), [least, most] = pick(SIZES), letters = pick(["x", '",', "\\", "é", "\n"]), takenBack = pick([0, 0.3, 0.6]);
  const message = (size: number, back: boolean, index: number, authors = ["avery", "blake", AGENT]): Message => {
    const author = pick(authors), at = new Date(index * 1_000).toISOString();
    return { id: `00000000-0000-4000-8000-${String(index).padStart(12, "0")}`, authorType: author === AGENT ? "agent" : "user", authorId: author, createdByRunId: author === AGENT ? "run" : null,
      body: `${back ? TAKEN_BACK : ""}A${letters.repeat(Math.ceil(size / letters.length)).slice(0, size)}Z`, createdAt: at, updatedAt: at, deleted: false, sourceTrust: null };
  };
  const count = pick([1, 2, 3, 12, 42, 110, 160].filter(count => count * most < 500_000)), wakeSize = pick([5, 5, 5, 6_000, 18_000, 100_000, 200_000, 255_000, 300_000]);
  // Who writes next: anyone, or only the other agent, so that the current request stays the same. A wake can also come without a message.
  const writers = pick([["avery", "blake", AGENT], [AGENT]]), silent = pick([0, 0, 0.5]);
  const messages = Array.from({ length: count }, (_, index) => message(least + next() * (most - least), next() < takenBack, index + 1));
  const where = `seed ${seed}: ${count} of ${least} to ${most} "${JSON.stringify(letters)}", wakes of ${wakeSize}`, backlog = new Set(messages.map(({ id }) => id));
  const whole = new Set<string>(), shownCut: Record<string, boolean> = {};
  let waiting = new Set(backlog), newest = new Set<string>(), events = 0;
  // Messages that joined the turn before while it was at work.
  const read = new Set<string>(), joins = pick([0, 0, 0.4]);
  const restless = pick([false, true]), happens = () => restless && events < 10 && next() < 0.15 && (events += 1) > 0;
  for (let turn = 1; [...waiting].some(id => backlog.has(id)); turn += 1) {
    expect(turn, `${where}: turns`).toBeLessThanOrEqual(2 * (count + events) + 3);
    // Somebody takes a message back, or edits it. Either way the conversation has to hear of it once more.
    for (const change of ["taken back", "edited"] as const) if (happens()) {
      const at = Math.floor(next() * messages.length), changed = messages[at]!;
      messages[at] = { ...changed, ...(change === "taken back" ? { body: changed.body.startsWith(TAKEN_BACK) ? changed.body : TAKEN_BACK + changed.body }
        : { body: `${changed.body.replace(TAKEN_BACK, "").slice(0, pick([10, 400_000]))}, edited`, updatedAt: new Date((messages.length + turn) * 1_000).toISOString() }) };
      whole.delete(changed.id);
      if (change === "edited") delete shownCut[changed.id];
      waiting.add(changed.id);
      read.delete(changed.id);
    }
    if (next() < joins) {
      messages.push(message(pick([20, 5_000, 200_000]), false, messages.length + 1, ["avery", "blake"]));
      read.add(messages.at(-1)!.id);
    }
    const own = next() < silent ? null : message(wakeSize, false, messages.length + 1, writers);
    if (own) messages.push(own);
    const delta = messages.filter(({ id }) => id === own?.id || waiting.has(id) || newest.has(id) || read.has(id));
    const request = messages.findLast(({ authorType, body }) => authorType === "user" && !body.startsWith(TAKEN_BACK));
    const reason = own ? "issue_commented" : "issue_continuation_needed";
    const continuation = { version: 1, issueId: ISSUE, trigger: { reason, interactionId: null }, originCommentIds: own ? [own.id] : [],
      objectiveSource: request ? { kind: "comment", id: request.id, revision: request.updatedAt } : { kind: "title", id: ISSUE, revision: "t" },
      messages, humanResponses: [], unresolvedInteractionIds: [], resumeDelta: { baseRunId: "before", messages: delta, historyAccounted: true, owedMessageIds: delta.map(({ id }) => id).filter(id => !read.has(id)),
        ...(read.size ? { readByEarlierTurnIds: [...read] } : {}),
        shownCut: Object.fromEntries(delta.filter(({ id }) => shownCut[id]).map(({ id }) => [id, true])) } } as unknown as ExecutionContinuationEnvelope;
    const brief = { title: "t", description: null }, clipped = !!own && own.body.length > 12_000;
    const prompt = buildNativeContinuationPrompt({ previousRunId: "before", issue: brief, previousIssue: brief, wakePayload: { reason, issue: { id: ISSUE, ...brief }, commentIds: own ? [own.id] : [],
      latestCommentId: own?.id ?? null, comments: own ? [{ ...own, body: own.body.slice(0, 12_000), bodyTruncated: clipped }] : [],
      commentWindow: { requestedCount: own ? 1 : 0, includedCount: own ? 1 : 0, missingCount: 0 }, truncated: clipped,
      fallbackFetchNeeded: false, executionContinuation: continuation } });
    expect(prompt, `${where}: the short turn`).not.toBeNull();
    expect(Buffer.byteLength(JSON.stringify(JSON.stringify(prompt))), where).toBeLessThanOrEqual(NATIVE_CONTINUATION_PROMPT_MAX_BYTES);
    const told = JSON.parse(prompt!) as { messages: Shown[]; messagesNote?: string; messagesWaiting?: number; notComingWhole?: { messageIds: string[] }; readByEarlierTurn?: { messageIds: string[] } };
    expect(told.readByEarlierTurn?.messageIds ?? [], `${where}: read before`).toEqual(told.messages.map(({ id }) => id).filter(id => read.has(id)));
    expect(told.messages.filter(({ id, bodyTruncated }) => read.has(id) && bodyTruncated), `${where}: read before, and cut`).toEqual([]);
    if (own) expect(told.messages.map(({ id }) => id), `${where}: the wake's own`).toContain(own.id);
    const settled = new Set(told.notComingWhole?.messageIds), history = openingHistory({ of: "delta", source: delta, shown: told.messages, noted: told.messagesWaiting ?? 0, shortTurn: true,
      settledIds: [...settled], continuation, fitsShortTurn, newestInShortTurn })!;
    expect(history, `${where}: the receipt accounts for every message`).not.toBeNull();
    expect(Object.keys(history.owed).filter(id => read.has(id)), `${where}: read before, and owed`).toEqual([]);
    const shortened = Number(/(\d+) earlier messages? (?:is|are) shortened/.exec(told.messagesNote ?? "")?.[1] ?? 0);
    expect(shortened + (told.messagesWaiting ?? 0), `${where}: what the turn promises`).toBe(Object.keys(history.owed).length);
    // A turn that did not end well tells the conversation nothing for certain.
    if (happens()) continue;
    const readBefore = new Set(read);
    read.clear();
    for (const { id, body, bodyTruncated } of told.messages) {
      if (bodyTruncated) { shownCut[id] = true; continue; }
      expect(whole.has(id), `${where}: ${id} twice`).toBe(false);
      expect(body === messages.find(sent => sent.id === id)!.body, `${where}: ${id} whole`).toBe(true);
      whole.add(id);
    }
    for (const sent of delta) if (!whole.has(sent.id) && !readBefore.has(sent.id) && !settled.has(sent.id) && !Object.hasOwn(history.owed, sent.id)) {
      expect(shownCut[sent.id] && (sent.body.startsWith(TAKEN_BACK) || !fitsShortTurn(sent)), `${where}: ${sent.id} dropped without a word`).toBe(true);
    }
    waiting = new Set(Object.keys(history.owed));
    const last = new Map(messages.filter(({ authorType, body }) => authorType === "user" && !body.startsWith(TAKEN_BACK)).map(({ authorId, id }) => [authorId, id]));
    newest = new Set([...last.values()].filter(id => Object.hasOwn(history.cut, id) && !settled.has(id)));
  }
}

it("brings every backlog of new messages to an end", () => { for (let seed = 1; seed <= 60; seed += 1) play(seed); }, 120_000);
