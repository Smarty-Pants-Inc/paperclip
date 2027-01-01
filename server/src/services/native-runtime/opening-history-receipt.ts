import type { ExecutionContinuationEnvelope, SourceTrustMetadata } from "@paperclipai/shared";
import { saysTakenBack } from "../person-stop-result.js";
import { isLowTrustQuarantined, LOW_TRUST_QUARANTINED_BODY } from "../source-trust.js";

/**
 * Ours: what a run's opening did with the history it did not carry whole. The messages it carried whole keep their own
 * list (nativeDeliveredContinuationMessages); this receipt adds the ones it carried cut and the ones it left out and
 * said so: its omission note counts them and names the calls that read them. The conversation knows of both, so they
 * are not sent to it again (execution-continuation.ts), except those the receipt lists as owed.
 *
 * The left-out messages are not listed. A long task leaves out more than a thousand at every opening, and the run's
 * saved snapshot already holds each message's id and revision. So the receipt says which list the opening was rendered
 * from and names the exceptions: every other message of that list was carried whole, or left out and counted. It holds
 * ids and revisions, never text. It can't say whether a message was carried whole or left out without the whole list,
 * and it proves nothing about a message the snapshot no longer holds.
 */
export const OPENING_HISTORY_KEY = "nativeOpeningHistory";
const OPENING_HISTORY_SCHEMA = "paperclip.opening-history.v1";

type Message = ExecutionContinuationEnvelope["messages"][number];
type Revisions = Record<string, string>;

export type OpeningHistory = {
  /** The list the opening was rendered from: the task's whole history, or the run's own resume delta. */
  of: "snapshot" | "delta";
  /** How many messages of that list it left out, as its omission note says. */
  leftOut: number;
  /** Carried cut, also when it is owed. A person's message is sent again while it is that person's newest. */
  cut: Revisions;
  /** Those carried cut once more that no turn can bring whole. The conversation was told to read them: they are not sent again. */
  settled?: Revisions;
  /** Not told, though left out or cut: a message the run was woken for, and one by anyone but this agent that no earlier
   * turn told the conversation of or that this agent has not answered. The next turn carries it. */
  owed: Revisions;
};
/** One entry for each form the runner may submit: the resumed turn's, and the bootstrap a failed resume falls back to. */
export type OpeningHistoryReceipt = { schema: typeof OPENING_HISTORY_SCHEMA; delivered: OpeningHistory | null; bootstrap: OpeningHistory | null };

const record = (value: unknown): Record<string, unknown> =>
  value && typeof value === "object" && !Array.isArray(value) ? value as Record<string, unknown> : {};

/** A person's own words: a comment a run wrote for a person is not one. */
export const isPersonMessage = (message: Pick<Message, "authorType" | "createdByRunId">) =>
  message.authorType === "user" && !message.createdByRunId;

/** At most this many of the agent's own runs that wrote on the task are asked for its last answer (execution-continuation.ts). */
export const ANSWERING_RUNS_LOOKED_AT = 50;

/** The newest comment of each run in which this agent wrote on the task, the newest run first. Without an id: any agent. */
export function answersByRun<Entry extends Pick<Message, "authorType" | "authorId" | "deleted" | "createdByRunId">>(history: readonly Entry[], agentId?: string): Map<string, Entry> {
  const answers = new Map<string, Entry>();
  for (const message of history.toReversed()) {
    if (message.authorType === "agent" && message.authorId === (agentId ?? message.authorId) && !message.deleted && message.createdByRunId
      && !answers.has(message.createdByRunId)) answers.set(message.createdByRunId, message);
  }
  return answers;
}

/** The look for the last answer ended at its bound without one: an older run can have answered. Without `answeredBy` no
 * other agent wrote on the task. */
export const answerUnknown = ({ messages, answeredBy }: Pick<ExecutionContinuationEnvelope, "messages" | "answeredBy">) =>
  !answeredBy?.lastAnswerId && answersByRun(messages, answeredBy?.agentId).size > ANSWERING_RUNS_LOOKED_AT;

/** A message whose text is held back from this agent: its list entry shows a placeholder, and a call that reads it does not. */
export const isHeldBack = (message: Pick<Message, "body" | "deleted" | "sourceTrust">) => !message.deleted
  && message.body === LOW_TRUST_QUARANTINED_BODY && isLowTrustQuarantined(message.sourceTrust as SourceTrustMetadata | null);

/** A message that its sender took back with a Stop: its list entry begins with the note that says so, and a call that
 * reads it does not. */
export const isTakenBack = (message: Pick<Message, "body" | "deleted">) => !message.deleted && saysTakenBack(message.body);

/** The messages this turn must not only name: those the run was woken for, and those by others the conversation was never told of. */
const mustTellIds = (continuation: Pick<ExecutionContinuationEnvelope, "originCommentIds" | "resumeDelta">) =>
  new Set([...(continuation.originCommentIds ?? []), ...(continuation.resumeDelta?.owedMessageIds ?? [])]);

/** The messages of a person or another agent that this agent was not shown or has not answered in a turn that ended well
 * (answeredBy). A note of another agent, or of a run in a person's name, answers nothing. The task's whole history has no
 * other sign of what is new when no earlier turn told the conversation anything: at the first opening, and in a new thread. */
function unansweredMessages(history: readonly Message[], answeredBy: ExecutionContinuationEnvelope["answeredBy"]) {
  const answeredThrough = answeredBy?.lastAnswerId ? history.findIndex(message => message.id === answeredBy.lastAnswerId) : -1;
  const notShown = new Set(answeredBy?.notShownIds);
  return history.filter((message, index) => (index > answeredThrough || notShown.has(message.id)) && !message.deleted
    && message.authorType !== "system" && !(message.authorType === "agent" && message.authorId === (answeredBy?.agentId ?? message.authorId)));
}

/**
 * The others' messages that an opening of the whole history leaves out and that this agent has not answered: the newest
 * follow whole in later turns, a person's first, as many as one short turn can show, and so does each one that its sender
 * took back: only a turn says that it is no request any more.
 * No later turn brings the older ones: the opening says how to read them (native-continuation.ts leftOutMessagesNote),
 * except those that are held back from this agent.
 */
export function leftOutUnanswered(continuation: Pick<ExecutionContinuationEnvelope, "messages" | "originCommentIds" | "resumeDelta" | "answeredBy">,
  shown: readonly Message[], newestInShortTurn: (messages: Message[]) => Message[]) {
  const shownIds = new Set(shown.map(message => message.id)), mustTell = mustTellIds(continuation);
  const leftOut = unansweredMessages(continuation.messages, continuation.answeredBy).filter(message => !shownIds.has(message.id));
  const others = leftOut.filter(message => !isTakenBack(message));
  const follow = [...leftOut.filter(isTakenBack),
    ...newestInShortTurn([...others.filter(message => !isPersonMessage(message)), ...others.filter(isPersonMessage)])];
  return { follow, toRead: leftOut.filter(message => !follow.includes(message) && !mustTell.has(message.id) && !isHeldBack(message)) };
}

/** The messages that go whole in a later turn when an opening carries them cut. Not one that its sender took back: its note
 * stands before the cut text, and nobody is to act on the rest. */
export function messagesOwedWhole(continuation: Pick<ExecutionContinuationEnvelope, "originCommentIds" | "resumeDelta">) {
  const mustTell = mustTellIds(continuation);
  return (message: Message) => !isTakenBack(message) && (isPersonMessage(message) || mustTell.has(message.id));
}

/** A message of a short turn that an earlier turn has shown cut and that no turn brings whole. It comes again while it is its
 * sender's newest, when there is room, and brings nothing new. */
export function shownCutForGood(continuation: Pick<ExecutionContinuationEnvelope, "originCommentIds" | "resumeDelta">, fitsShortTurn: (message: Message) => boolean) {
  const owedWhole = messagesOwedWhole(continuation), shownCut = continuation.resumeDelta?.shownCut ?? {};
  return (message: Message) => Object.hasOwn(shownCut, message.id) && !(owedWhole(message) && fitsShortTurn(message));
}

/** The receipt of one form, or null when the form left out a message without saying so: then only what it carried whole counts. */
export function openingHistory(input: {
  of: OpeningHistory["of"];
  source: readonly Message[];
  shown: readonly Message[];
  /** The left-out messages the form's omission note counts. */
  noted: number;
  /** The form is a short turn: it says that every new message it leaves out follows in a later one. */
  shortTurn?: boolean;
  /** The messages that the form shows cut for the last time. */
  settledIds?: readonly string[];
  continuation: Pick<ExecutionContinuationEnvelope, "messages" | "originCommentIds" | "resumeDelta" | "answeredBy">;
  /** Whether a short turn could carry this message whole. */
  fitsShortTurn: (message: Message) => boolean;
  /** The newest of these messages that short turns can bring whole. */
  newestInShortTurn: (messages: Message[]) => Message[];
}): OpeningHistory | null {
  const shown = new Map(input.shown.map(message => [message.id, message]));
  const mustTell = mustTellIds(input.continuation), owedWhole = messagesOwedWhole(input.continuation);
  const cut: Revisions = {}, owed: Revisions = {}, settled: Revisions = {}, unanswered = new Set<string>();
  let leftOut = 0;
  if (input.of === "snapshot") {
    for (const { id } of unansweredMessages(input.source, input.continuation.answeredBy)) unanswered.add(id);
    for (const { id } of leftOutUnanswered(input.continuation, input.shown, input.newestInShortTurn).follow) mustTell.add(id);
  }
  const again = shownCutForGood(input.continuation, input.fitsShortTurn);
  // What an earlier turn of this conversation read while it was at work: a short turn without room for it owes nothing.
  const readEarlier = new Set(input.shortTurn ? input.continuation.resumeDelta?.readByEarlierTurnIds : []);
  for (const message of input.source) {
    const carried = shown.get(message.id);
    if (!carried && readEarlier.has(message.id)) continue;
    if (!carried && input.shortTurn && again(message)) cut[message.id] = message.updatedAt;
    else if (!carried) {
      leftOut += 1;
      if (input.shortTurn || (mustTell.has(message.id) && !message.deleted)) owed[message.id] = message.updatedAt;
    } else if (carried.bodyTruncated === true) {
      // A person's cut message follows whole, and so does another's that is new and one the run was woken for. Only a
      // message that no short turn can hold stays cut once such a turn showed it.
      const follows = (owedWhole(message) || (unanswered.has(message.id) && !isTakenBack(message)))
        && (input.of === "snapshot" || input.fitsShortTurn(message));
      cut[message.id] = message.updatedAt;
      if (input.settledIds?.includes(message.id)) settled[message.id] = message.updatedAt;
      else if (follows) owed[message.id] = message.updatedAt;
    }
  }
  return leftOut === input.noted ? { of: input.of, leftOut, cut, owed, ...(Object.keys(settled).length ? { settled } : {}) } : null;
}

export const openingHistoryReceipt = (delivered: OpeningHistory | null, bootstrap: OpeningHistory | null): OpeningHistoryReceipt =>
  ({ schema: OPENING_HISTORY_SCHEMA, delivered, bootstrap });

/** The saved receipt of one form. A run of an older server has none. */
export function readOpeningHistory(profile: Record<string, unknown>, form: "delivered" | "bootstrap"): OpeningHistory | null {
  const receipt = record(profile[OPENING_HISTORY_KEY]);
  const history = record(receipt[form]);
  if (receipt.schema !== OPENING_HISTORY_SCHEMA || (history.of !== "snapshot" && history.of !== "delta")
    || typeof history.leftOut !== "number") return null;
  return { of: history.of, leftOut: history.leftOut, cut: record(history.cut) as Revisions, owed: record(history.owed) as Revisions, settled: record(history.settled) as Revisions };
}
