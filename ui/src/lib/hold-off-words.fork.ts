import type { Issue } from "@paperclipai/shared";
import { EARLY_AGENT_CHAT_BOOTSTRAP_GLOBAL, EARLY_CHAT_BOOTSTRAP_GLOBAL, EARLY_MINE_BOOTSTRAP_GLOBAL } from "./issue-detail-preload-events";

/** Fork, build 17 only: what the page says where the server asks for Retry. THE ONE PLACE to change the words. */
export const HOLD_OFF_WORDS = "Please don't press Retry. Write a message instead, and say briefly what it's about. Your agent may have to start a new conversation; the old one stays saved.";
/** The server's own sentence: NATIVE_RUN_FAILED_CONTINUATION_EXHAUSTED_ACTION in status-arbiter.ts. It says it only after a turn
 * that broke off twice, never after a start that fell while opening: there a message keeps nothing either. */
const SERVER_WORDS = "The agent's turn failed again after Paperclip continued it automatically. The saved work is kept. Check the failed run, then Retry the task.";

/** Where the server itself puts its sentence. Everywhere else it is a quotation, and people and agents do quote it: a comment or
 * a document opened with other words and saved would lose the ones it was written with. */
const SERVER_FIELDS = new Set(["unblockDescriptor", "nextAction", "interruption", "error", "whyNow"]);
const WRITTEN_FIELDS = new Set(["body", "description", "content", "markdown"]);

/** The same answer or live message, with the words in the server's own fields. */
export function withHoldOffWords<T>(value: T, ofServer = false): T {
  if (typeof value === "string") return (ofServer ? value.replaceAll(SERVER_WORDS, () => HOLD_OFF_WORDS) : value) as T;
  if (value !== null && typeof value === "object") {
    const fields = value as Record<string, unknown>;
    for (const key of Object.keys(fields)) if (!WRITTEN_FIELDS.has(key)) fields[key] = withHoldOffWords(fields[key], ofServer || SERVER_FIELDS.has(key));
  }
  return value;
}

/** True only for a task whose turn broke off twice: the page's card says "Press Retry to continue" there and shows none of the
 * server's words. A start that fell while opening is told apart by the server's sentence, which it never carries. */
export function brokeOffTwice(issue: Pick<Issue, "status" | "unblockDescriptor" | "interruption">) {
  const { status, unblockDescriptor, interruption } = issue;
  return status === "blocked" && unblockDescriptor?.action === HOLD_OFF_WORDS && interruption?.state === "failed"
    && interruption.providerFailure?.phase !== "startup" && !interruption.setupFailure;
}

/** A hard load asks the server before this code runs. Those answers get the words too, before the page takes them over. */
export function holdOffInEarlyAnswers(target: object = window) {
  const early = target as Record<string, { promise?: Promise<unknown> } | undefined>;
  for (const name of [EARLY_CHAT_BOOTSTRAP_GLOBAL, EARLY_AGENT_CHAT_BOOTSTRAP_GLOBAL, EARLY_MINE_BOOTSTRAP_GLOBAL]) {
    const answer = early[name];
    if (answer?.promise) answer.promise = answer.promise.then(value => withHoldOffWords(value));
  }
}
