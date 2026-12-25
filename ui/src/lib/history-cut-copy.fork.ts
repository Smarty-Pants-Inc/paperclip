// Fork: the words for a conversation that could not be saved in time. The server sends the facts; the time is the reader's own.
const NUMBERS = ["zero", "one", "two", "three", "four", "five", "six", "seven", "eight", "nine"];
const clock = (at: string | null | undefined) => at && Number.isFinite(Date.parse(at))
  ? new Date(at).toLocaleTimeString([], { hour: "numeric", minute: "2-digit" }) : null;

export function historyCutStopCopy(stop: { cuts: number; lastSavedAt: string | null; place: "task" | "agent_chat" | "outside_chat" }) {
  const at = clock(stop.lastSavedAt);
  return { title: "Your agent stopped", text: `This conversation couldn\u2019t be saved in time, ${NUMBERS[stop.cuts] ?? stop.cuts} times in the last hour. `
    + `Everything up to the last save${at ? ` at ${at}` : ""} is safe. ${stop.place === "outside_chat" ? "Send a message to continue." : "Press Retry to continue."} `
    + `If it stops again, the conversation has probably grown too long: ${stop.place === "agent_chat"
      ? "type /new to start a fresh session, and say what\u2019s left to do."
      : "create a new task that links to this one and says what\u2019s left to do."}` };
}

/** The line in the task's activity. The first cut goes on at once; a later one waits and says until when. */
export function historyCutActivityCopy(details?: Record<string, unknown> | null) {
  const at = clock(typeof details?.waitsUntil === "string" ? details.waitsUntil : null);
  return at ? `The conversation couldn\u2019t be saved in time again. Your agent continues by itself at ${at}. A new message starts it right away.`
    : "The conversation couldn\u2019t be saved in time. Your agent continues by itself.";
}
