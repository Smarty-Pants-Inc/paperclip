import { readFileSync } from "node:fs";
import { join } from "node:path";
import { and, eq, inArray } from "drizzle-orm";
import { heartbeatRuns, issueComments, type Db } from "@paperclipai/db";
import { INTERRUPTION_NOTICE_KEY, INTERRUPTION_NOTICE_TEXT, readInterruptionNotice } from "./interruption-notice.js";
import { piSessionUserTexts } from "./lost-box-recovered-reply.js";

/**
 * Ours. The interruption notice says "the person's last message above": it is true only if the kept Pi session holds that message as a user entry. The controller decides the notice
 * from its own records (the cut turn's accepted-turn events), and those records are written BEFORE Pi appends the user entry (the driver emits turn.started before it sends the prompt;
 * Pi answers the prompt before it persists the message), so a box lost in that window leaves a log with an accepted turn and a session without the message.
 *
 * After a lost-box settle the executor holds the kept original of the session file. This proves, from those bytes, that EACH message the notice names is a user entry on the active path
 * (the message's text inside an entry's text); anything else (a message missing, a file that cannot be read, a notice the run does not carry) drops the notice, and the turn is sent
 * the ordinary continuation prompt with every message in it.
 */
export type NoticeProof = { ok: true } | { ok: false; reason: string };

export function continuationPromptIsInterruptionNotice(prompt: unknown): boolean {
  return typeof prompt === "string" && prompt.includes(INTERRUPTION_NOTICE_TEXT);
}

export async function proveInterruptionNoticeInKeptSession(db: Pick<Db, "select">, input: { companyId: string; runId: string; custodyDirectory: string; providerSessionId: string }): Promise<NoticeProof> {
  const [run] = await db.select({ contextSnapshot: heartbeatRuns.contextSnapshot }).from(heartbeatRuns)
    .where(and(eq(heartbeatRuns.companyId, input.companyId), eq(heartbeatRuns.id, input.runId))).limit(1);
  const context = run?.contextSnapshot && typeof run.contextSnapshot === "object" ? run.contextSnapshot as Record<string, unknown> : {};
  const notice = readInterruptionNotice(context[INTERRUPTION_NOTICE_KEY]);
  if (!notice) return { ok: false, reason: "notice_not_on_the_run" };
  let bytes: Buffer;
  try { bytes = readFileSync(join(input.custodyDirectory, "pi-session.jsonl")); } catch { return { ok: false, reason: "kept_session_unreadable" }; }
  const users = piSessionUserTexts(bytes, input.providerSessionId);
  if (!users.ok) return { ok: false, reason: users.reason };
  const rows = await db.select({ id: issueComments.id, body: issueComments.body }).from(issueComments)
    .where(and(eq(issueComments.companyId, input.companyId), inArray(issueComments.id, notice.commentIds)));
  const bodies = new Map(rows.map(row => [row.id, row.body.trim()]));
  for (const id of notice.commentIds) {
    const body = bodies.get(id);
    if (!body) return { ok: false, reason: "message_unreadable" };
    if (!users.texts.some(text => text.includes(body))) return { ok: false, reason: "message_not_in_kept_session" };
  }
  return { ok: true };
}
