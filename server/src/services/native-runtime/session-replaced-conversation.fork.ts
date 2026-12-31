// Fork: whether a session itself replaced the conversation that its stored copy holds.
import { readFile } from "node:fs/promises";
import { join } from "node:path";
import { and, desc, eq, isNotNull, sql } from "drizzle-orm";
import { heartbeatRunEvents, heartbeatRuns, type Db } from "@paperclipai/db";
import { canonicalNativeJson } from "./canonical.js";

type Identity = Record<string, unknown>;

/** All of an identity but the name of its conversation, which some providers give in both id fields. */
function besidesConversation(identity: Identity) {
  const { providerSessionId: conversation, providerBackendSessionId: backend } = identity;
  return canonicalNativeJson({ ...identity, providerSessionId: null, providerBackendSessionId: backend === conversation ? "same" : [backend ?? null] });
}

/**
 * A replacement opens a new provider conversation in the same native session. Until that one is first saved, the copy
 * of the conversation before it stays `current` in the store, and the next start downloads it again. It then says
 * nothing against the new conversation.
 *
 * The Runner's committed `session.started` receipt proves the replacement, on every controller: `current` is the last
 * conversation this session started, and it started after the copy was completed. A conversation without that receipt is
 * foreign, and one the session has replaced since is stale: both answers are no. So is every other difference between the
 * two identities than the conversation's own name, and every provider but Pi, the one this was shown for.
 */
export async function sessionReplacedConversation(db: Db, session: { companyId: string; agentId: string; nativeSessionId: string },
  copy: { completedAt: string; providerKind: string; providerSessionIdentity: unknown }, current: Identity): Promise<boolean> {
  const saved = copy.providerSessionIdentity as Identity | null;
  if (copy.providerKind !== "pi_rpc" || typeof saved?.providerSessionId !== "string" || typeof current.providerSessionId !== "string" || !current.providerSessionId
    || saved.providerSessionId === current.providerSessionId || besidesConversation(saved) !== besidesConversation(current)) return false;
  const [started] = await db.select({ at: heartbeatRunEvents.createdAt, conversation: sql<string | null>`coalesce(
      ${heartbeatRunEvents.payload}#>>'{prpEvent,payload,driverSessionId}', ${heartbeatRunEvents.payload}#>>'{prpEvent,payload,providerSessionId}')` })
    .from(heartbeatRunEvents).innerJoin(heartbeatRuns, eq(heartbeatRuns.id, heartbeatRunEvents.runId)).where(and(
      eq(heartbeatRunEvents.companyId, session.companyId), eq(heartbeatRuns.companyId, session.companyId),
      eq(heartbeatRuns.agentId, session.agentId), eq(heartbeatRuns.nativeSessionId, session.nativeSessionId),
      eq(heartbeatRunEvents.eventType, "session.started"), isNotNull(heartbeatRunEvents.sourceEventId)))
    .orderBy(desc(heartbeatRunEvents.createdAt), desc(heartbeatRunEvents.seq)).limit(1);
  return started?.conversation === current.providerSessionId && started.at > new Date(copy.completedAt);
}

/** The other conversation that a saved copy on disk holds, if this session replaced it with `current`. */
export async function replacedConversationIn(db: Db, session: Parameters<typeof sessionReplacedConversation>[1], copyRoot: string,
  current: Identity): Promise<string | undefined> {
  const copy = await readFile(join(copyRoot, "manifest.json"), "utf8").then(JSON.parse).catch(() => null);
  return copy && await sessionReplacedConversation(db, session, copy, current) ? copy.providerSessionIdentity.providerSessionId : undefined;
}
