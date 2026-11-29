import { and, eq } from "drizzle-orm";
import { agents, issues, type Db } from "@paperclipai/db";
import { plainValue } from "../../lib/inheritable-privacy-env.js";

type CopyPolicy = { userIds: ReadonlySet<string> };
let bootPolicy: CopyPolicy | undefined;
export function parseTranscriptNoCopyIds(value: string | undefined, name: string): ReadonlySet<string> {
  if (value === undefined || value === "") return new Set();
  const ids = value.split(",").map(id => id.trim());
  if (ids.length > 1024 || ids.some(id => !/^[A-Za-z0-9][A-Za-z0-9_.:@-]{0,199}$/.test(id))) {
    // Name the setting, never echo an invalid value into startup logs.
    throw new Error(`invalid_server_setting:${name}`);
  }
  return new Set(ids);
}
/** Called by loadConfig at boot, after dotenv, and cached for this process. */
export function transcriptCopyPolicy(): CopyPolicy {
  return bootPolicy ??= {
    userIds: parseTranscriptNoCopyIds(process.env.PAPERCLIP_TRANSCRIPT_NO_COPY_USER_IDS, "PAPERCLIP_TRANSCRIPT_NO_COPY_USER_IDS"),
  };
}
/** pin + carrier only; custody is out of scope.
 * The authoritative agent adapterConfig.env (not the resolved launch env) and
 * server operator supersets are deliberately isolated behind this one reader.
 * Paperclip has no agent owner field; issues.responsibleUserId is the existing
 * task owner, with the bound run's responsible user checked separately.
 */
export function ownerForbidsTranscriptCopies(agent: { companyId: string; adapterConfig: unknown; responsibleUserId?: string | null }) {
  const policy = transcriptCopyPolicy();
  if (!agent.adapterConfig || typeof agent.adapterConfig !== "object" || Array.isArray(agent.adapterConfig)) return true;
  const env = (agent.adapterConfig as Record<string, unknown>).env;
  if (env != null && (typeof env !== "object" || Array.isArray(env))) return true;
  const flag = env && (env as Record<string, unknown>).LANGFUSE_TRACING_ENABLED;
  const value = plainValue(flag);
  return flag !== undefined && (typeof value !== "string" || value.trim().toLowerCase() === "false") ||
    Boolean(agent.responsibleUserId && policy.userIds.has(agent.responsibleUserId));
}
// In a copy-creating transaction, hold both authoritative rows FOR SHARE until
// commit, so an agent-config or task-owner update cannot overtake the receipt.
export async function transcriptCopiesAllowed(db: Db, source: { companyId: string; agentId: string; issueId: string; responsibleUserId: string | null }, lock = false) {
  const query = db.select({ companyId: agents.companyId, adapterConfig: agents.adapterConfig, responsibleUserId: issues.responsibleUserId })
    .from(agents).innerJoin(issues, and(eq(issues.companyId, agents.companyId), eq(issues.id, source.issueId), eq(issues.assigneeAgentId, agents.id)))
    .where(and(eq(agents.id, source.agentId), eq(agents.companyId, source.companyId))).limit(1);
  const [row] = await (lock ? query.for("share") : query);
  return Boolean(row && !ownerForbidsTranscriptCopies(row) && !ownerForbidsTranscriptCopies({ ...row, responsibleUserId: source.responsibleUserId }));
}
