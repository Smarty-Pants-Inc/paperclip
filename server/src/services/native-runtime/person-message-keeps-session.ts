import type { Db } from "@paperclipai/db";
import { isUuidLike } from "@paperclipai/shared";
import { nativeSessionUntouchedBySourceRun } from "../fresh-continuation-fallback.js";

/** A saved decision is not permission to resume. Check the person, the current task/agent binding and the
 * source again at admission: a Stop, session work or an external chat can appear after settlement. */
export async function personMessageKeepsSession(tx: Db, input: {
  companyId: string; issueId: string; agentId: string; sourceRunId: string;
  actorType: string | null | undefined; actorId: string | null | undefined;
}): Promise<boolean> {
  return input.actorType === "user" && Boolean(input.actorId) && isUuidLike(input.sourceRunId)
    && nativeSessionUntouchedBySourceRun(tx, { companyId: input.companyId, runId: input.sourceRunId,
      agentId: input.agentId, issueId: input.issueId });
}
