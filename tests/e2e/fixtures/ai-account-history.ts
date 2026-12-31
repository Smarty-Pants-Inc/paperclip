// A previously working model, then three refused turns on different tasks.
// Deliver the provider errors through the same event port as a live turn.
// No wait, retry or Inbox item is seeded: dispatch has to decide what to do.
import { randomUUID } from "node:crypto";
import { readFileSync } from "node:fs";
import { createDb, heartbeatRuns, issues } from "../../../packages/db/src/index.js";
import { PaperclipControlPlanePort } from "../../../server/src/services/native-runtime/paperclip-control-plane-port.js";

const [config, companyId, agentId, connectionId, grantId] = process.argv.slice(2);
const db = createDb(JSON.parse(readFileSync(config, "utf8")).database.connectionString);
const providerFailure = {
  schema: "paperclip.provider-failure.v1", provider: "pi_rpc", phase: "turn", category: "authentication",
  providerCode: "account_refused", httpStatus: 401, retryability: "requires_action", message: "Sign in again",
};

try {
  for (const minutesAgo of [45, 20, 0, 0]) {
    const refused = minutesAgo !== 45;
    const at = new Date(Date.now() - minutesAgo * 60_000);
    const issueId = randomUUID(), runId = randomUUID(), sessionId = randomUUID(), sourceInstanceId = randomUUID();
    await db.insert(issues).values({ id: issueId, companyId, title: "Past report", status: "done", assigneeAgentId: agentId });
    await db.insert(heartbeatRuns).values({
      companyId, agentId, issueId, id: runId, scopeKind: "issue", status: refused ? "failed" : "succeeded",
      createdAt: at, startedAt: at, finishedAt: at, contextSnapshot: { issueId, aiConnection: { connectionId, grantId } },
      runnerProfileJson: { nativeExecutionInput: { provider: { kind: "pi_rpc", model: "anthropic/claude-opus-5-5" } } },
      resultJson: refused ? { providerFailure } : {},
    });
    if (!refused) continue;
    const port = new PaperclipControlPlanePort(db, {
      companyId, agentId, issueId, runId, sessionId, sourceInstanceId, controlPlaneSourceInstanceId: randomUUID(),
      completionContractId: randomUUID(), completionContractSha256: "past-report",
    });
    await port.appendEvent({
      schema: "paperclip.prp.event.v1", schemaVersion: 1, sourceKind: "runner", priority: 0,
      sourceInstanceId, sourceEventId: randomUUID(), sourceSeq: 1, runId, normalizedSessionId: sessionId,
      turnId: randomUUID(), emittedAt: at.toISOString(), eventType: "turn.failed",
      payload: { error: { code: "pi_provider_error", message: providerFailure.message, providerFailure } },
    });
    if (minutesAgo) {
      // The server records receipt time, not the provider's clock. Age only
      // the first refusal, before there are enough refusals to start a wait.
      await db.$client`update heartbeat_run_events set created_at = ${at.toISOString()} where run_id = ${runId}`;
      await db.$client`update tool_connections set config = jsonb_set(config,
        array['aiRefusals', ${grantId}::text, 'refusals', '0', 'at'], to_jsonb(${at.getTime()}::bigint), false)
        where company_id = ${companyId} and id = ${connectionId}`;
    }
  }
} finally {
  await db.$client.end();
}
