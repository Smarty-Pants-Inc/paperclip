// test-budget:allow-standalone-db: a running turn's stored events are read back by a second port, as after a server restart
import { randomBytes, randomUUID } from "node:crypto";
import { eq } from "drizzle-orm";
import { afterAll, afterEach, beforeAll, describe, expect, it, vi } from "vitest";
import { agents, companies, completionContracts, createDb, heartbeatRuns, issues, nativeRunnerCheckpoints } from "@paperclipai/db";
import { getEmbeddedPostgresTestSupport, startEmbeddedPostgresTestDatabase } from "../../__tests__/helpers/embedded-postgres.js";
import type { PrpEvent } from "../../vendor/paperclip-runner/index.js";
import { NATIVE_COMPLETION_CONTRACT_SCHEMA } from "./completion-contracts.js";
import { createLocalEncryptedCipher } from "../../secrets/local-encrypted-provider.js";
import { decryptNativeRunnerCheckpointParts, encryptNativeRunnerCheckpointParts } from "./native-runner-checkpoint.js";
import { PaperclipControlPlanePort } from "./paperclip-control-plane-port.js";

// Fork. The server restarts with a new secrets master key in the middle of a turn, and the runner sends its last event
// again. The event was stored with a digest under the old key. It has to be recognised, or the turn ends with an error.
const support = await getEmbeddedPostgresTestSupport();
describe.skipIf(!support.supported)("a turn that goes on across a key change", () => {
  let temporary: Awaited<ReturnType<typeof startEmbeddedPostgresTestDatabase>>;
  let db: ReturnType<typeof createDb>;
  const companyId = randomUUID(), agentId = randomUUID(), issueId = randomUUID(), completionContractId = randomUUID();
  beforeAll(async () => {
    temporary = await startEmbeddedPostgresTestDatabase("port-key-change-");
    db = createDb(temporary.connectionString);
    await db.insert(companies).values({ id: companyId, name: "Made-up", issuePrefix: "KEY" });
    await db.insert(agents).values({ id: agentId, companyId, name: "Worker", adapterType: "process" });
    await db.insert(issues).values({ id: issueId, companyId, title: "Work", status: "in_progress", assigneeAgentId: agentId });
    await db.insert(completionContracts).values({ id: completionContractId, companyId, issueId, revision: 1, schemaVersion: NATIVE_COMPLETION_CONTRACT_SCHEMA,
      policyVersion: "key", risk: "low", completionAuthority: "agent_claim_policy", incompleteCriteriaPolicy: "preserve_non_terminal",
      contractJson: { revision: "key", criteria: [] }, canonicalSha256: "key", createdByActorType: "system", createdByActorId: "test" });
  }, 60_000);
  afterEach(() => { vi.unstubAllEnvs(); });
  afterAll(async () => { await temporary?.cleanup(); });

  const older = randomBytes(32).toString("base64"), newer = randomBytes(32).toString("base64");
  async function sendAgainAfterRestart(change: { reads: string; text?: string }) {
    vi.stubEnv("PAPERCLIP_SECRETS_MASTER_KEY", older);
    vi.stubEnv("PAPERCLIP_SECRETS_MASTER_KEY_READ_ONLY", newer);
    const runId = randomUUID(), sessionId = randomUUID(), sourceInstanceId = randomUUID();
    await db.insert(heartbeatRuns).values({ id: runId, companyId, agentId, status: "running", runtimeMode: "native", nativeIssueId: issueId, nativeSessionId: sessionId,
      runnerInstanceId: sourceInstanceId, completionContractId, completionContractSha256: "key", contextSnapshot: { issueId } });
    const open = async () => {
      const port = new PaperclipControlPlanePort(db, { companyId, issueId, runId, agentId, sessionId, completionContractId, completionContractSha256: "key",
        sourceInstanceId, controlPlaneSourceInstanceId: `key-${runId}` }, { secrets: [] });
      await port.openRun({ identity: { companyId, issueId, runId, agentId, sessionId }, backendKind: "mock", sourceInstanceId });
      return port;
    };
    // The last word could be the beginning of a name and its value, so it is held back and stored encrypted.
    const event: PrpEvent = { schema: "paperclip.prp.event.v1", sourceEventId: `${runId}:1`, sourceSeq: 1, sourceInstanceId, sourceKind: "runner", runId,
      normalizedSessionId: sessionId, turnId: "turn-1", itemId: "item-1", eventType: "item.delta", schemaVersion: 1, priority: 1, emittedAt: new Date().toISOString(),
      payload: { itemId: "item-1", kind: "commandExecution", text: "Checked check_status." } };
    await (await open()).appendEvent(event);
    vi.stubEnv("PAPERCLIP_SECRETS_MASTER_KEY", newer);
    vi.stubEnv("PAPERCLIP_SECRETS_MASTER_KEY_READ_ONLY", change.reads);
    const port = await open();
    await port.appendEvent(change.text ? { ...event, payload: { ...event.payload, text: change.text } } : event);
    await port.appendEvent({ ...event, sourceEventId: `${runId}:2`, sourceSeq: 2, eventType: "item.completed",
      payload: { itemId: "item-1", kind: "commandExecution", item: { id: "item-1", type: "commandExecution", status: "completed" } } });
    return JSON.stringify((await port.replayEvents({ runId, sourceInstanceId, afterSourceSeq: 0, limit: 10 })).events);
  }

  it("recognises the event and gives back the text that was held", async () => {
    expect(await sendAgainAfterRestart({ reads: older })).toContain("check_status.");
  });
  it("opens one saved state whose rows were stored under two keys", async () => {
    const binding = { companyId, issueId, runId: randomUUID() };
    await db.insert(heartbeatRuns).values({ id: binding.runId, companyId, agentId, status: "succeeded", runtimeMode: "native", nativeIssueId: issueId });
    const store = async (writes: string, reads: string, part: string, contents: string, named = true) => {
      vi.stubEnv("PAPERCLIP_SECRETS_MASTER_KEY", writes);
      vi.stubEnv("PAPERCLIP_SECRETS_MASTER_KEY_READ_ONLY", reads);
      const [row] = await encryptNativeRunnerCheckpointParts(binding, new Map([[part, contents]]));
      // Rows from before keys had names have none.
      if (!named) delete row!.material.keyId;
      await db.insert(nativeRunnerCheckpoints).values(row!);
    };
    await store(older, "", "header", "made-up header");
    await store(older, "", "one", "x".repeat(50_000), false);
    await store(newer, older, "two", "made-up two");
    const rows = await db.select().from(nativeRunnerCheckpoints).where(eq(nativeRunnerCheckpoints.runId, binding.runId));
    expect(await decryptNativeRunnerCheckpointParts(createLocalEncryptedCipher("read"), binding, rows))
      .toEqual(new Map(rows.map((row) => [row.part, { header: "made-up header", one: "x".repeat(50_000), two: "made-up two" }[row.part]])));
    vi.stubEnv("PAPERCLIP_SECRETS_MASTER_KEY_READ_ONLY", "");
    await expect(decryptNativeRunnerCheckpointParts(createLocalEncryptedCipher("read"), binding, rows)).rejects.toThrow("this server does not have");
  });
  it("still refuses a changed event, and shows what happens without the old key", async () => {
    await expect(sendAgainAfterRestart({ reads: older, text: "Something else" })).rejects.toThrow("native_event_source_payload_conflict");
    await expect(sendAgainAfterRestart({ reads: "" })).rejects.toThrow("native_event_source_payload_conflict");
  });
});
