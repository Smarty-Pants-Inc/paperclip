// test-budget:allow-standalone-db: read both checkpoint formats through the real PostgreSQL restore path.
import { randomBytes, randomUUID } from "node:crypto";
import { mkdtempSync, rmSync } from "node:fs";
import { tmpdir } from "node:os";
import { resolve } from "node:path";
import { deflateRawSync } from "node:zlib";
import { afterAll, beforeAll, describe, expect, it, vi } from "vitest";
import { agents, companies, createDb, heartbeatRuns, issues, nativeRunnerCheckpoints } from "@paperclipai/db";
import { DurablePrpControlPlane, decodeDurablePrpCheckpoint } from "@paperclipai/paperclip-runner";
import { getEmbeddedPostgresTestSupport, startEmbeddedPostgresTestDatabase } from "../../__tests__/helpers/embedded-postgres.js";
import { uniqueIssuePrefix } from "../../__tests__/helpers/issue-prefix.js";
import { createLocalEncryptedCipher } from "../../secrets/local-encrypted-provider.js";
import { inspectNativeRunnerUpgradeHeader, loadNativeRunnerCheckpointHeader, restoreNativeRunnerCheckpoint } from "./native-runner-checkpoint.js";

const support = await getEmbeddedPostgresTestSupport();
(support.supported ? describe : describe.skip)("checkpoint receiver across releases", () => {
  let temporary: Awaited<ReturnType<typeof startEmbeddedPostgresTestDatabase>>;
  let db: ReturnType<typeof createDb>;
  beforeAll(async () => {
    vi.stubEnv("PAPERCLIP_SECRETS_MASTER_KEY", randomBytes(32).toString("base64"));
    temporary = await startEmbeddedPostgresTestDatabase("paperclip-checkpoint-reader-");
    db = createDb(temporary.connectionString);
  }, 90_000);
  afterAll(async () => {
    await db?.$client.end({ timeout: 1 });
    await temporary?.cleanup();
    vi.unstubAllEnvs();
  });

  it.each(["plain", "inline", "split", "compressed", "compressed split"])("restores %s without changing identity or instructions", async format => {
    const [company] = await db.insert(companies).values({ name: "Checkpoint", issuePrefix: uniqueIssuePrefix("CR") }).returning();
    const companyId = company!.id;
    const [agent] = await db.insert(agents).values({ companyId, name: "Reader", adapterType: "process" }).returning();
    const [issue] = await db.insert(issues).values({ companyId, title: "Restore" }).returning();
    const runId = randomUUID(), issueId = issue!.id;
    const binding = { companyId, issueId, runId };
    await db.insert(heartbeatRuns).values({ id: runId, companyId, issueId, agentId: agent!.id,
      status: "succeeded", runtimeMode: "native", nativeIssueId: issueId });
    const identity = { runId, runnerInstanceId: `runner-${randomUUID()}`, environmentLeaseId: `lease-${runId}`,
      normalizedSessionId: randomUUID(), turnId: randomUUID(), itemId: randomUUID() };
    const root = mkdtempSync(resolve(tmpdir(), "checkpoint-receiver-"));
    const attached = format === "inline" || format.includes("split");
    const template = { provider: { kind: "pi_rpc", instructions: "A saved instruction.\n".repeat(256) } };
    const core = new DurablePrpControlPlane({ stateDirectory: resolve(root, "source"), identity,
      expectedRunnerVersion: "0.3.0", expectedRunnerDigest: `sha256:${"a".repeat(64)}` });
    try {
      if (attached) core.persistRunAttachTemplate(template);
      core.queueCommand("run.prepare", template);
      core.queueCommand("session.open", { reuse: attached ? "same_session" : "new_session" });
      let records = new Map<string, string>();
      core.setCheckpointPersistence(async checkpoint => { records = new Map(checkpoint.records); });
      await core.flushCheckpoint();
      const original = new Map(records);
      if (format.includes("split")) {
        const header = JSON.parse(records.get("header")!);
        records.set("run-attach-template", JSON.stringify(header.state.runAttachTemplate));
        delete header.state.runAttachTemplate;
        header.hasRunAttachTemplatePart = true;
        records.set("header", JSON.stringify(header));
        const missing = new Map(records);
        missing.delete("run-attach-template");
        expect.soft(() => decodeDurablePrpCheckpoint(missing)).toThrow();
        expect.soft(() => decodeDurablePrpCheckpoint(new Map(records).set("run-attach-template", "null"))).toThrow();
        expect.soft(() => decodeDurablePrpCheckpoint(new Map(records).set("unexpected", "{}"))).toThrow();
        header.state.runAttachTemplate = template;
        expect.soft(() => decodeDurablePrpCheckpoint(new Map(records).set("header", JSON.stringify(header)))).toThrow();
      }
      const cipher = createLocalEncryptedCipher("write");
      const rows = [...records].map(([part, contents]) => {
        const envelope = JSON.stringify({ ...binding, part, contents });
        // A single checkpoint can contain both encodings. Leave the cursor plain.
        const material = format.startsWith("compressed") && part !== "cursor"
          ? cipher.encryptBytes(Buffer.concat([Buffer.from([0x50, 0x43, 0x5a, 1]), deflateRawSync(envelope)]))
          : cipher.encrypt(envelope);
        return { ...binding, part, material };
      });
      await db.insert(nativeRunnerCheckpoints).values(rows);
      const material = rows.find(row => row.part === "header")!.material;
      expect(inspectNativeRunnerUpgradeHeader(binding, material)).toEqual(identity);
      expect(inspectNativeRunnerUpgradeHeader({ ...binding, issueId: randomUUID() }, material)).toBeNull();
      expect(await loadNativeRunnerCheckpointHeader(db, binding)).toBe(records.get("header"));
      const restored = await restoreNativeRunnerCheckpoint(db, binding, resolve(root, "restored"), identity.normalizedSessionId);
      expect(restored?.recoveryEvidence.normalizedSessionId).toBe(identity.normalizedSessionId);
      expect(JSON.parse(restored!.records.get("header")!).state).toEqual(JSON.parse(original.get("header")!).state);
      expect(restored!.records.get("command:1")).toBe(original.get("command:1"));
      await expect(restoreNativeRunnerCheckpoint(db, binding, resolve(root, "wrong"), randomUUID()))
        .rejects.toThrow("native_runner_checkpoint_binding_mismatch");
    } finally {
      await core.stop();
      rmSync(root, { recursive: true, force: true });
    }
  });
});
