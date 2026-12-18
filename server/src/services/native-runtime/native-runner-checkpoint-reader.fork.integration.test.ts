import { createCipheriv, randomBytes } from "node:crypto";
import { mkdtempSync, readFileSync, rmSync } from "node:fs";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { inflateRawSync } from "node:zlib";
import { eq } from "drizzle-orm";
import { afterAll, afterEach, beforeAll, describe, expect, it, vi } from "vitest";
import { agents, companies, createDb, heartbeatRuns, issues, nativeRunnerCheckpoints } from "@paperclipai/db";
import { startEmbeddedPostgresTestDatabase } from "../../__tests__/helpers/embedded-postgres.js";
import { createLocalEncryptedCipher } from "../../secrets/local-encrypted-provider.js";
import { decodeDurablePrpCheckpoint, inspectUnclaimedBootstrapCheckpoint } from "../../vendor/paperclip-runner/index.js";
import { createNativeRunnerUpgradeHeaderMemo, insertMigratedNativeRunnerCheckpoint, loadNativeRunnerCheckpoint,
  loadNativeRunnerCheckpointHeader, loadNativeUnclaimedBootstrapCheckpoint, nativeRunnerCheckpointRemoteBootstrapProof,
  nativeRunnerNeverAuthenticated, restoreNativeRunnerCheckpoint } from "./native-runner-checkpoint.js";
import fixture from "../../__tests__/fixtures/split-checkpoint.fork.json" with { type: "json" };

// Synthetic unclaimed bootstrap from baf96805's DurablePrpControlPlane and encryptNativeRunnerCheckpointParts.
// Keep only its bytes before encryption. Seal them with a new test key, never a saved key or a production journal.
const { binding, identity, raw } = fixture;
const key = randomBytes(32);
const parts = new Map(Object.entries(raw).map(([part, bytes]) => [part, Buffer.from(bytes, "base64")]));
function seal(bytes: Buffer) {
  const iv = randomBytes(12);
  const cipher = createCipheriv("aes-256-gcm", key, iv);
  const ciphertext = Buffer.concat([cipher.update(bytes), cipher.final()]);
  return { scheme: "local_encrypted_v1", iv: iv.toString("base64"), tag: cipher.getAuthTag().toString("base64"), ciphertext: ciphertext.toString("base64") };
}
const records = new Map([...parts].map(([part, bytes]) => [part, JSON.parse(inflateRawSync(bytes.subarray(4)).toString()).contents as string]));
const inline = new Map(records);
const header = JSON.parse(records.get("header")!);
delete header.hasRunAttachTemplatePart;
header.state.runAttachTemplate = JSON.parse(records.get("run-attach-template")!);
inline.set("header", JSON.stringify(header));
inline.delete("run-attach-template");

describe("native checkpoint rollback reader", () => {
  let temporary: Awaited<ReturnType<typeof startEmbeddedPostgresTestDatabase>>;
  let db: ReturnType<typeof createDb>;
  const { runId, issueId, companyId } = binding;
  beforeAll(async () => {
    vi.stubEnv("PAPERCLIP_SECRETS_MASTER_KEY", key.toString("base64"));
    temporary = await startEmbeddedPostgresTestDatabase("checkpoint-rollback-");
    db = createDb(temporary.connectionString);
    await db.insert(companies).values({ id: companyId, name: "Checkpoint test", issuePrefix: "CKP" });
    const [agent] = await db.insert(agents).values({ companyId, name: "Reader", adapterType: "process" }).returning();
    await db.insert(issues).values({ id: issueId, companyId, title: "Recovery" });
    await db.insert(heartbeatRuns).values({ id: runId, companyId, agentId: agent!.id, issueId, nativeIssueId: issueId,
      status: "running", runtimeMode: "native" });
  }, 120_000);
  afterEach(async () => { await db.delete(nativeRunnerCheckpoints).where(eq(nativeRunnerCheckpoints.runId, runId)); });
  afterAll(async () => {
    vi.unstubAllEnvs();
    await db?.$client.end({ timeout: 0 });
    await temporary?.cleanup();
  });

  async function seed(input = parts) {
    const rows = [...input].map(([part, bytes]) => ({ ...binding, part, material: seal(bytes) }));
    await db.insert(nativeRunnerCheckpoints).values(rows);
    return rows.find(row => row.part === "header")!.material;
  }

  it("restores all split records into the inline checkpoint and its controller directory", async () => {
    await seed();
    const root = mkdtempSync(join(tmpdir(), "restore-split-"));
    try {
      const checkpoint = await restoreNativeRunnerCheckpoint(db, binding, root, identity.normalizedSessionId);
      expect(checkpoint!.records.size).toBe(4);
      for (const [part, value] of inline) expect(JSON.parse(checkpoint!.records.get(part)!)).toEqual(JSON.parse(value));
      const state = JSON.parse(readFileSync(join(root, "control-plane/control-plane-state.json"), "utf8"));
      expect(state.runAttachTemplate).toEqual(header.state.runAttachTemplate);
      expect(state.commands).toEqual([1, 2].map(n => JSON.parse(records.get(`command:${n}`)!)));
    } finally { rmSync(root, { recursive: true, force: true }); }
  });

  it("accepts a split journal independently of whether an envelope compressed", async () => {
    const plain = new Map([...records].map(([part, contents]) => [part, Buffer.from(JSON.stringify({ ...binding, part, contents }))]));
    await seed(plain);
    const loaded = await loadNativeRunnerCheckpoint(db, binding);
    expect(JSON.parse(loaded!.records.get("header")!)).toEqual(header);
    expect(await nativeRunnerNeverAuthenticated(db, binding, identity)).toBe(true);
  });

  it("recognizes the split bootstrap, including bounded rollout and restart header reads", async () => {
    const material = await seed();
    const read = createNativeRunnerUpgradeHeaderMemo().read();
    expect(read.inspect(binding, "revision", material)).toMatchObject({ runId, runnerInstanceId: identity.runnerInstanceId });
    read.finish();
    expect(await loadNativeRunnerCheckpointHeader(db, binding)).toBe(records.get("header"));
    const proof = inspectUnclaimedBootstrapCheckpoint(inline, identity);
    expect(proof).not.toBeNull();
    expect(await loadNativeUnclaimedBootstrapCheckpoint(db, binding, identity)).toEqual(proof);
    expect(await nativeRunnerNeverAuthenticated(db, binding, identity)).toBe(true);
    expect(await nativeRunnerCheckpointRemoteBootstrapProof(db, binding, identity)).toBe("bootstrap_incomplete");
  });

  it("still writes and reads four plain JSON envelopes with the template inline", async () => {
    const checkpoint = decodeDurablePrpCheckpoint(inline);
    await db.transaction(tx => insertMigratedNativeRunnerCheckpoint(tx, binding, checkpoint));
    const rows = await db.select().from(nativeRunnerCheckpoints).where(eq(nativeRunnerCheckpoints.runId, runId));
    expect(rows).toHaveLength(4);
    const cipher = createLocalEncryptedCipher("read");
    for (const row of rows) expect(JSON.parse(cipher.decrypt(row.material))).toEqual({ ...binding, part: row.part, contents: checkpoint.records.get(row.part) });
    expect((await loadNativeRunnerCheckpoint(db, binding))!.records).toEqual(checkpoint.records);
    expect(await loadNativeUnclaimedBootstrapCheckpoint(db, binding, identity)).toEqual(inspectUnclaimedBootstrapCheckpoint(inline, identity));
  });

  it.each(["corrupt", "missing", "swapped"])("refuses a %s template without granting bootstrap proof", async mode => {
    const damaged = new Map(parts);
    if (mode === "corrupt") damaged.set("run-attach-template", Buffer.from([0x50, 0x43, 0x5a, 1, 0xff]));
    if (mode === "missing") damaged.delete("run-attach-template");
    if (mode === "swapped") damaged.set("run-attach-template", parts.get("cursor")!);
    await seed(damaged);
    await expect(loadNativeRunnerCheckpoint(db, binding)).rejects.toThrow(/^native_runner_checkpoint_(invalid|incomplete|binding_mismatch)$/);
    expect(await loadNativeUnclaimedBootstrapCheckpoint(db, binding, identity)).toBeNull();
    expect(await nativeRunnerNeverAuthenticated(db, binding, identity)).toBe(false);
    expect(await nativeRunnerCheckpointRemoteBootstrapProof(db, binding, identity)).toBeNull();
  });
});
