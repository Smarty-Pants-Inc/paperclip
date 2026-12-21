import { createCipheriv, createDecipheriv, createHash, createHmac, randomBytes, randomUUID } from "node:crypto";
import { mkdirSync, mkdtempSync, rmSync, writeFileSync } from "node:fs";
import { tmpdir } from "node:os";
import { resolve } from "node:path";
import { afterAll, beforeAll, describe, expect, it } from "vitest";
import { and, eq, sql } from "drizzle-orm";
import {
  agents,
  checkpointDb,
  closeCheckpointDb,
  companies,
  createDb,
  heartbeatRuns,
  issues,
  nativeRunFinalizations,
  nativeRunnerCheckpoints,
} from "@paperclipai/db";
import { uniqueIssuePrefix } from "../../__tests__/helpers/issue-prefix.js";
import { connectSyntheticRunner } from "../../__tests__/helpers/synthetic-prp-runner.js";
import { getEmbeddedPostgresTestSupport, startEmbeddedPostgresTestDatabase } from "../../__tests__/helpers/embedded-postgres.js";
import {
  DurablePrpControlPlane,
  type DurablePrpCheckpoint,
  type DurableRecoveryIdentity,
  type PrpWireConnection,
} from "../../vendor/paperclip-runner/index.js";
import {
  loadNativeRunnerCheckpoint,
  nativeRunnerCheckpointWriter,
  restoreNativeRunnerCheckpoint,
} from "./native-runner-checkpoint.js";

/**
 * RED + RELOAD for the native runner checkpoint header.
 *
 * Drives the real `DurablePrpControlPlane` and the real
 * `nativeRunnerCheckpointWriter` against a dedicated embedded PostgreSQL
 * cluster (its own server and database, nothing else connected). The RED test
 * adds one new event to a restored checkpoint and measures this database's
 * own WAL insert bytes with `pg_current_wal_insert_lsn()` before and after
 * only the writer call, then reloads the saved checkpoint from the database.
 * The RELOAD tests drive the shared synthetic PRP client
 * (`__tests__/helpers/synthetic-prp-runner.ts`) over the controller's real
 * control-plane socket, handshake proofs and encrypted frames, matching the
 * Runner package's fork cases (`packages/paperclip-runner/src/control-plane/
 * durable-prp-control-plane.fork-allocation.integration.test.ts` and
 * `durable-prp-control-plane.fork-recovery-input.test.ts`), and read every
 * saved checkpoint back through `loadNativeRunnerCheckpoint` and
 * `restoreNativeRunnerCheckpoint`.
 */

const support = await getEmbeddedPostgresTestSupport();
const expectedRunnerVersion = "0.3.0";
const expectedRunnerDigest = `sha256:${"d".repeat(64)}`;
const KIB = 1_024;

function canonicalJson(value: unknown): string {
  if (Array.isArray(value)) return `[${value.map(canonicalJson).join(",")}]`;
  if (value !== null && typeof value === "object") {
    const record = value as Record<string, unknown>;
    return `{${Object.keys(record).sort().map(key => `${JSON.stringify(key)}:${canonicalJson(record[key])}`).join(",")}}`;
  }
  return JSON.stringify(value);
}

function domainDigest(domain: string, parts: readonly Buffer[]): Buffer {
  const hash = createHash("sha256").update(domain).update(Buffer.from([0]));
  for (const part of parts) {
    const length = Buffer.alloc(8);
    length.writeBigUInt64BE(BigInt(part.length));
    hash.update(length).update(part);
  }
  return hash.digest();
}

function domainHmac(key: Buffer, domain: string, parts: readonly Buffer[]): Buffer {
  const hmac = createHmac("sha256", key).update(domain).update(Buffer.from([0]));
  for (const part of parts) {
    const length = Buffer.alloc(8);
    length.writeBigUInt64BE(BigInt(part.length));
    hmac.update(length).update(part);
  }
  return hmac.digest();
}

function secureNonce(prefix: "P3C1" | "P3S1", counter: bigint): Buffer {
  const nonce = Buffer.alloc(12);
  nonce.write(prefix, 0, "ascii");
  nonce.writeBigUInt64BE(counter, 4);
  return nonce;
}

class InMemoryPrpPeer {
  readonly raw: Record<string, unknown>[] = [];
  readonly decrypted: Record<string, unknown>[] = [];
  #onJson: ((value: unknown) => void) | null = null;
  #onClose: (() => void)[] = [];
  #sendKey: Buffer | null = null;
  #receiveKey: Buffer | null = null;
  #sessionId = "";
  #sendCounter = 0n;
  #receiveCounter = 0n;
  #closed = false;
  #waiters: Array<() => void> = [];
  #rawWaiters: Array<() => void> = [];
  leaseToken: string | null = null;
  connectionId: string | null = null;
  leaseId: string | null = null;
  leaseExpiresAtUnixMs: number | null = null;
  revocationEpoch: number | null = null;

  readonly wire: PrpWireConnection = {
    sendJson: (value: unknown) => {
      const record = value as Record<string, unknown>;
      this.raw.push(record);
      for (const wake of this.#rawWaiters.splice(0)) wake();
      if (this.#receiveKey && record.schema === "paperclip.runner.secure-frame.v1") {
        const counter = BigInt(record.counter as number);
        const nonce = secureNonce("P3S1", counter);
        const aad = Buffer.from(`paperclip.runner.secure-frame.v1\0${this.#sessionId}\0core_to_client\0${counter}`);
        const raw = Buffer.from(record.ciphertext as string, "hex");
        const decipher = createDecipheriv("aes-256-gcm", this.#receiveKey, nonce);
        decipher.setAAD(aad);
        decipher.setAuthTag(raw.subarray(raw.length - 16));
        const plain = Buffer.concat([decipher.update(raw.subarray(0, raw.length - 16)), decipher.final()]);
        this.#receiveCounter += 1n;
        this.decrypted.push(JSON.parse(plain.toString("utf8")) as Record<string, unknown>);
      }
      for (const wake of this.#waiters.splice(0)) wake();
    },
    close: () => {
      this.#closed = true;
      for (const listener of this.#onClose.splice(0)) listener();
      for (const wake of this.#waiters.splice(0)) wake();
      for (const wake of this.#rawWaiters.splice(0)) wake();
    },
    onJson: (listener) => { this.#onJson = listener; },
    onClose: (listener) => { this.#onClose.push(() => listener({ code: 1000, message: "closed" })); },
  };

  get isClosed(): boolean { return this.#closed; }

  async nextRawFrame(fromIndex: number): Promise<Record<string, unknown>> {
    while (this.raw.length <= fromIndex) {
      if (this.#closed) throw new Error(`peer closed while waiting for server frame ${fromIndex}`);
      await new Promise<void>(resolveFrame => this.#rawWaiters.push(resolveFrame));
    }
    return this.raw[fromIndex]!;
  }

  async nextDecryptedFrame(fromIndex: number): Promise<Record<string, unknown>> {
    while (this.decrypted.length <= fromIndex) {
      if (this.#closed) throw new Error(`peer closed while waiting for decrypted frame ${fromIndex}`);
      await new Promise<void>(resolveFrame => this.#waiters.push(resolveFrame));
    }
    return this.decrypted[fromIndex]!;
  }

  async authenticate(
    core: DurablePrpControlPlane,
    token: string,
    selectedIdentity: DurableRecoveryIdentity,
    warmTransitionId?: string,
  ): Promise<Record<string, unknown>> {
    core.attachWireConnection(this.wire);
    const rawBefore = this.raw.length;
    const decryptedBefore = this.decrypted.length;
    const tokenBytes = Buffer.from(token, "utf8");
    const credentialId = `sha256:${domainDigest("paperclip-runner-credential-id-v1", [tokenBytes]).toString("hex")}`;
    const authKey = domainDigest("paperclip-runner-auth-key-v1", [tokenBytes]);
    this.#onJson!({
      protocol: "paperclip.runner",
      version: 1,
      kind: "auth_hello",
      payload: {
        credentialId,
        ...selectedIdentity,
        clientNonce: "client-nonce-header-measurement",
        runnerVersion: expectedRunnerVersion,
        runnerDigest: expectedRunnerDigest,
        protocolMin: 1,
        protocolMax: 1,
        warmTransitionVersion: 1,
        recoveryCursorVersion: 1,
        resume: { ackedSourceSeq: 0, nextSourceEventSeq: 1 },
        ...(warmTransitionId ? { warmTransitionId } : {}),
      },
    });
    const challenge = await this.nextRawFrame(rawBefore);
    const challengePayload = challenge.payload as Record<string, unknown>;
    const serverProof = challengePayload.serverProof as string;
    const canonicalPayload = { ...challengePayload };
    delete canonicalPayload.serverProof;
    const canonicalChallenge = canonicalJson(canonicalPayload);
    const clientProof = domainHmac(authKey, "paperclip-runner-client-proof-v1", [
      Buffer.from(canonicalChallenge),
      Buffer.from(serverProof),
    ]).toString("hex");
    const binding = domainDigest("paperclip-runner-session-binding-v1", [
      Buffer.from(canonicalChallenge),
      Buffer.from(serverProof),
      Buffer.from(clientProof),
    ]);
    this.#sessionId = `sha256:${binding.toString("hex")}`;
    this.#sendKey = domainHmac(authKey, "paperclip-runner-client-to-core-key-v1", [binding]);
    this.#receiveKey = domainHmac(authKey, "paperclip-runner-core-to-client-key-v1", [binding]);
    this.#onJson!({
      protocol: "paperclip.runner",
      version: 1,
      kind: "auth_response",
      payload: {
        credentialId,
        clientNonce: challengePayload.clientNonce,
        serverNonce: challengePayload.serverNonce,
        clientProof,
      },
    });
    const welcome = await this.nextDecryptedFrame(decryptedBefore);
    expect(welcome.kind).toBe("welcome");
    const payload = welcome.payload as Record<string, unknown>;
    this.leaseToken = typeof payload.connectionLeaseToken === "string" ? payload.connectionLeaseToken : null;
    this.connectionId = typeof welcome.connectionId === "string" ? welcome.connectionId : null;
    this.leaseId = typeof payload.connectionLeaseId === "string" ? payload.connectionLeaseId : null;
    this.leaseExpiresAtUnixMs = typeof payload.connectionLeaseExpiresAtUnixMs === "number"
      ? payload.connectionLeaseExpiresAtUnixMs : null;
    this.revocationEpoch = typeof payload.connectionLeaseRevocationEpoch === "number"
      ? payload.connectionLeaseRevocationEpoch : null;
    return welcome;
  }

  sendSecure(envelope: Record<string, unknown>): void {
    const counter = this.#sendCounter;
    this.#sendCounter += 1n;
    const nonce = secureNonce("P3C1", counter);
    const aad = Buffer.from(`paperclip.runner.secure-frame.v1\0${this.#sessionId}\0client_to_core\0${counter}`);
    const cipher = createCipheriv("aes-256-gcm", this.#sendKey!, nonce);
    cipher.setAAD(aad);
    const ciphertext = Buffer.concat([
      cipher.update(Buffer.from(JSON.stringify(envelope), "utf8")),
      cipher.final(),
      cipher.getAuthTag(),
    ]);
    this.#onJson!({
      schema: "paperclip.runner.secure-frame.v1",
      counter: Number(counter),
      ciphertext: ciphertext.toString("hex"),
    });
  }

  deliverSecureBurst(envelopes: Record<string, unknown>[]): void {
    for (const envelope of envelopes) this.sendSecure(envelope);
  }
}

const ROOTS = [
  "amber", "basin", "cedar", "delta", "ember", "fable", "grove", "harbor",
  "ivory", "juniper", "kernel", "lantern", "meadow", "north", "orbit", "prism",
  "quartz", "river", "saffron", "timber", "umber", "valley", "willow", "zephyr",
];
const SUFFIXES = [
  "", "ing", "ed", "er", "ly", "ness", "ment", "al", "ic", "ous", "ive", "ary",
  "ory", "ist", "ism", "ful",
];
const WORDS = ROOTS.flatMap(root => SUFFIXES.map(suffix => `${root}${suffix}`));

function madeUpText(bytes: number, seed: number): string {
  let state = seed >>> 0;
  const parts: string[] = [];
  let length = 0;
  while (length < bytes) {
    state = (Math.imul(state, 1_664_525) + 1_013_904_223) >>> 0;
    const word = WORDS[state % WORDS.length]!;
    parts.push(word);
    length += word.length + 1;
  }
  return parts.join(" ").slice(0, bytes);
}

function madeUpTemplate(): Record<string, unknown> {
  const toolDescriptions = Array.from({ length: 40 }, (_, index) => ({
    name: `made_up_tool_${index}`,
    description: madeUpText(1_000, 10_000 + index * 97),
    inputSchema: {
      type: "object",
      properties: {
        path: { type: "string", description: madeUpText(300, 20_000 + index * 53) },
        query: { type: "string", description: madeUpText(300, 30_000 + index * 71) },
      },
    },
  }));
  return {
    provider: {
      kind: "made-up-provider",
      command: "made-up-agent",
      instructions: madeUpText(205_000, 7),
    },
    authorizedTools: toolDefinitionsToObject(toolDescriptions),
  };
}

function toolDefinitionsToObject(definitions: Array<Record<string, unknown>>): Record<string, unknown> {
  return Object.fromEntries(definitions.map((definition, index) => [`tool_${index}`, definition]));
}

function eventEnvelope(
  identity: DurableRecoveryIdentity,
  sourceSeq: number,
  sourceEventId: string,
  payload: Record<string, unknown>,
): Record<string, unknown> {
  return {
    protocol: "paperclip.runner",
    version: 1,
    kind: "event",
    ...identity,
    payload: {
      schema: "paperclip.prp.event.v1",
      schemaVersion: 1,
      sourceSeq,
      sourceEventId,
      sourceInstanceId: identity.runnerInstanceId,
      sourceKind: "runner",
      runId: identity.runId,
      normalizedSessionId: identity.normalizedSessionId,
      turnId: identity.turnId,
      itemId: identity.itemId,
      eventType: "item.completed",
      priority: 1,
      emittedAt: "2026-12-21T00:00:00.000Z",
      payload,
    },
  };
}

function eventRecord(identity: DurableRecoveryIdentity, sourceSeq: number, sourceEventId: string, payload: Record<string, unknown>) {
  const envelope = eventEnvelope(identity, sourceSeq, sourceEventId, payload);
  return {
    sourceSeq,
    sourceEventId,
    eventType: "item.completed",
    priority: 1,
    envelope,
    deliveryCount: 1,
    logicalEffectCount: 1,
  };
}

function parseHeader(headerJson: string): { top: Record<string, unknown>; state: Record<string, unknown> } {
  const parsed = JSON.parse(headerJson) as Record<string, unknown>;
  return { top: parsed, state: (parsed.state ?? {}) as Record<string, unknown> };
}

function cursorAckedSourceSeq(checkpoint: DurablePrpCheckpoint): number {
  const cursor = JSON.parse(checkpoint.records.get("cursor")!) as { ackedSourceSeq: number };
  return cursor.ackedSourceSeq;
}

function recordEvidence(name: string, payload: unknown): void {
  const line = `EVIDENCE ${name} ${JSON.stringify(payload)}\n`;
  process.stdout.write(line);
  const dir = process.env.NATIVE_CHECKPOINT_EVIDENCE_DIR;
  if (dir) {
    mkdirSync(dir, { recursive: true });
    writeFileSync(resolve(dir, `${name}.json`), `${JSON.stringify(payload, null, 2)}\n`, "utf8");
  }
}

async function currentInsertLsn(db: ReturnType<typeof createDb>): Promise<string> {
  const [row] = await db.execute<{ lsn: string }>(sql`select pg_current_wal_insert_lsn()::text as lsn`);
  return row!.lsn;
}

async function lsnDeltaBytes(db: ReturnType<typeof createDb>, before: string, after: string): Promise<number> {
  const [row] = await db.execute<{ bytes: string | number }>(
    sql`select pg_wal_lsn_diff(${after}::pg_lsn, ${before}::pg_lsn)::bigint as bytes`,
  );
  return Number(row!.bytes);
}

(support.supported ? describe : describe.skip)("native runner checkpoint header measurement", () => {
  let temporary: Awaited<ReturnType<typeof startEmbeddedPostgresTestDatabase>>;
  let db: ReturnType<typeof createDb>;

  beforeAll(async () => {
    process.env.PAPERCLIP_SECRETS_MASTER_KEY ??= randomBytes(32).toString("base64");
    // Dedicated embedded cluster: even under the shared test command this suite's
    // WAL insert LSN covers only this database's writes, with nothing else connected.
    temporary = await startEmbeddedPostgresTestDatabase("paperclip-checkpoint-header-", { localOnly: true });
    db = createDb(temporary.connectionString);
  }, 90_000);

  afterAll(async () => {
    if (db) await closeCheckpointDb(db, 1);
    await db?.$client.end({ timeout: 1 });
    await temporary?.cleanup();
  });

  async function seedRun(label: string) {
    const [company] = await db.insert(companies).values({
      name: `Checkpoint header ${label}`,
      issuePrefix: uniqueIssuePrefix("CH"),
    }).returning();
    const [agent] = await db.insert(agents).values({
      companyId: company!.id,
      name: "Checkpoint header agent",
      adapterType: "process",
    }).returning();
    const [issue] = await db.insert(issues).values({
      companyId: company!.id,
      title: `Checkpoint header ${label}`,
    }).returning();
    const runId = randomUUID();
    const sourceRunId = randomUUID();
    const normalizedSessionId = randomUUID();
    const runnerInstanceId = `runner-${randomUUID()}`;
    const environmentLeaseId = `lease-${randomUUID()}`;
    const bootId = randomUUID();
    const leaseOwner = randomUUID();
    await db.insert(heartbeatRuns).values([
      {
        id: sourceRunId,
        companyId: company!.id,
        agentId: agent!.id,
        status: "running",
        runtimeMode: "native",
        nativeIssueId: issue!.id,
        nativeSessionId: normalizedSessionId,
        issueId: issue!.id,
      },
      {
        id: runId,
        companyId: company!.id,
        agentId: agent!.id,
        status: "running",
        runtimeMode: "native",
        nativeIssueId: issue!.id,
        nativeSessionId: normalizedSessionId,
        issueId: issue!.id,
      },
    ]);
    await db.insert(nativeRunFinalizations).values({
      runId,
      companyId: company!.id,
      issueId: issue!.id,
      phase: "observed",
      attempt: 0,
      controllerBootId: bootId,
      controllerPid: process.pid,
      controllerProcessStartedAt: new Date(),
      controllerGeneration: 1,
      leaseOwner,
      leaseExpiresAt: new Date(Date.now() + 3_600_000),
    });
    const binding = { companyId: company!.id, issueId: issue!.id, runId };
    const owner = {
      ...binding,
      authorityRunId: runId,
      bootId,
      generation: 1,
      leaseOwner,
    };
    return {
      binding,
      owner,
      sourceIdentity: {
        runnerInstanceId,
        environmentLeaseId,
        runId: sourceRunId,
        normalizedSessionId,
        turnId: `turn-${randomUUID()}`,
        itemId: `item-${randomUUID()}`,
      } satisfies DurableRecoveryIdentity,
      targetIdentity: {
        runnerInstanceId,
        environmentLeaseId,
        runId,
        normalizedSessionId,
        turnId: `turn-${randomUUID()}`,
        itemId: `item-${randomUUID()}`,
      } satisfies DurableRecoveryIdentity,
    };
  }

  async function createWarmSession(label: string, options: {
    onTargetSave?: (checkpoint: DurablePrpCheckpoint, write: ReturnType<typeof nativeRunnerCheckpointWriter>) => Promise<void>;
  } = {}) {
    const fixture = await seedRun(label);
    const root = mkdtempSync(resolve(tmpdir(), `checkpoint-header-${label}-`));
    const writer = nativeRunnerCheckpointWriter(db, fixture.owner);
    const core = new DurablePrpControlPlane({
      stateDirectory: resolve(root, "control-plane"),
      identity: fixture.sourceIdentity,
      expectedRunnerVersion,
      expectedRunnerDigest,
    });
    core.setCheckpointPersistence(async checkpoint => {
      if (checkpoint.runId !== fixture.binding.runId) return;
      if (options.onTargetSave) await options.onTargetSave(checkpoint, writer);
      else await writer(checkpoint);
    });
    const peer = new InMemoryPrpPeer();
    const ticket = core.issueBootstrapTicket();
    await peer.authenticate(core, ticket, fixture.sourceIdentity);
    const template = madeUpTemplate();
    const attach = core.queueCommand("run.attach", {
      ...template,
      paperclipNextAuthority: {
        identity: fixture.targetIdentity,
        connection: { mode: "external" },
      },
    }, `attach-${label}`, true);
    const commandFrame = await peer.nextDecryptedFrame(peer.decrypted.length > 0 ? 1 : 0);
    expect(commandFrame.kind).toBe("command");
    const result = {
      commandId: attach.commandId,
      commandType: attach.type,
      controllerSeq: attach.controllerSeq,
      status: "completed",
      result: { attached: true },
    };
    peer.sendSecure({ protocol: "paperclip.runner", version: 1, kind: "command_result", payload: result });
    const resultAck = await peer.nextDecryptedFrame(2);
    const receipt = (resultAck.payload as Record<string, unknown>).warmTransition as Record<string, unknown>;
    const transitionId = receipt.transitionId as string;
    expect(core.store.state.warmTransition?.phase).toBe("prepared");
    const oldLeaseToken = peer.leaseToken;
    expect(oldLeaseToken).toEqual(expect.any(String));
    peer.wire.close();
    const successor = new InMemoryPrpPeer();
    await successor.authenticate(core, oldLeaseToken!, fixture.targetIdentity, transitionId);
    successor.sendSecure({
      protocol: "paperclip.runner",
      version: 1,
      kind: "warm_transition_activated",
      payload: { transitionId },
    });
    const activationAck = await successor.nextDecryptedFrame(1);
    expect(activationAck.kind).toBe("warm_transition_activated_ack");
    expect(core.store.state.completedWarmTransition).toBeDefined();
    const restoredRoot = resolve(root, "restored");
    return {
      fixture,
      root,
      core,
      peer: successor,
      writer,
      templateBytes: Buffer.byteLength(JSON.stringify(template)),
      cleanup: async () => {
        await core.stop().catch(() => undefined);
        rmSync(root, { recursive: true, force: true });
      },
    };
  }

  async function createSharedWarmSession(label: string, options: {
    onTargetSave?: (checkpoint: DurablePrpCheckpoint, write: ReturnType<typeof nativeRunnerCheckpointWriter>) => Promise<void>;
  } = {}) {
    const fixture = await seedRun(label);
    const root = mkdtempSync(resolve(tmpdir(), `checkpoint-header-shared-${label}-`));
    const writer = nativeRunnerCheckpointWriter(db, fixture.owner);
    const core = new DurablePrpControlPlane({
      stateDirectory: resolve(root, "control-plane"),
      identity: fixture.sourceIdentity,
      expectedRunnerVersion,
      expectedRunnerDigest,
    });
    core.setCheckpointPersistence(async checkpoint => {
      if (checkpoint.runId !== fixture.binding.runId) return;
      if (options.onTargetSave) await options.onTargetSave(checkpoint, writer);
      else await writer(checkpoint);
    });
    const runnerBuild = { version: expectedRunnerVersion, digest: expectedRunnerDigest };
    let first: Awaited<ReturnType<typeof connectSyntheticRunner>> | null = null;
    let peer: Awaited<ReturnType<typeof connectSyntheticRunner>> | null = null;
    try {
      await core.start();
      first = await connectSyntheticRunner(core.connectUrl, core.issueBootstrapTicket(), fixture.sourceIdentity, runnerBuild);
      const template = madeUpTemplate();
      core.queueCommand("run.attach", {
        ...template,
        paperclipNextAuthority: {
          identity: fixture.targetIdentity,
          connection: { mode: "external" },
        },
      }, `attach-${label}`, true);
      const commandFrame = await first.nextCommand();
      expect(commandFrame.kind).toBe("command");
      first.answer(commandFrame, { attached: true });
      let resultAck: Record<string, unknown> | null = null;
      for (let attempts = 0; attempts < 10 && !resultAck; attempts += 1) {
        const frame = await first.next();
        if (frame?.kind === "command_result_ack") resultAck = frame;
      }
      expect(resultAck).not.toBeNull();
      const receipt = (resultAck!.payload as Record<string, unknown>).warmTransition as Record<string, unknown>;
      const transitionId = receipt.transitionId as string;
      expect(core.store.state.warmTransition?.phase).toBe("prepared");
      expect(first.leaseToken).toEqual(expect.any(String));
      const oldLeaseToken = first.leaseToken!;
      await first.close();
      first = null;
      peer = await connectSyntheticRunner(core.connectUrl, oldLeaseToken, fixture.targetIdentity, runnerBuild, 0, transitionId);
      peer.send({
        protocol: "paperclip.runner",
        version: 1,
        kind: "warm_transition_activated",
        payload: { transitionId },
      });
      let activationAck: Record<string, unknown> | null = null;
      for (let attempts = 0; attempts < 10 && !activationAck; attempts += 1) {
        const frame = await peer.next();
        if (frame?.kind === "warm_transition_activated_ack") activationAck = frame;
      }
      expect(activationAck).not.toBeNull();
      expect(core.store.state.completedWarmTransition).toBeDefined();
      return {
        fixture,
        root,
        core,
        peer,
        writer,
        templateBytes: Buffer.byteLength(JSON.stringify(template)),
        cleanup: async () => {
          if (peer) await peer.close().catch(() => undefined);
          await core.stop().catch(() => undefined);
          rmSync(root, { recursive: true, force: true });
        },
      };
    } catch (error) {
      if (first) await first.close().catch(() => undefined);
      if (peer) await peer.close().catch(() => undefined);
      await core.stop().catch(() => undefined);
      rmSync(root, { recursive: true, force: true });
      throw error;
    }
  }

  async function checkpointParts(binding: { companyId: string; issueId: string; runId: string }): Promise<string[]> {
    const rows = await db.select({ part: nativeRunnerCheckpoints.part }).from(nativeRunnerCheckpoints)
      .where(and(
        eq(nativeRunnerCheckpoints.companyId, binding.companyId),
        eq(nativeRunnerCheckpoints.runId, binding.runId),
      ));
    return rows.map(row => row.part).sort();
  }

  type StoredCheckpointRow = { part: string; material: Record<string, unknown>; updatedAt: string; xmin: string };
  async function storedCheckpointRows(binding: { companyId: string; issueId: string; runId: string }) {
    const rows = await db.execute<StoredCheckpointRow>(sql`
      select part, material, updated_at::text as "updatedAt", xmin::text as xmin
      from native_runner_checkpoints
      where company_id = ${binding.companyId}::uuid and run_id = ${binding.runId}::uuid`);
    return new Map(rows.map(row => [row.part, row]));
  }

  function sortedRecords(records: ReadonlyMap<string, string>): Array<[string, string]> {
    return [...records.entries()].sort(([left], [right]) => left.localeCompare(right));
  }

  async function assertReloadedCheckpoint(
    binding: { companyId: string; issueId: string; runId: string },
    expected: DurablePrpCheckpoint,
    normalizedSessionId: string,
    label: string,
  ) {
    const reloaded = await loadNativeRunnerCheckpoint(db, binding);
    expect(reloaded).not.toBeNull();
    expect(sortedRecords(reloaded!.records)).toEqual(sortedRecords(expected.records));
    for (const [part, contents] of expected.records) {
      expect(reloaded!.records.get(part), `reloaded record ${part}`).toBe(contents);
    }
    const reloadRoot = mkdtempSync(resolve(tmpdir(), `checkpoint-${label}-reloaded-`));
    try {
      const restoredReload = await restoreNativeRunnerCheckpoint(db, binding, reloadRoot, normalizedSessionId);
      expect(restoredReload).not.toBeNull();
      expect(sortedRecords(restoredReload!.records)).toEqual(sortedRecords(expected.records));
      for (const [part, contents] of expected.records) {
        expect(restoredReload!.records.get(part), `restored record ${part}`).toBe(contents);
      }
    } finally {
      rmSync(reloadRoot, { recursive: true, force: true });
    }
    return reloaded!;
  }

  it("RED: a save whose only change is one new event writes less than 32 KB of change log", async () => {
    const session = await createWarmSession("red");
    let restored: DurablePrpControlPlane | null = null;
    const restoreRoot = mkdtempSync(resolve(tmpdir(), "checkpoint-header-restore-"));
    try {
      const { binding, targetIdentity, owner } = session.fixture;
      const baseline = await loadNativeRunnerCheckpoint(db, binding);
      expect(baseline).not.toBeNull();
      const baselineHeaderJson = baseline!.records.get("header")!;
      const baselineHeader = parseHeader(baselineHeaderJson);
      const headerBytes = Buffer.byteLength(baselineHeaderJson);
      const completedBytes = Buffer.byteLength(JSON.stringify(baselineHeader.state.completedWarmTransition));
      expect(headerBytes).toBeGreaterThan(250_000);
      expect(headerBytes).toBeLessThan(330_000);
      expect(completedBytes).toBeGreaterThan(250_000);
      await session.core.stop();
      await restoreNativeRunnerCheckpoint(db, binding, restoreRoot, targetIdentity.normalizedSessionId);

      restored = new DurablePrpControlPlane({
        stateDirectory: resolve(restoreRoot, "control-plane"),
        identity: targetIdentity,
        expectedRunnerVersion,
        expectedRunnerDigest,
      });
      const write = nativeRunnerCheckpointWriter(db, owner);
      let captured: DurablePrpCheckpoint | null = null;
      let measuredChangeLogBytes = 0;
      const newEvent = eventRecord(targetIdentity, 1, "evt_red_1", { kind: "item", note: "one new made-up event" });
      // The public `store` is the read surface; the RED drives the real core
      // store's commit, the same call the runner makes when an event lands.
      const coreStore = restored.store as unknown as {
        readonly state: object;
        commit(candidate: object, checkpointRequired: boolean, eventDelta: { kind: "append"; added: unknown }): void;
      };
      expect(typeof coreStore.commit).toBe("function");
      coreStore.commit({
        ...coreStore.state,
        ackedSourceSeq: 1,
        committedEvents: [newEvent],
      }, true, { kind: "append", added: newEvent });
      restored.setCheckpointPersistence(async checkpoint => {
        captured = checkpoint;
        const lsnBefore = await currentInsertLsn(db);
        await write(checkpoint);
        const lsnAfter = await currentInsertLsn(db);
        measuredChangeLogBytes = await lsnDeltaBytes(db, lsnBefore, lsnAfter);
      });
      await restored.flushCheckpoint();

      const [walSettings] = await db.execute<{
        wal_level: string;
        synchronous_commit: string;
        port: number | string;
        database: string;
      }>(sql`
        select current_setting('wal_level') as wal_level,
          current_setting('synchronous_commit') as synchronous_commit,
          inet_server_port() as port, current_database() as database`);
      expect(captured).not.toBeNull();
      expect(captured!.reset).toBe(true);
      expect([...captured!.changedRecords.keys()].sort()).toEqual(
        expect.arrayContaining(["cursor", "event:1", "header", "run-attach-template"]),
      );
      expect(captured!.changedRecords.get("header")).toBe(baselineHeaderJson);
      const reloaded = await assertReloadedCheckpoint(binding, captured!, targetIdentity.normalizedSessionId, "header-red");
      expect(cursorAckedSourceSeq(reloaded)).toBe(1);
      expect(reloaded.records.get("event:1")).toBe(captured!.records.get("event:1"));
      expect(reloaded.records.get("header")).toBe(baselineHeaderJson);
      expect(reloaded.records.get("run-attach-template")).toBe(baseline!.records.get("run-attach-template"));
      const detail = [
        `save changed only one new event but wrote ${measuredChangeLogBytes} insert-LSN bytes`,
        `(header part ${headerBytes} B, header.state.completedWarmTransition ${completedBytes} B, unchanged since the stored checkpoint)`,
      ].join(" ");
      recordEvidence("native-checkpoint-red-evidence", {
        walLevel: walSettings?.wal_level,
        synchronousCommit: walSettings?.synchronous_commit,
        serverPort: walSettings?.port,
        database: walSettings?.database,
        measuredInsertLsnDeltaBytes: measuredChangeLogBytes,
        thresholdBytes: 32 * KIB,
        headerBytes,
        completedBytes,
        reloadedParts: [...reloaded.records.keys()].sort(),
        reloadedAckedSourceSeq: cursorAckedSourceSeq(reloaded),
        reloadedSavedEventByteEqual: reloaded.records.get("event:1") === captured!.records.get("event:1"),
        reloadedCursorByteEqual: reloaded.records.get("cursor") === captured!.records.get("cursor"),
        reloadedHeaderByteEqualBaseline: reloaded.records.get("header") === baselineHeaderJson,
        reloadedAttachTemplateByteEqualBaseline: reloaded.records.get("run-attach-template") === baseline!.records.get("run-attach-template"),
        restoredReloadByteEqual: true,
      });
      expect(measuredChangeLogBytes, detail).toBeLessThan(32 * KIB);
    } finally {
      await restored?.stop().catch(() => undefined);
      await session.cleanup();
      rmSync(restoreRoot, { recursive: true, force: true });
    }
  }, 120_000);

  it("RELOAD: a reset save deletes a stale row so it is gone after a reload", async () => {
    const session = await createSharedWarmSession("reload-stale");
    let restored: DurablePrpControlPlane | null = null;
    const restoreRoot = mkdtempSync(resolve(tmpdir(), "checkpoint-reload-stale-"));
    try {
      const { binding, targetIdentity, owner } = session.fixture;
      const baseline = await loadNativeRunnerCheckpoint(db, binding);
      expect(baseline).not.toBeNull();
      await session.peer.close();
      await session.core.stop();
      await restoreNativeRunnerCheckpoint(db, binding, restoreRoot, targetIdentity.normalizedSessionId);

      restored = new DurablePrpControlPlane({
        stateDirectory: resolve(restoreRoot, "control-plane"),
        identity: targetIdentity,
        expectedRunnerVersion,
        expectedRunnerDigest,
      });
      const coreStore = restored.store as unknown as {
        readonly state: object;
        commit(candidate: object, checkpointRequired: boolean, eventDelta: { kind: "append"; added: unknown }): void;
      };
      const newEvent = eventRecord(targetIdentity, 1, "evt_reload_stale_1", { kind: "item", note: "one new made-up event" });
      coreStore.commit({
        ...coreStore.state,
        ackedSourceSeq: 1,
        committedEvents: [newEvent],
      }, true, { kind: "append", added: newEvent });

      const stalePart = "stale-orphan";
      const [sourceRow] = await db.select({ material: nativeRunnerCheckpoints.material })
        .from(nativeRunnerCheckpoints).where(and(
          eq(nativeRunnerCheckpoints.companyId, binding.companyId),
          eq(nativeRunnerCheckpoints.runId, binding.runId),
          eq(nativeRunnerCheckpoints.part, "run-attach-template"))).limit(1);
      expect(sourceRow).toBeDefined();
      await db.insert(nativeRunnerCheckpoints).values({
        companyId: binding.companyId,
        issueId: binding.issueId,
        runId: binding.runId,
        part: stalePart,
        material: sourceRow!.material,
      });
      const partsBefore = await checkpointParts(binding);
      expect(partsBefore).toContain(stalePart);
      const beforeRows = await storedCheckpointRows(binding);
      expect(beforeRows.has(stalePart)).toBe(true);

      const write = nativeRunnerCheckpointWriter(db, owner);
      let captured: DurablePrpCheckpoint | null = null;
      restored.setCheckpointPersistence(async checkpoint => {
        captured = checkpoint;
        await write(checkpoint);
      });
      await restored.flushCheckpoint();
      expect(captured).not.toBeNull();
      expect(captured!.reset).toBe(true);

      const partsAfter = await checkpointParts(binding);
      expect(partsAfter).not.toContain(stalePart);
      const afterRows = await storedCheckpointRows(binding);
      expect(afterRows.has(stalePart)).toBe(false);
      const unchangedParts = ["header", "run-attach-template"];
      for (const part of unchangedParts) {
        const beforeRow = beforeRows.get(part)!;
        const afterRow = afterRows.get(part);
        expect(afterRow, `existing unchanged row ${part} must remain`).toBeDefined();
        expect(afterRow!.xmin, `unchanged part ${part} must not be rewritten`).toBe(beforeRow.xmin);
        expect(afterRow!.updatedAt, `unchanged part ${part} updated_at must not change`).toBe(beforeRow.updatedAt);
        expect(afterRow!.material, `unchanged part ${part} material must not change`).toEqual(beforeRow.material);
      }
      const reloaded = await assertReloadedCheckpoint(binding, captured!, targetIdentity.normalizedSessionId, "reload-stale");
      expect(reloaded.records.has(stalePart)).toBe(false);
      expect(reloaded.records.get("event:1")).toBe(captured!.records.get("event:1"));
      expect(reloaded.records.get("header")).toBe(baseline!.records.get("header"));
      expect(reloaded.records.get("run-attach-template")).toBe(baseline!.records.get("run-attach-template"));
      expect(cursorAckedSourceSeq(reloaded)).toBe(1);
      recordEvidence("reload-stale-evidence", {
        stalePart,
        partsBefore,
        partsAfter,
        reloadedParts: [...reloaded.records.keys()].sort(),
        unchangedPartRowsPreserved: unchangedParts,
        unchangedPartXminBefore: Object.fromEntries(unchangedParts.map(part => [part, beforeRows.get(part)!.xmin])),
        unchangedPartXminAfter: Object.fromEntries(unchangedParts.map(part => [part, afterRows.get(part)!.xmin])),
        reloadedAckedSourceSeq: cursorAckedSourceSeq(reloaded),
        reloadedSavedEventByteEqual: reloaded.records.get("event:1") === captured!.records.get("event:1"),
        reloadedHeaderByteEqualBaseline: reloaded.records.get("header") === baseline!.records.get("header"),
        reloadedAttachTemplateByteEqualBaseline: reloaded.records.get("run-attach-template") === baseline!.records.get("run-attach-template"),
        restoredReloadByteEqual: true,
      });
    } finally {
      await restored?.stop().catch(() => undefined);
      await session.cleanup();
      rmSync(restoreRoot, { recursive: true, force: true });
    }
  }, 120_000);

  it("RELOAD: an unreadable row falls back to a full reset rewrite and reloads", async () => {
    const session = await createSharedWarmSession("reload-unreadable");
    let restored: DurablePrpControlPlane | null = null;
    const restoreRoot = mkdtempSync(resolve(tmpdir(), "checkpoint-reload-unreadable-"));
    try {
      const { binding, targetIdentity, owner } = session.fixture;
      const baseline = await loadNativeRunnerCheckpoint(db, binding);
      expect(baseline).not.toBeNull();
      const baselineHeaderJson = baseline!.records.get("header")!;
      await session.peer.close();
      await session.core.stop();
      await restoreNativeRunnerCheckpoint(db, binding, restoreRoot, targetIdentity.normalizedSessionId);

      restored = new DurablePrpControlPlane({
        stateDirectory: resolve(restoreRoot, "control-plane"),
        identity: targetIdentity,
        expectedRunnerVersion,
        expectedRunnerDigest,
      });
      const coreStore = restored.store as unknown as {
        readonly state: Record<string, unknown>;
        commit(candidate: object, checkpointRequired: boolean, eventDelta: { kind: "append"; added: unknown }): void;
      };
      const newEvent = eventRecord(targetIdentity, 1, "evt_reload_unreadable_1", { kind: "item", note: "one new made-up event" });
      coreStore.commit({
        ...coreStore.state,
        ackedSourceSeq: 1,
        committedEvents: [newEvent],
      }, true, { kind: "append", added: newEvent });

      const beforeRows = await db.select({ part: nativeRunnerCheckpoints.part, updatedAt: nativeRunnerCheckpoints.updatedAt })
        .from(nativeRunnerCheckpoints).where(and(
          eq(nativeRunnerCheckpoints.companyId, binding.companyId),
          eq(nativeRunnerCheckpoints.runId, binding.runId)));
      const beforeUpdatedAt = new Map(beforeRows.map(row => [row.part, row.updatedAt.getTime()]));
      await db.update(nativeRunnerCheckpoints).set({
        material: { schema: "made-up-unreadable", ciphertext: "not-a-valid-ciphertext" },
      }).where(and(
        eq(nativeRunnerCheckpoints.companyId, binding.companyId),
        eq(nativeRunnerCheckpoints.runId, binding.runId),
        eq(nativeRunnerCheckpoints.part, "header")));
      await expect(loadNativeRunnerCheckpoint(db, binding)).rejects.toThrow();

      const write = nativeRunnerCheckpointWriter(db, owner);
      let captured: DurablePrpCheckpoint | null = null;
      let measuredChangeLogBytes = 0;
      let persistHandler: (checkpoint: DurablePrpCheckpoint) => Promise<void> = async checkpoint => {
        captured = checkpoint;
        const lsnBefore = await currentInsertLsn(db);
        await write(checkpoint);
        const lsnAfter = await currentInsertLsn(db);
        measuredChangeLogBytes = await lsnDeltaBytes(db, lsnBefore, lsnAfter);
      };
      restored.setCheckpointPersistence(async checkpoint => {
        await persistHandler(checkpoint);
      });
      await restored.flushCheckpoint();
      expect(captured).not.toBeNull();
      expect(captured!.reset).toBe(true);
      expect(captured!.changedRecords.has("header")).toBe(true);

      const afterRows = await db.select({ part: nativeRunnerCheckpoints.part, updatedAt: nativeRunnerCheckpoints.updatedAt })
        .from(nativeRunnerCheckpoints).where(and(
          eq(nativeRunnerCheckpoints.companyId, binding.companyId),
          eq(nativeRunnerCheckpoints.runId, binding.runId)));
      const afterByPart = new Map(afterRows.map(row => [row.part, row.updatedAt.getTime()]));
      const rewrittenExistingParts = [...beforeUpdatedAt.keys()].filter(part =>
        afterByPart.has(part) && afterByPart.get(part)! > beforeUpdatedAt.get(part)!,
      ).sort();
      expect(rewrittenExistingParts).toEqual(expect.arrayContaining(["cursor", "header", "run-attach-template"]));
      expect(measuredChangeLogBytes).toBeGreaterThan(32 * KIB);

      const reloaded = await assertReloadedCheckpoint(binding, captured!, targetIdentity.normalizedSessionId, "reload-unreadable");
      expect(reloaded.records.get("header")).toBe(baselineHeaderJson);
      expect(cursorAckedSourceSeq(reloaded)).toBe(1);
      expect(reloaded.records.has("event:1")).toBe(true);
      expect(reloaded.records.get("event:1")).toBe(captured!.records.get("event:1"));

      // A failed write makes the controller's next checkpoint a full reset rewrite with readable rows again:
      // unchanged parts must stay untouched and reload byte-equal.
      const firstCaptured = captured!;
      const committed = Array.isArray(coreStore.state.committedEvents) ? coreStore.state.committedEvents : [];
      expect(committed).toHaveLength(1);
      await db.update(nativeRunFinalizations).set({ leaseOwner: randomUUID() })
        .where(eq(nativeRunFinalizations.runId, binding.runId));
      const secondEvent = eventRecord(targetIdentity, 2, "evt_reload_unreadable_2", { kind: "item", note: "one more made-up event" });
      coreStore.commit({
        ...coreStore.state,
        ackedSourceSeq: 2,
        committedEvents: [...committed, secondEvent],
      }, true, { kind: "append", added: secondEvent });
      await expect(restored.flushCheckpoint()).rejects.toThrow("native_runner_checkpoint_owner_lost");
      await db.update(nativeRunFinalizations).set({ leaseOwner: owner.leaseOwner })
        .where(eq(nativeRunFinalizations.runId, binding.runId));
      const beforeSecondRows = await storedCheckpointRows(binding);
      const writeSecond = nativeRunnerCheckpointWriter(db, owner);
      let secondCaptured: DurablePrpCheckpoint | null = null;
      persistHandler = async checkpoint => {
        secondCaptured = checkpoint;
        await writeSecond(checkpoint);
      };
      await restored.flushCheckpoint();
      expect(secondCaptured).not.toBeNull();
      expect(secondCaptured!.reset).toBe(true);
      expect(secondCaptured!.records.has("event:1")).toBe(true);
      expect(secondCaptured!.records.has("event:2")).toBe(true);
      const afterSecondRows = await storedCheckpointRows(binding);
      const unchangedParts = ["header", "run-attach-template"];
      for (const part of unchangedParts) {
        const beforeRow = beforeSecondRows.get(part)!;
        const afterRow = afterSecondRows.get(part);
        expect(afterRow, `existing unchanged row ${part} must remain`).toBeDefined();
        expect(afterRow!.xmin, `unchanged part ${part} must not be rewritten on the following reset save`).toBe(beforeRow.xmin);
        expect(afterRow!.updatedAt, `unchanged part ${part} updated_at must not change on the following reset save`).toBe(beforeRow.updatedAt);
        expect(afterRow!.material, `unchanged part ${part} material must not change on the following reset save`).toEqual(beforeRow.material);
      }
      const followingReloaded = await assertReloadedCheckpoint(
        binding, secondCaptured!, targetIdentity.normalizedSessionId, "reload-unreadable-following");
      expect(followingReloaded.records.get("header")).toBe(baselineHeaderJson);
      expect(followingReloaded.records.get("run-attach-template")).toBe(baseline!.records.get("run-attach-template"));
      expect(cursorAckedSourceSeq(followingReloaded)).toBe(2);
      expect(followingReloaded.records.get("event:1")).toBe(secondCaptured!.records.get("event:1"));
      expect(followingReloaded.records.get("event:2")).toBe(secondCaptured!.records.get("event:2"));
      recordEvidence("reload-unreadable-evidence", {
        corruptedPart: "header",
        changedParts: [...firstCaptured.changedRecords.keys()].sort(),
        partsBefore: beforeRows.map(row => row.part).sort(),
        partsAfter: afterRows.map(row => row.part).sort(),
        rewrittenExistingParts,
        measuredInsertLsnDeltaBytes: measuredChangeLogBytes,
        thresholdBytes: 32 * KIB,
        reloadedParts: [...reloaded.records.keys()].sort(),
        reloadedAckedSourceSeq: cursorAckedSourceSeq(reloaded),
        reloadedSavedEventByteEqual: reloaded.records.get("event:1") === firstCaptured.records.get("event:1"),
        reloadedHeaderByteEqualBaseline: reloaded.records.get("header") === baselineHeaderJson,
        restoredReloadByteEqual: true,
        followingSaveChangedParts: [...secondCaptured!.changedRecords.keys()].sort(),
        followingSaveParts: [...afterSecondRows.keys()].sort(),
        followingSaveUnchangedPartRowsPreserved: unchangedParts,
        followingSaveUnchangedPartXminBefore: Object.fromEntries(unchangedParts.map(part => [part, beforeSecondRows.get(part)!.xmin])),
        followingSaveUnchangedPartXminAfter: Object.fromEntries(unchangedParts.map(part => [part, afterSecondRows.get(part)!.xmin])),
        followingReloadedParts: [...followingReloaded.records.keys()].sort(),
        followingReloadedAckedSourceSeq: cursorAckedSourceSeq(followingReloaded),
        followingReloadedSavedEventByteEqual: followingReloaded.records.get("event:2") === secondCaptured!.records.get("event:2"),
        followingReloadedHeaderByteEqualBaseline: followingReloaded.records.get("header") === baselineHeaderJson,
        followingRestoredReloadByteEqual: true,
      });
    } finally {
      await restored?.stop().catch(() => undefined);
      await session.cleanup();
      rmSync(restoreRoot, { recursive: true, force: true });
    }
  }, 120_000);
});
