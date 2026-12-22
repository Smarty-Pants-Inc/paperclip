import { createCipheriv, createDecipheriv, createHash, createHmac, randomBytes, randomUUID } from "node:crypto";
import { mkdtempSync, readFileSync, rmSync, writeFileSync } from "node:fs";
import { tmpdir } from "node:os";
import { resolve } from "node:path";
import { afterAll, beforeAll, describe, expect, it } from "vitest";
import { sql } from "drizzle-orm";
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
import { getEmbeddedPostgresTestSupport, startEmbeddedPostgresTestDatabase } from "../../__tests__/helpers/embedded-postgres.js";
import {
  DurablePrpControlPlane,
  type DurablePrpCheckpoint,
  type DurableRecoveryIdentity,
  type PrpWireConnection,
  inspectDurablePrpCheckpointHeader,
} from "../../vendor/paperclip-runner/index.js";
import {
  loadNativeRunnerCheckpoint,
  nativeRunnerCheckpointWriter,
  restoreNativeRunnerCheckpoint,
} from "./native-runner-checkpoint.js";

/**
 * MAP + MEASURE + RED for the native runner checkpoint header.
 *
 * Drives the real `DurablePrpControlPlane` and the real
 * `nativeRunnerCheckpointWriter` against embedded PostgreSQL with its default
 * `wal_level = replica`. One made-up warm-attached session is measured for 30
 * saves: a turn's event burst and that turn's connection lease renewal. The
 * RED test adds one new event to a restored checkpoint and checks the change
 * log written for that save.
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

type SaveSample = {
  save: number;
  turn: number;
  trigger: "events" | "lease-renew";
  reset: boolean;
  eventsInTurn: number;
  toolResultBytes: number;
  partsWritten: Record<string, number>;
  storedPartBytes: Record<string, number>;
  removedParts: string[];
  headerBytes: number;
  headerTopLevelBytes: Record<string, number>;
  headerStateBytes: Record<string, number>;
  headerChangedFields: string[];
  changeLogBytes: number;
};

function parseHeader(headerJson: string): { top: Record<string, unknown>; state: Record<string, unknown> } {
  const parsed = JSON.parse(headerJson) as Record<string, unknown>;
  return { top: parsed, state: (parsed.state ?? {}) as Record<string, unknown> };
}

async function currentLsn(db: ReturnType<typeof createDb>): Promise<string> {
  const [row] = await db.execute<{ lsn: string }>(sql`select pg_current_wal_lsn()::text as lsn`);
  return row!.lsn;
}

async function lsnDeltaBytes(db: ReturnType<typeof createDb>, before: string, after: string): Promise<number> {
  const [row] = await db.execute<{ bytes: string | number }>(
    sql`select pg_wal_lsn_diff(${after}::pg_lsn, ${before}::pg_lsn)::bigint as bytes`,
  );
  return Number(row!.bytes);
}

(support.supported ? describe : describe.skip)("native runner checkpoint header split and restore", () => {
  let temporary: Awaited<ReturnType<typeof startEmbeddedPostgresTestDatabase>>;
  let db: ReturnType<typeof createDb>;

  beforeAll(async () => {
    process.env.PAPERCLIP_SECRETS_MASTER_KEY ??= randomBytes(32).toString("base64");
    temporary = await startEmbeddedPostgresTestDatabase("paperclip-checkpoint-header-");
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

  it("splits the completed warm transition command out of the header and restores identical bytes", async () => {
    let saved: DurablePrpCheckpoint | null = null;
    const session = await createWarmSession("restore-bytes", {
      onTargetSave: async (checkpoint, writer) => {
        saved = checkpoint;
        await writer(checkpoint);
      },
    });
    try {
      const baseline = await loadNativeRunnerCheckpoint(db, session.fixture.binding);
      expect(baseline).not.toBeNull();
      const header = baseline!.records.get("header")!;
      const headerBytes = Buffer.byteLength(header);
      expect(headerBytes).toBeLessThan(8 * KIB);
      const parsedHeader = parseHeader(header);
      expect(parsedHeader.top.hasCompletedWarmTransitionCommandPart).toBe(true);
      const completed = parsedHeader.state.completedWarmTransition as Record<string, unknown>;
      expect(completed.command).toBeUndefined();
      expect(Buffer.byteLength(JSON.stringify(completed))).toBeLessThan(8 * KIB);

      const completedCommandJson = baseline!.records.get("completed-warm-transition-command");
      expect(completedCommandJson).toBeDefined();
      expect(Buffer.byteLength(completedCommandJson!)).toBeGreaterThan(250_000);

      const inspectedIdentity = inspectDurablePrpCheckpointHeader(header);
      expect(inspectedIdentity).toEqual(session.fixture.targetIdentity);
      const expectedReceipt = (parsedHeader.state.completedWarmTransition as { receipt: unknown }).receipt;

      expect(saved).not.toBeNull();
      const restoredRoot = resolve(session.root, "restore-bytes");
      const restored = await restoreNativeRunnerCheckpoint(db, session.fixture.binding, restoredRoot);
      expect(restored).not.toBeNull();
      expect([...restored!.records.keys()].sort()).toEqual([...saved!.records.keys()].sort());
      for (const [part, bytes] of saved!.records) {
        expect(restored!.records.get(part)).toBe(bytes);
      }

      const reopened = new DurablePrpControlPlane({
        stateDirectory: resolve(restoredRoot, "control-plane"),
        identity: session.fixture.targetIdentity,
        expectedRunnerVersion,
        expectedRunnerDigest,
      });
      expect(reopened.store.state).toEqual(session.core.store.state);
      await reopened.stop();

      const stateBytes = readFileSync(resolve(restoredRoot, "control-plane", "control-plane-state.json"), "utf8");
      const restoredState = JSON.parse(stateBytes) as Record<string, unknown>;
      const restoredCompleted = restoredState.completedWarmTransition as Record<string, unknown>;
      expect(restoredCompleted.command).toEqual(JSON.parse(completedCommandJson!));
      expect(restoredCompleted.receipt).toEqual(expectedReceipt);
    } finally {
      await session.cleanup();
    }
  }, 120_000);

  it("changes the header row revision when its material changes", async () => {
    const session = await createWarmSession("revision");
    try {
      const baseline = await loadNativeRunnerCheckpoint(db, session.fixture.binding);
      expect(baseline).not.toBeNull();
      const revision = async (part: string) => {
        const [row] = await db.execute<{ xmin: string; ctid: string; updated_at: string; bytes: number }>(sql`
          select xmin::text as xmin, ctid::text as ctid, updated_at::text as updated_at,
            pg_column_size(material)::int as bytes
          from native_runner_checkpoints
          where company_id = ${session.fixture.binding.companyId}::uuid
            and issue_id = ${session.fixture.binding.issueId}::uuid
            and run_id = ${session.fixture.binding.runId}::uuid
            and part = ${part}`);
        return row!;
      };
      const headerBefore = await revision("header");
      const cursorBefore = await revision("cursor");
      expect(headerBefore.bytes).toBeLessThan(8 * KIB);

      const liveHeader = baseline!.records.get("header")!;
      const parsed = parseHeader(liveHeader);
      const changedState = { ...(parsed.state as Record<string, unknown>), lastLeaseExpiresAt: new Date(Date.now() + 123_456).toISOString() };
      const changedHeader = JSON.stringify({ ...parsed.top, state: changedState });
      const writer = nativeRunnerCheckpointWriter(db, session.fixture.owner);
      await writer({
        ...baseline!,
        changedRecords: new Map([["header", changedHeader]]),
        removedRecords: [],
        reset: false,
      });

      const headerAfter = await revision("header");
      const cursorAfter = await revision("cursor");
      expect(headerAfter.xmin).not.toBe(headerBefore.xmin);
      expect(headerAfter.ctid).not.toBe(headerBefore.ctid);
      expect(headerAfter.updated_at).not.toBe(headerBefore.updated_at);
      expect(headerAfter.bytes).toBeLessThan(8 * KIB);
      expect(cursorAfter).toEqual(cursorBefore);
    } finally {
      await session.cleanup();
    }
  }, 120_000);
});
