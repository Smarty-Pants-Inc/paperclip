import { createCipheriv, createDecipheriv, createHash, createHmac, randomBytes, randomUUID } from "node:crypto";
import { mkdtempSync, rmSync, writeFileSync } from "node:fs";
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

function bytesByKey(record: Record<string, unknown>): Record<string, number> {
  return Object.fromEntries(Object.entries(record).map(([key, value]) => [key, Buffer.byteLength(JSON.stringify(value))]));
}

function changedHeaderFields(previousHeaderJson: string | null, currentHeaderJson: string): string[] {
  if (previousHeaderJson === null) return ["<initial>"];
  const previous = parseHeader(previousHeaderJson);
  const current = parseHeader(currentHeaderJson);
  const changed: string[] = [];
  const keys = new Set([...Object.keys(previous.top), ...Object.keys(current.top)]);
  for (const key of keys) {
    if (key === "state") continue;
    if (JSON.stringify(previous.top[key]) !== JSON.stringify(current.top[key])) changed.push(key);
  }
  const stateKeys = new Set([...Object.keys(previous.state), ...Object.keys(current.state)]);
  for (const key of stateKeys) {
    if (JSON.stringify(previous.state[key]) !== JSON.stringify(current.state[key])) changed.push(`state.${key}`);
  }
  return changed.sort();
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

(support.supported ? describe : describe.skip)("native runner checkpoint header measurement", () => {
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

  function toCsv(samples: SaveSample[]): string {
    const columns = [
      "save", "turn", "trigger", "reset", "events_in_turn", "tool_result_bytes",
      "parts_written", "stored_part_bytes", "removed_parts", "header_bytes",
      "header_top_level_bytes", "header_state_bytes", "header_changed_fields", "change_log_bytes",
    ];
    const escape = (value: unknown) => {
      const text = typeof value === "string" ? value : JSON.stringify(value);
      return `"${text.replaceAll('"', '""')}"`;
    };
    const rows = samples.map(sample => [
      sample.save,
      sample.turn,
      sample.trigger,
      sample.reset,
      sample.eventsInTurn,
      sample.toolResultBytes,
      sample.partsWritten,
      sample.storedPartBytes,
      sample.removedParts,
      sample.headerBytes,
      sample.headerTopLevelBytes,
      sample.headerStateBytes,
      sample.headerChangedFields,
      sample.changeLogBytes,
    ].map(escape).join(","));
    return `${columns.join(",")}\n${rows.join("\n")}\n`;
  }

  it("measures 30 real-writer saves of a made-up warm-attached session", async () => {
    let saveHandler: ((checkpoint: DurablePrpCheckpoint) => Promise<void>) | null = null;
    let currentHeaderJson: string | null = null;
    let previousHeaderJson: string | null = null;
    let measure = false;
    let currentOp: {
      turn: number;
      trigger: "events" | "lease-renew";
      eventsInTurn: number;
      toolResultBytes: number;
    } | null = null;
    const samples: SaveSample[] = [];

    const session = await createWarmSession("measure30", {
      onTargetSave: async (checkpoint, write) => {
        if (saveHandler !== null) {
          await saveHandler(checkpoint);
          return;
        }
        if (checkpoint.changedRecords.has("header")) {
          previousHeaderJson = checkpoint.changedRecords.get("header")!;
          currentHeaderJson = previousHeaderJson;
        }
        await write(checkpoint);
      },
    });
    try {
      const [walLevelRow] = await db.execute<{ wal_level: string }>(sql`show wal_level`);
      expect(walLevelRow?.wal_level).toBe("replica");

      const baseline = await loadNativeRunnerCheckpoint(db, session.fixture.binding);
      expect(baseline).not.toBeNull();
      const baselineHeaderJson = baseline!.records.get("header")!;
      const baselineHeader = parseHeader(baselineHeaderJson);
      const baselineHeaderBytes = Buffer.byteLength(baselineHeaderJson);
      const baselineCompleted = Buffer.byteLength(JSON.stringify(baselineHeader.state.completedWarmTransition));
      expect(baselineHeaderBytes).toBeGreaterThan(250_000);
      expect(baselineHeaderBytes).toBeLessThan(330_000);
      expect(baselineCompleted).toBeGreaterThan(250_000);
      expect(baseline!.records.has("run-attach-template")).toBe(true);
      currentHeaderJson = baselineHeaderJson;
      previousHeaderJson = baselineHeaderJson;

      const write = nativeRunnerCheckpointWriter(db, session.fixture.owner);
      saveHandler = async (checkpoint) => {
        if (!measure) {
          if (checkpoint.changedRecords.has("header")) {
            previousHeaderJson = checkpoint.changedRecords.get("header")!;
            currentHeaderJson = previousHeaderJson;
          }
          await write(checkpoint);
          return;
        }
        if (currentOp === null) throw new Error("measured save has no operation metadata");
        const lsnBefore = await currentLsn(db);
        const beforeHeaderJson = currentHeaderJson;
        await write(checkpoint);
        const lsnAfter = await currentLsn(db);

        const changedPartBytes = Object.fromEntries(
          [...checkpoint.changedRecords.entries()].map(([part, value]) => [part, Buffer.byteLength(value)]),
        );
        const changedHeader = checkpoint.changedRecords.get("header");
        if (changedHeader !== undefined) currentHeaderJson = changedHeader;
        if (currentHeaderJson === null) throw new Error("measured save has no header baseline");

        const storedRows = await db.execute<{ part: string; bytes: number }>(sql`
          select part, pg_column_size(material)::int as bytes
          from native_runner_checkpoints
          where run_id = ${session.fixture.binding.runId}::uuid`);
        const storedByPart = new Map(storedRows.map(row => [row.part, row.bytes]));
        const storedPartBytes = Object.fromEntries(
          Object.keys(changedPartBytes).map(part => [part, storedByPart.get(part) ?? 0]),
        );
        const parsed = parseHeader(currentHeaderJson);
        samples.push({
          save: samples.length + 1,
          turn: currentOp.turn,
          trigger: currentOp.trigger,
          reset: checkpoint.reset,
          eventsInTurn: currentOp.eventsInTurn,
          toolResultBytes: currentOp.toolResultBytes,
          partsWritten: changedPartBytes,
          storedPartBytes,
          removedParts: [...checkpoint.removedRecords],
          headerBytes: Buffer.byteLength(currentHeaderJson),
          headerTopLevelBytes: bytesByKey(parsed.top),
          headerStateBytes: bytesByKey(parsed.state),
          headerChangedFields: changedHeader === undefined
            ? []
            : changedHeaderFields(beforeHeaderJson, currentHeaderJson),
          changeLogBytes: await lsnDeltaBytes(db, lsnBefore, lsnAfter),
        });
        previousHeaderJson = currentHeaderJson;
      };

      const waitForFrame = async (
        peer: InMemoryPrpPeer,
        fromIndex: number,
        predicate: (frame: Record<string, unknown>) => boolean,
      ): Promise<{ frame: Record<string, unknown>; nextIndex: number }> => {
        let index = fromIndex;
        for (;;) {
          const frame = await peer.nextDecryptedFrame(index);
          index += 1;
          if (predicate(frame)) return { frame, nextIndex: index };
        }
      };

      measure = true;
      let peerFrameIndex = session.peer.decrypted.length;
      for (let turn = 1; turn <= 15; turn += 1) {
        const eventCount = 20 + ((turn * 17) % 44);
        const toolCount = 1 + (turn % 3);
        const toolSizes = Array.from({ length: toolCount }, (_, index) =>
          2_000 + ((turn * 7_919 + index * 13_337) % 48_001));
        const toolResultBytes = toolSizes.reduce((sum, bytes) => sum + bytes, 0);
        const toolIndices = new Map<number, number>();
        const candidateIndices = [2, Math.floor(eventCount / 2), eventCount - 2];
        for (let index = 0; index < toolCount; index += 1) {
          toolIndices.set(candidateIndices[index]!, toolSizes[index]!);
        }
        const firstSeq = session.core.store.state.ackedSourceSeq + 1;
        const envelopes: Record<string, unknown>[] = [];
        for (let offset = 0; offset < eventCount; offset += 1) {
          const sourceSeq = firstSeq + offset;
          const sourceEventId = `evt_turn_${turn}_${sourceSeq}`;
          const toolBytes = toolIndices.get(offset);
          const payload = toolBytes === undefined
            ? { kind: "item", turn, offset, summary: `made-up turn ${turn} event ${offset}` }
            : { kind: "tool_result", turn, offset, callId: `call_${turn}_${offset}`, tool: "made_up_tool", output: madeUpText(toolBytes, turn * 1000 + offset) };
          envelopes.push(eventEnvelope(session.fixture.targetIdentity, sourceSeq, sourceEventId, payload));
        }
        currentOp = { turn, trigger: "events", eventsInTurn: eventCount, toolResultBytes };
        session.peer.deliverSecureBurst(envelopes);
        const ack = await waitForFrame(session.peer, peerFrameIndex, frame =>
          frame.kind === "ack" && (frame.payload as Record<string, unknown> | undefined)?.ackedSourceSeq === firstSeq + eventCount - 1);
        peerFrameIndex = ack.nextIndex;
        expect(samples).toHaveLength(turn * 2 - 1);
        expect(samples.at(-1)).toMatchObject({ turn, trigger: "events", reset: false, eventsInTurn: eventCount });
        expect(samples.at(-1)!.partsWritten).not.toHaveProperty("header");
        expect(samples.at(-1)!.headerChangedFields).toEqual([]);

        const leaseRenewPayload = {
          connectionLeaseExpiresAtUnixMs: session.peer.leaseExpiresAtUnixMs,
          connectionLeaseRevocationEpoch: session.peer.revocationEpoch,
        };
        currentOp = { turn, trigger: "lease-renew", eventsInTurn: 0, toolResultBytes: 0 };
        session.peer.sendSecure({
          protocol: "paperclip.runner",
          version: 1,
          kind: "lease_renew",
          ...session.fixture.targetIdentity,
          connectionId: session.peer.connectionId,
          connectionLeaseId: session.peer.leaseId,
          payload: leaseRenewPayload,
        });
        const renewed = await waitForFrame(session.peer, peerFrameIndex, frame => frame.kind === "lease_renewed");
        peerFrameIndex = renewed.nextIndex;
        const renewedPayload = renewed.frame.payload as Record<string, unknown>;
        session.peer.leaseExpiresAtUnixMs = renewedPayload.connectionLeaseExpiresAtUnixMs as number;
        expect(samples).toHaveLength(turn * 2);
        expect(samples.at(-1)).toMatchObject({ turn, trigger: "lease-renew", reset: false });
        expect(samples.at(-1)!.partsWritten).toHaveProperty("header");
        expect(samples.at(-1)!.headerChangedFields).toEqual(expect.arrayContaining(["state.leases", "state.lastLeaseExpiresAt"]));
      }
      measure = false;
      expect(samples).toHaveLength(30);
      expect(samples.filter(sample => sample.trigger === "lease-renew")).toHaveLength(15);
      expect(samples.filter(sample => sample.trigger === "events")).toHaveLength(15);

      const report = {
        schema: "paperclip.checkpoint-header-measurement/v1",
        walLevel: walLevelRow?.wal_level,
        templateBytes: session.templateBytes,
        baselineHeaderBytes,
        baselineCompletedWarmTransitionBytes: baselineCompleted,
        saveCount: samples.length,
        samples,
      };
      console.info("native-checkpoint-header-report", JSON.stringify(report));
      const csvPath = process.env.NATIVE_CHECKPOINT_HEADER_CSV;
      if (csvPath) writeFileSync(csvPath, toCsv(samples), "utf8");
    } finally {
      measure = false;
      await session.cleanup();
    }
  }, 180_000);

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
        const lsnBefore = await currentLsn(db);
        await write(checkpoint);
        const lsnAfter = await currentLsn(db);
        measuredChangeLogBytes = await lsnDeltaBytes(db, lsnBefore, lsnAfter);
      });
      await restored.flushCheckpoint();

      expect(captured).not.toBeNull();
      expect(captured!.reset).toBe(true);
      expect([...captured!.changedRecords.keys()].sort()).toEqual(
        expect.arrayContaining(["cursor", "event:1", "header", "run-attach-template"]),
      );
      expect(captured!.changedRecords.get("header")).toBe(baselineHeaderJson);
      const detail = [
        `save changed only one new event but wrote ${measuredChangeLogBytes} change-log bytes`,
        `(header part ${headerBytes} B, header.state.completedWarmTransition ${completedBytes} B, unchanged since the stored checkpoint)`,
      ].join(" ");
      expect(measuredChangeLogBytes, detail).toBeLessThan(32 * KIB);
    } finally {
      await restored?.stop().catch(() => undefined);
      await session.cleanup();
      rmSync(restoreRoot, { recursive: true, force: true });
    }
  }, 120_000);
});
