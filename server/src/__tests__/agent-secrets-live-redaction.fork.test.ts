import { createHash, randomUUID } from "node:crypto";
import { mkdirSync, rmSync } from "node:fs";
import os from "node:os";
import path from "node:path";
import { Readable } from "node:stream";
import express from "express";
import request from "supertest";
import { eq } from "drizzle-orm";
import { afterAll, beforeAll, describe, expect, it } from "vitest";
import {
  agents, companies, completionContracts, createDb, heartbeatRunEvents, heartbeatRuns, issues,
} from "@paperclipai/db";
import { errorHandler } from "../middleware/error-handler.js";
import { secretRoutes } from "../routes/secrets.js";
import { secretService } from "../services/secrets.js";
import { createAgentIdentityRedactor } from "../services/agent-identity-redaction.js";
import { attachRunOutputRedactor } from "../services/run-protected-text.js";
import { createHeartbeatRunOutput } from "../services/heartbeat/run-output.js";
import { createObjectRunLogStore } from "../services/object-run-log-store.js";
import { NATIVE_COMPLETION_CONTRACT_SCHEMA } from "../services/native-runtime/completion-contracts.js";
import { PaperclipControlPlanePort } from "../services/native-runtime/paperclip-control-plane-port.js";
import type { StorageProvider } from "../storage/types.js";
import type { PrpEvent } from "../vendor/paperclip-runner/index.js";
import { getEmbeddedPostgresTestSupport, startEmbeddedPostgresTestDatabase } from "./helpers/embedded-postgres.js";

const support = await getEmbeddedPostgresTestSupport();

// Only the object store's storage is replaced; the log store, writer, port, redactors, routes and database are real.
function memoryProvider(): StorageProvider {
  const objects = new Map<string, Buffer>();
  const etag = (bytes: Buffer) => createHash("sha256").update(bytes).digest("hex");
  return {
    id: "s3",
    async putObject() { throw new Error("unconditional object write"); },
    async putObjectConditional(input) {
      const old = objects.get(input.objectKey);
      if (input.ifNoneMatch ? old : !old || etag(old) !== input.ifMatch) throw Object.assign(new Error("conflict"), { name: "PreconditionFailed" });
      const chunks: Buffer[] = [];
      for await (const chunk of Readable.from(input.body)) chunks.push(Buffer.from(chunk));
      const bytes = Buffer.concat(chunks);
      objects.set(input.objectKey, bytes);
      return { etag: etag(bytes) };
    },
    async getObject(input) {
      const bytes = objects.get(input.objectKey);
      if (!bytes) throw Object.assign(new Error("missing"), { name: "NoSuchKey" });
      return { stream: Readable.from([bytes]), etag: etag(bytes) };
    },
    async headObject(input) { return { exists: objects.has(input.objectKey) }; },
    async deleteObject(input) { objects.delete(input.objectKey); },
    async listObjects(input) { return { keys: [...objects.keys()].filter((key) => key.startsWith(input.prefix)) }; },
  };
}

describe.skipIf(!support.supported)("a secret an agent reads mid-run reaches the run's live maskers (fork)", () => {
  let stopDb: (() => Promise<void>) | null = null;
  let db!: ReturnType<typeof createDb>;
  const previousKeyFile = process.env.PAPERCLIP_SECRETS_MASTER_KEY_FILE;
  const secretsTmpDir = path.join(os.tmpdir(), `paperclip-live-redaction-${randomUUID()}`);

  beforeAll(async () => {
    mkdirSync(secretsTmpDir, { recursive: true });
    process.env.PAPERCLIP_SECRETS_MASTER_KEY_FILE = path.join(secretsTmpDir, "master.key");
    const started = await startEmbeddedPostgresTestDatabase("live-redaction");
    stopDb = started.cleanup;
    db = createDb(started.connectionString);
  }, 120_000);
  afterAll(async () => {
    await stopDb?.();
    if (previousKeyFile === undefined) delete process.env.PAPERCLIP_SECRETS_MASTER_KEY_FILE;
    else process.env.PAPERCLIP_SECRETS_MASTER_KEY_FILE = previousKeyFile;
    rmSync(secretsTmpDir, { recursive: true, force: true });
  });

  /** A running native run with its live control-plane port and run-output writer, in this process. */
  async function liveRun() {
    const companyId = randomUUID(), agentId = randomUUID(), issueId = randomUUID(), runId = randomUUID();
    const sessionId = randomUUID(), contractId = randomUUID(), runnerId = randomUUID(), sha = "live-redaction-contract";
    await db.insert(companies).values({ id: companyId, name: "Live redaction", issuePrefix: `L${companyId.slice(0, 7)}`.toUpperCase(), status: "active" });
    await db.insert(agents).values({ id: agentId, companyId, name: "Secret reader", role: "engineer", adapterType: "codex_local", adapterConfig: {}, permissions: {}, status: "running" });
    await db.insert(issues).values({ id: issueId, companyId, title: "Live redaction", status: "in_progress", assigneeAgentId: agentId, workMode: "standard" });
    await db.insert(completionContracts).values({
      id: contractId, companyId, issueId, revision: 1, schemaVersion: NATIVE_COMPLETION_CONTRACT_SCHEMA, policyVersion: "live-rev",
      risk: "standard", completionAuthority: "server_arbiter", incompleteCriteriaPolicy: "preserve_non_terminal",
      contractJson: { revision: "live-rev", objective: "Live", criteria: [{ id: "objective", requirement: "Done" }] },
      canonicalSha256: sha, createdByActorType: "system", createdByActorId: "test",
    });
    const [run] = await db.insert(heartbeatRuns).values({
      id: runId, companyId, agentId, status: "running", runtimeMode: "native", nativeIssueId: issueId, nativeSessionId: sessionId,
      runnerInstanceId: runnerId, completionContractId: contractId, completionContractSha256: sha, contextSnapshot: { issueId },
    }).returning();
    const identity = { companyId, issueId, runId, agentId, sessionId };
    const port = new PaperclipControlPlanePort(db, { ...identity, completionContractId: contractId, completionContractSha256: sha,
      sourceInstanceId: runnerId, controlPlaneSourceInstanceId: "live-control" });
    await port.openRun({ identity, backendKind: "mock", sourceInstanceId: runnerId });
    // The run's execution attaches its output redactor as heartbeat execution does, before any secret is read.
    const output = createHeartbeatRunOutput(db, {
      run: run!, runId, issueId, runLogStore: createObjectRunLogStore({ provider: memoryProvider(), keyPrefix: "logs", flushMs: 1,
        assertWriterAuthority: async (input) => { await input.assertWriterAuthority?.(); } }),
      identityRedactor: attachRunOutputRedactor(runId, createAgentIdentityRedactor()),
      secretKeys: new Set(), appendRunEvent: async () => undefined, getCurrentUserRedactionOptions: async () => ({ enabled: false }),
    });
    const handlers = await output.begin(run!);
    let seq = 0;
    // The protocol's own conformance fixture supplies the event schema name and version.
    const [template] = (await import("@paperclipai/paperclip-runner/testing")).CONTROL_PLANE_CONFORMANCE_EVENTS;
    const event = (eventType: PrpEvent["eventType"], payload: Record<string, unknown>, itemId = "item-1"): PrpEvent => ({
      schema: template!.schema, schemaVersion: template!.schemaVersion, runId,
      sourceInstanceId: runnerId, sourceEventId: `${runnerId}:${++seq}`,
      sourceSeq: seq, sourceKind: "runner", normalizedSessionId: sessionId, eventType, priority: 1, itemId,
      emittedAt: new Date().toISOString(), payload,
    } as PrpEvent);
    const app = express();
    app.use(express.json());
    app.use((req, _res, next) => {
      req.actor = { type: "agent", agentId, companyId, runId, keyScope: { kind: "standard" }, source: "agent_jwt" };
      next();
    });
    app.use("/api", secretRoutes(db));
    app.use(errorHandler);
    return { companyId, agentId, runId, port, output, handlers, event, app };
  }

  const heldCopies = async (runId: string, value: string) =>
    (await db.select().from(heartbeatRunEvents).where(eq(heartbeatRunEvents.runId, runId))).filter((row) => [value, JSON.stringify(value).slice(1, -1)].some((form) => JSON.stringify(row.payload).includes(form))).length;

  it.each([["a plain value", "Zq7-live-route-secret-31"], ["a value with a quote", 'Zq7"live-route-secret-31']])(
    "stores 0 copies of %s the agent read through the secrets route, in events and in the run output", async (_label, value) => {
      const live = await liveRun();
      const svc = secretService(db);
      const secret = await svc.create(live.companyId, { name: "Live route", key: "LIVE_ROUTE", provider: "local_encrypted", value });
      await svc.createBinding({ companyId: live.companyId, secretId: secret.id, targetType: "agent", targetId: live.agentId, configPath: "env.LIVE_ROUTE" });
      const read = await request(live.app).post("/api/agents/me/secrets/live_route/value").expect(200);
      expect(read.body.value).toBe(value);
      // The agent now uses it: an item that starts with it in its input, streamed text around it, and a line of the run's log.
      await live.port.appendEvent(live.event("item.started", { kind: "dynamicToolCall", name: "use", input: { title: `connect with ${value} now` } }));
      for (const part of [`token is ${value.slice(0, 9)}`, `${value.slice(9)} and more\n`])
        await live.port.appendEvent(live.event("item.delta", { kind: "agentMessage", text: part }));
      await live.port.appendEvent(live.event("item.completed", { kind: "agentMessage" }));
      await live.handlers.onLog("stdout", `connect with ${value} now\n`);
      expect.soft(await heldCopies(live.runId, value)).toBe(0);
      expect.soft(live.output.stdoutExcerpt).not.toContain(value);
      expect(live.output.stdoutExcerpt).toContain("connect with");
      // Events the agent read nothing into stay readable.
      expect((await db.select().from(heartbeatRunEvents).where(eq(heartbeatRunEvents.runId, live.runId))).length).toBeGreaterThanOrEqual(4);
    }, 120_000);

  it("stores 0 copies of a value the agent proposes as a new secret, in events and in the run output", async () => {
    const live = await liveRun();
    const value = "Zq7-proposed-secret-value-77";
    await request(live.app).post("/api/agents/me/secret-proposals").send({
      kind: "secret", name: "Proposed", key: "PROPOSED_LIVE", description: "fixture", value, justification: "fixture" }).expect(201);
    await live.port.appendEvent(live.event("item.started", { kind: "dynamicToolCall", name: "use", input: { title: `connect with ${value} now` } }));
    await live.handlers.onLog("stdout", `connect with ${value} now\n`);
    expect.soft(await heldCopies(live.runId, value)).toBe(0);
    expect.soft(live.output.stdoutExcerpt).not.toContain(value);
    expect(live.output.stdoutExcerpt).toContain("connect with");
  }, 120_000);
});
