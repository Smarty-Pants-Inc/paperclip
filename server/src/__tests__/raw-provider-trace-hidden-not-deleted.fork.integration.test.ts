// Fork-only: a raw provider trace is hidden, never deleted.
// An instance admin's DELETE and the retention worker both write the metadata
// tombstone and stop. The native and rehydration channel bytes stay present,
// byte for byte, and the read path keeps refusing the hidden trace.
import { createHash } from "node:crypto";
import { promises as fs } from "node:fs";
import os from "node:os";
import path from "node:path";
import { eq } from "drizzle-orm";
import request from "supertest";
import { afterEach, beforeEach, expect, it, vi } from "vitest";
import {
  ListObjectVersionsCommand,
  ListObjectsV2Command,
  PutBucketVersioningCommand,
  S3Client,
} from "@aws-sdk/client-s3";
import { agents, heartbeatRuns, providerTraceRecords } from "@paperclipai/db";
import { agentRoutes } from "../routes/agents.js";
import { createDeliveryWorkCoordinator } from "../services/delivery-work-coordinator.js";
import { providerTraceStore } from "../services/provider-trace-store.js";
import { createProviderTraceObjectStore } from "../services/provider-trace-object-store.js";
import { createS3StorageProvider } from "../storage/s3-provider.js";
import { idleWorkSnapshot } from "../services/task-admission.js";
import { registerProviderTraceRetentionWork } from "../services/provider-trace-retention-work.js";
import { createMaintenanceS3Boundary } from "./helpers/maintenance/s3-boundary.js";
import { withMaintenanceProvider } from "./helpers/maintenance/server-harness.js";
import {
  describeEmbeddedPostgres,
  routeApp,
  seedCompanyWithBoardAccess,
  useEmbeddedPostgres,
} from "./helpers/route-test-harness.js";

vi.hoisted(() => {
  process.env.PAPERCLIP_PROVIDER_TRACE_RETENTION_MS = "1";
});

const FIXED_NOW = Date.UTC(2026, 0, 1, 12, 0, 0);

function channelEntries(channel: string, frameId: number, payload: unknown) {
  const raw = Buffer.from(JSON.stringify(payload));
  return [
    {
      kind: "frame",
      schema: "paperclip.provider_trace_frame.v1",
      frameId,
      debugChannel: channel,
      debugSequence: 1,
      rawBase64: raw.toString("base64"),
      byteLength: raw.byteLength,
      digest: `sha256:${createHash("sha256").update(raw).digest("hex")}`,
    },
    {
      kind: "trace_status",
      debugChannel: channel,
      debugSequence: 2,
      acknowledgedDebugSequence: 1,
      status: "complete",
      reason: null,
    },
  ];
}

const nativeBytes = Buffer.from(
  `${channelEntries("rust_native", 1, { channel: "native", frame: 1 }).map((entry) => JSON.stringify(entry)).join("\n")}\n`,
);
const rehydrationBytes = Buffer.from(
  `${channelEntries("typescript_runnerd_rehydration", 2, { channel: "rehydration", frame: 2 }).map((entry) => JSON.stringify(entry)).join("\n")}\n`,
);

describeEmbeddedPostgres("a hidden provider trace keeps both raw channels", () => {
  const ctx = useEmbeddedPostgres("raw-provider-trace-hidden-");
  let directory: string;

  beforeEach(async () => {
    directory = await fs.mkdtemp(path.join(os.tmpdir(), "raw-provider-trace-hidden-"));
    vi.stubEnv("PAPERCLIP_CONFIG", path.join(directory, "config.json"));
    vi.stubEnv("PROVIDER_TRACE_BASE_PATH", directory);
    vi.stubEnv("PAPERCLIP_STORAGE_PROVIDER", "local_disk");
    vi.stubEnv("PAPERCLIP_SECRETS_MASTER_KEY", "f".repeat(64));
    vi.useFakeTimers({ toFake: ["Date"], now: FIXED_NOW });
  });

  afterEach(async () => {
    vi.useRealTimers();
    vi.unstubAllEnvs();
    await fs.rm(directory, { recursive: true, force: true });
  });

  async function capturedTrace() {
    const { companyId, actor } = await seedCompanyWithBoardAccess(ctx.db, "Trace retention");
    const [agent] = await ctx.db
      .insert(agents)
      .values({
        companyId,
        name: "Worker",
        role: "engineer",
        status: "idle",
        adapterType: "paperclip_runner",
        adapterConfig: { provider: "codex" },
      })
      .returning();
    const [run] = await ctx.db
      .insert(heartbeatRuns)
      .values({
        companyId,
        agentId: agent!.id,
        status: "succeeded",
        invocationSource: "on_demand",
      })
      .returning();
    const store = providerTraceStore(ctx.db);
    const capture = await store.prepare({
      runId: run!.id,
      companyId,
      provider: "codex",
      requestedBy: "test",
    });
    expect(new Date(capture.metadata.expiresAt).getTime()).toBe(FIXED_NOW + 1);
    const rehydrationPath = `${capture.path}.rehydration`;
    await fs.writeFile(capture.path, nativeBytes);
    await fs.writeFile(rehydrationPath, rehydrationBytes);
    const finalized = await store.finalize(run!.id, companyId);
    expect(finalized).toMatchObject({ status: "complete" });
    return {
      companyId,
      actor: { ...actor, isInstanceAdmin: true },
      runId: run!.id,
      store,
      nativePath: capture.path,
      rehydrationPath,
    };
  }

  it("keeps both channel files when an instance admin deletes the trace", async () => {
    const f = await capturedTrace();
    const app = routeApp(ctx.db, f.actor, agentRoutes);

    const visible = await request(app).get(`/api/heartbeat-runs/${f.runId}/provider-trace`).expect(200);
    expect(visible.body.trace).not.toBeNull();

    const deleted = await request(app).delete(`/api/heartbeat-runs/${f.runId}/provider-trace`).expect(200);
    expect(deleted.body).toEqual({ ok: true });
    const [row] = await ctx.db
      .select()
      .from(providerTraceRecords)
      .where(eq(providerTraceRecords.runId, f.runId));
    expect(row).toMatchObject({ status: "deleted" });
    expect(row!.deletedAt).not.toBeNull();

    const hidden = await request(app).get(`/api/heartbeat-runs/${f.runId}/provider-trace`).expect(200);
    expect(hidden.body).toEqual({ trace: null, entries: [] });
    await request(app).get(`/api/heartbeat-runs/${f.runId}/provider-trace/download`).expect(404);

    expect(await fs.readFile(f.nativePath)).toEqual(nativeBytes);
    expect(await fs.readFile(f.rehydrationPath)).toEqual(rehydrationBytes);
  });

  const bucket = "maintenance-test";

  async function withS3(run: (endpoint: string, client: S3Client) => Promise<void>) {
    const fixture = createMaintenanceS3Boundary();
    await withMaintenanceProvider(fixture.server, async endpoint => {
      vi.stubEnv("PAPERCLIP_STORAGE_PROVIDER", "s3");
      vi.stubEnv("PAPERCLIP_STORAGE_S3_BUCKET", bucket);
      vi.stubEnv("PAPERCLIP_STORAGE_S3_ENDPOINT", endpoint);
      vi.stubEnv("PAPERCLIP_STORAGE_S3_REGION", "us-east-1");
      vi.stubEnv("PAPERCLIP_STORAGE_S3_FORCE_PATH_STYLE", "true");
      vi.stubEnv("PAPERCLIP_STORAGE_S3_PREFIX", "");
      vi.stubEnv("AWS_ACCESS_KEY_ID", "fixture-only");
      vi.stubEnv("AWS_SECRET_ACCESS_KEY", "fixture-only");
      vi.stubEnv("AWS_SESSION_TOKEN", undefined);
      const client = new S3Client({
        endpoint,
        region: "us-east-1",
        forcePathStyle: true,
        credentials: { accessKeyId: "fixture-only", secretAccessKey: "fixture-only" },
      });
      try {
        await client.send(new PutBucketVersioningCommand({
          Bucket: bucket,
          VersioningConfiguration: { Status: "Enabled" },
        }));
        await run(endpoint, client);
        expect(fixture.snapshot().errors).toEqual([]);
      } finally {
        client.destroy();
      }
    });
  }

  async function listJournalObjects(client: S3Client, prefix: string) {
    const page = await client.send(new ListObjectsV2Command({ Bucket: bucket, Prefix: prefix }));
    return (page.Contents ?? [])
      .map(object => ({ key: object.Key, etag: object.ETag, size: object.Size }))
      .sort((left, right) => (left.key ?? "").localeCompare(right.key ?? ""));
  }

  async function listJournalVersions(client: S3Client, prefix: string) {
    const page = await client.send(new ListObjectVersionsCommand({ Bucket: bucket, Prefix: prefix }));
    return [
      ...(page.Versions ?? []).map(version => ({
        key: version.Key,
        versionId: version.VersionId,
        isLatest: version.IsLatest,
        etag: version.ETag,
        size: version.Size,
      })),
      ...(page.DeleteMarkers ?? []).map(version => ({
        key: version.Key,
        versionId: version.VersionId,
        isLatest: version.IsLatest,
        etag: undefined,
        size: undefined,
      })),
    ].sort((left, right) => (left.key ?? "").localeCompare(right.key ?? "")
      || (left.versionId ?? "").localeCompare(right.versionId ?? ""));
  }

  async function seedTraceRun(name: string) {
    const { companyId, actor } = await seedCompanyWithBoardAccess(ctx.db, name);
    const [agent] = await ctx.db
      .insert(agents)
      .values({
        companyId,
        name: "Worker",
        role: "engineer",
        status: "idle",
        adapterType: "paperclip_runner",
        adapterConfig: { provider: "codex" },
      })
      .returning();
    const [run] = await ctx.db
      .insert(heartbeatRuns)
      .values({
        companyId,
        agentId: agent!.id,
        status: "running",
        invocationSource: "on_demand",
      })
      .returning();
    return { companyId, actor: { ...actor, isInstanceAdmin: true }, runId: run!.id };
  }

  it("releases capture ownership on hide between attempts without deleting trace bytes", async () => {
    await withS3(async (endpoint, client) => {
      const { companyId, actor, runId } = await seedTraceRun("Capture ownership");
      const provider = createS3StorageProvider({
        endpoint,
        bucket,
        region: "us-east-1",
        forcePathStyle: true,
      });
      const objectStore = createProviderTraceObjectStore(provider, "provider-traces");
      const store = providerTraceStore(ctx.db, { objectStore });
      const baseline = idleWorkSnapshot().active;
      const capture = await store.prepare({
        runId,
        companyId,
        provider: "codex",
        requestedBy: "test",
        assertWriterAuthority: async () => undefined,
      });
      try {
        expect(idleWorkSnapshot().active).toBe(baseline + 1);
        await fs.writeFile(capture.path, nativeBytes);
        await fs.writeFile(`${capture.path}.rehydration`, rehydrationBytes);
        const row = (await store.getByRun(runId, companyId))!;
        const prefix = `provider-traces/segments-v1/${companyId}/${runId}/`;
        await vi.waitFor(async () => {
          const keys = (await listJournalObjects(client, prefix)).map(object => object.key ?? "");
          expect(keys.some(key => key.includes("/native/objects/"))).toBe(true);
          expect(keys.some(key => key.includes("/rehydration/objects/"))).toBe(true);
        }, { timeout: 10_000 });
        const objectsBefore = await listJournalObjects(client, prefix);
        const versionsBefore = await listJournalVersions(client, prefix);
        const channelBefore = await objectStore.read(row.traceRef);
        expect(channelBefore).toEqual(Buffer.concat([nativeBytes, rehydrationBytes]));
        const hidden = await store.remove(runId, companyId);
        expect(hidden).toMatchObject({ status: "deleted", deletedAt: expect.any(Date) });
        expect(idleWorkSnapshot().active).toBe(baseline);
        const objectsAfter = await listJournalObjects(client, prefix);
        const versionsAfter = await listJournalVersions(client, prefix);
        expect(objectsAfter).toEqual(objectsBefore);
        expect(versionsAfter).toEqual(versionsBefore);
        expect(await objectStore.read(row.traceRef)).toEqual(channelBefore);
        expect(await fs.readFile(capture.path)).toEqual(nativeBytes);
        expect(await fs.readFile(`${capture.path}.rehydration`)).toEqual(rehydrationBytes);
        expect(await store.inspect(runId, companyId)).toEqual({ trace: null, entries: [] });
        expect(await store.download(runId, companyId)).toBeNull();
        const app = routeApp(ctx.db, actor, agentRoutes);
        const hiddenGet = await request(app).get(`/api/heartbeat-runs/${runId}/provider-trace`).expect(200);
        expect(hiddenGet.body).toEqual({ trace: null, entries: [] });
        await request(app).get(`/api/heartbeat-runs/${runId}/provider-trace/download`).expect(404);
        process.stdout.write(`[805] S3 populated journal proof ${JSON.stringify({
          objectsBefore,
          objectsAfter,
          versionsBefore,
          versionsAfter,
          channelPreserved: true,
          accessHidden: true,
        })}\n`);
      } finally {
        await objectStore.stopRun(companyId, runId).catch(() => undefined);
      }
    });
  }, 30_000);

  it.each(["new", "existing"] as const)(
    "releases capture ownership when a DB error follows an S3 capture open (%s trace)",
    async (kind) => {
      await withS3(async (endpoint, client) => {
        const { companyId, runId } = await seedTraceRun(`Capture handoff ${kind}`);
        const provider = createS3StorageProvider({
          endpoint,
          bucket,
          region: "us-east-1",
          forcePathStyle: true,
        });
        const objectStore = createProviderTraceObjectStore(provider, "provider-traces");
        const store = providerTraceStore(ctx.db, { objectStore });
        const baseline = idleWorkSnapshot().active;
        try {
          let objectsBefore: Awaited<ReturnType<typeof listJournalObjects>> | undefined;
          let versionsBefore: Awaited<ReturnType<typeof listJournalVersions>> | undefined;
          if (kind === "existing") {
            const capture = await store.prepare({
              runId,
              companyId,
              provider: "codex",
              requestedBy: "test",
              assertWriterAuthority: async () => undefined,
            });
            await fs.writeFile(capture.path, nativeBytes);
            await fs.writeFile(`${capture.path}.rehydration`, rehydrationBytes);
            expect(await store.finalize(runId, companyId)).toMatchObject({ status: "complete" });
            expect(idleWorkSnapshot().active).toBe(baseline);
            const prefix = `provider-traces/segments-v1/${companyId}/${runId}/`;
            objectsBefore = await listJournalObjects(client, prefix);
            versionsBefore = await listJournalVersions(client, prefix);
            expect(objectsBefore.some(object => object.key?.includes("/objects/"))).toBe(true);
          }
          let selects = 0;
          const failingDb = new Proxy(ctx.db, {
            get(target, prop) {
              if (prop === "select") {
                return (...args: unknown[]) => {
                  selects += 1;
                  if (selects === 2) throw new Error("injected_db_error_after_capture_open");
                  return (target.select as (...args: unknown[]) => unknown)(...args);
                };
              }
              const value = Reflect.get(target, prop, target);
              return typeof value === "function" ? value.bind(target) : value;
            },
          }) as typeof ctx.db;
          const failingStore = providerTraceStore(failingDb, { objectStore });
          await expect(failingStore.prepare({
            runId,
            companyId,
            provider: "codex",
            requestedBy: "test",
            assertWriterAuthority: async () => undefined,
          })).rejects.toThrow("injected_db_error_after_capture_open");
          expect(selects).toBe(2);
          expect(idleWorkSnapshot().active).toBe(baseline);
          const row = (await ctx.db
            .select()
            .from(providerTraceRecords)
            .where(eq(providerTraceRecords.runId, runId))
            .then(rows => rows[0]))!;
          const prefix = `provider-traces/segments-v1/${companyId}/${runId}/`;
          const objectsAfter = await listJournalObjects(client, prefix);
          const versionsAfter = await listJournalVersions(client, prefix);
          expect(objectsAfter.filter(object => object.key?.endsWith("/head.json"))).toHaveLength(2);
          const sidecar = path.join(directory, path.basename(row.traceRef));
          if (kind === "existing") {
            expect(objectsAfter.filter(object => object.key?.includes("/objects/")))
              .toEqual(objectsBefore!.filter(object => object.key?.includes("/objects/")));
            const preservedVersions = versionsAfter.map(version => ({
              key: version.key,
              versionId: version.versionId,
              etag: version.etag,
              size: version.size,
            }));
            for (const version of versionsBefore!) {
              expect(preservedVersions).toContainEqual({
                key: version.key,
                versionId: version.versionId,
                etag: version.etag,
                size: version.size,
              });
            }
            expect(await fs.readFile(sidecar)).toEqual(nativeBytes);
            expect(await fs.readFile(`${sidecar}.rehydration`)).toEqual(rehydrationBytes);
          } else {
            expect(await fs.readFile(sidecar)).toEqual(Buffer.alloc(0));
            expect(await fs.readFile(`${sidecar}.rehydration`)).toEqual(Buffer.alloc(0));
          }
          expect(row.traceRef).toMatch(/^s3-segments-v1:/);
        } finally {
          await objectStore.stopRun(companyId, runId).catch(() => undefined);
          await ctx.db.delete(providerTraceRecords).where(eq(providerTraceRecords.companyId, companyId)).catch(() => undefined);
        }
      });
    },
    30_000,
  );

  it("keeps both channel files when the retention worker expires the trace", async () => {
    const f = await capturedTrace();
    const app = routeApp(ctx.db, f.actor, agentRoutes);
    const errors: unknown[] = [];
    const coordinator = createDeliveryWorkCoordinator({
      owner: ctx.db,
      canRun: () => true,
      onError: (error) => { errors.push(error); },
    });
    const worker = registerProviderTraceRetentionWork(ctx.db, coordinator, () => true);
    try {
      vi.setSystemTime(new Date(FIXED_NOW + 2));
      worker.wake();
      await vi.waitFor(async () => {
        const [row] = await ctx.db
          .select()
          .from(providerTraceRecords)
          .where(eq(providerTraceRecords.runId, f.runId));
        expect(row).toMatchObject({ status: "expired" });
        expect(row!.deletedAt).not.toBeNull();
      }, { timeout: 5_000 });
    } finally {
      await worker.stop();
      await coordinator.stop();
    }
    expect(errors).toEqual([]);

    const hidden = await request(app).get(`/api/heartbeat-runs/${f.runId}/provider-trace`).expect(200);
    expect(hidden.body).toEqual({ trace: null, entries: [] });
    expect(await fs.readFile(f.nativePath)).toEqual(nativeBytes);
    expect(await fs.readFile(f.rehydrationPath)).toEqual(rehydrationBytes);
  }, 60_000);
});
