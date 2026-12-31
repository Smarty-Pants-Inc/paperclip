// test-budget:allow-standalone-db: one database for every road that removes a sandbox, with saves in a store that counts.
// The real removals, leases, cleanup and S3 client. The sandbox provider only notes what it was asked, in the store's own list,
// so each case shows whether the save was fetched before the sandbox went.
import { createHash, randomBytes, randomUUID } from "node:crypto";
import { mkdir, writeFile } from "node:fs/promises";
import { join } from "node:path";
import { eq, sql } from "drizzle-orm";
import { environmentLeases, environments, executionWorkspaces, heartbeatRuns, issues, nativeHarnessBackups, nativeRunFinalizations, plugins, sandboxCreationOperations } from "@paperclipai/db";
import type { Environment, PaperclipPluginManifestV1 } from "@paperclipai/shared";
import { afterEach, expect, it, vi } from "vitest";
import { CHECKED_BUCKET, CheckedObjectStore, flipped } from "../../__tests__/helpers/checked-object-store.fork.js";
import { describeEmbeddedPostgres, nativeRestartFixture } from "../../__tests__/helpers/native-restart.js";
import { environmentRuntimeService } from "../environment-runtime.js";
import { environmentService } from "../environments.js";
import { retireLowSpaceReusableSandbox } from "../full-reusable-sandbox.js";
import { homeLeftOutHeld, homeLeftOutMark } from "../home-left-out.fork.js";
import { heartbeatService } from "../heartbeat.js";
import type { PluginWorkerManager } from "../plugin-worker-manager.js";
import { ORPHANED_SANDBOX_RECOVERY_KEY } from "../sandbox-stop-and-retain.js";
import { createNativeHarnessBackupStamp } from "./native-harness-backup-stamp.js";
import { nativeHarnessBackupOwner, persistNativeHarnessBackup } from "./native-harness-backup-storage.js";
import { errorWord } from "./native-harness-backup-store-check.fork.js";
import { savesOpenedBeforeRemoval, unopenedSavesOfSandbox, unopenedSavesOfSandboxQuery } from "./sandbox-removal-saves.fork.js";
import type { HomeLeftOut } from "./native-home-limit.fork.js";

describeEmbeddedPostgres("a sandbox goes only after somebody opened the saved conversation", () => {
  const fixture = nativeRestartFixture(), stores: CheckedObjectStore[] = [];
  afterEach(async () => {
    for (const store of stores.splice(0)) await store.stop();
    vi.unstubAllEnvs();
  });
  const provider = "fake-plugin", REMOVED = "sandbox removed";

  async function conversation(options: { reusable?: boolean; storeAnswers?: boolean } = {}) {
    const { reusable = true, storeAnswers = true } = options;
    const store = new CheckedObjectStore();
    stores.push(store);
    vi.stubEnv("PAPERCLIP_SECRETS_MASTER_KEY", randomBytes(32).toString("hex"));
    vi.stubEnv("AWS_ACCESS_KEY_ID", "fixture"); vi.stubEnv("AWS_SECRET_ACCESS_KEY", "fixture");
    const storage = await store.start();
    vi.stubEnv("PAPERCLIP_STORAGE_PROVIDER", "s3"); vi.stubEnv("PAPERCLIP_STORAGE_S3_FORCE_PATH_STYLE", "true");
    vi.stubEnv("PAPERCLIP_STORAGE_S3_ENDPOINT", store.endpoint); vi.stubEnv("PAPERCLIP_STORAGE_S3_BUCKET", CHECKED_BUCKET);
    const { db, runId, issueId } = await fixture.seedRun(randomUUID());
    const { runtimeRoot, companyId, agentId, successor } = fixture.current;
    const pluginId = randomUUID(), workspaceId = randomUUID(), sandbox = randomUUID();
    const manifest: PaperclipPluginManifestV1 = { id: `test.${pluginId}`, apiVersion: 1, version: "1.0.0", displayName: "Boxes", description: "Test sandbox provider",
      author: "Paperclip", categories: ["automation"], capabilities: ["environment.drivers.register"], entrypoints: { worker: "worker.js" },
      environmentDrivers: [{ driverKey: provider, kind: "sandbox_provider", displayName: "Boxes", supportsReusableLeases: true,
        configSchema: { type: "object", properties: { image: { type: "string" }, reuseLease: { type: "boolean" } } } }] };
    await db.insert(plugins).values({ id: pluginId, pluginKey: manifest.id, packageName: "boxes", version: "1.0.0", apiVersion: 1,
      categories: manifest.categories, status: "ready", manifestJson: manifest });
    const methods = ["environmentAcquireLease", "environmentResumeLease", "environmentReleaseLease", "environmentDestroyLease", "environmentStopLease"];
    const calls: string[] = [], refused = new Set<string>();
    let sleeps = true, away = false;
    const workerManager = {
      isRunning: () => !away, getWorker: () => away ? undefined : { supportedMethods: methods },
      call: async (_plugin: string, method: string, params: { providerLeaseId?: string; config: { reuseLease?: boolean } }) => {
        calls.push(method);
        if (refused.has(method)) throw new Error("the provider does not do it now");
        if (method === "environmentAcquireLease") return { providerLeaseId: randomUUID(), metadata: { provider, image: "b", reuseLease: true, remoteCwd: "/workspace" } };
        if (method === "environmentResumeLease") return { providerLeaseId: params.providerLeaseId, metadata: {} };
        if (method === "environmentReleaseLease" && !sleeps) throw new Error("the provider could not stop it");
        if (params.providerLeaseId === sandbox && (method === "environmentDestroyLease" || method === "environmentReleaseLease" && !params.config.reuseLease)) store.requests.push(REMOVED);
        return { providerLeaseId: params.providerLeaseId, state: method === "environmentDestroyLease" ? "destroyed" : "stopped" };
      },
    } as unknown as PluginWorkerManager;
    const config = { provider, image: "a", reuseLease: reusable };
    const [environment] = await db.insert(environments).values({ name: issueId, driver: "sandbox", status: "active", config }).returning();
    await db.insert(executionWorkspaces).values({ id: workspaceId, companyId, sourceIssueId: issueId, mode: "isolated_workspace", strategyType: "isolated_workspace",
      name: "Task files", status: "active", providerType: "cloud_sandbox" });
    await db.update(issues).set({ executionWorkspaceId: workspaceId }).where(eq(issues.id, issueId));

    // One turn, and the save after it.
    await db.update(nativeRunFinalizations).set({ controllerBootId: successor.bootId, leaseOwner: "backup-writer",
      leaseExpiresAt: new Date(Date.now() + 120_000) }).where(eq(nativeRunFinalizations.runId, runId));
    const owner = await nativeHarnessBackupOwner(db, { companyId, issueId, runId, bootId: successor.bootId });
    const sessionScopeId = randomUUID(), scopeDigest = createHash("sha256").update(sessionScopeId).digest("hex");
    const states = join(runtimeRoot, randomUUID()), root = join(states, scopeDigest, "failover-backups", "current");
    vi.stubEnv("PAPERCLIP_RUNNER_STATE_DIR", states);
    await mkdir(join(root, "runner"), { recursive: true });
    /** `leavesOut`: a home over the limit. The save lacks these folders, and the lease says so in the write that names the save. */
    const save = async (leavesOut?: HomeLeftOut) => {
      const identity = { normalizedSessionId: randomUUID(), runnerInstanceId: randomUUID(), completedAt: new Date(Date.now() + 60_000).toISOString(),
        ...(leavesOut ? { homeLeftOut: leavesOut } : {}) };
      await writeFile(join(root, "runner", "session.jsonl"), randomBytes(50_000));
      await writeFile(join(root, "manifest.json"), JSON.stringify({ schema: "paperclip.native-harness-backup.v1", ...identity, sourceProviderLeaseId: sandbox, revision: randomUUID() }));
      await persistNativeHarnessBackup({ db, owner, storage, root, scopeDigest });
      const stamp = createNativeHarnessBackupStamp({ manifestPath: join(root, "manifest.json"), sessionScopeId, authorizedProviderLeaseId: sandbox, ...identity });
      if (leavesOut) {
        const stamps = { nativeHarnessBackup: stamp, ...await homeLeftOutMark(db, { companyId, providerLeaseId: sandbox }, { sourceProviderLeaseId: sandbox, ...identity }) };
        await db.update(environmentLeases).set({ metadata: sql`${environmentLeases.metadata} || ${JSON.stringify(stamps)}::jsonb` }).where(eq(environmentLeases.providerLeaseId, sandbox));
      }
      return stamp;
    };
    if (!storeAnswers) store.head = () => null;
    const nativeHarnessBackup = await save();
    store.head = null; store.sent();
    const { id: leaseId } = await environmentService(db).acquireLease({ companyId, environmentId: environment!.id, executionWorkspaceId: workspaceId, issueId,
      heartbeatRunId: runId, leasePolicy: reusable ? "reuse_by_environment" : "ephemeral", provider, providerLeaseId: sandbox,
      metadata: { ...config, agentId, driver: "sandbox", pluginId, pluginKey: manifest.id, sandboxProviderPlugin: true, nativeHarnessBackup,
        ...(reusable ? { reusableSandboxLease: { version: 1, companyId, environmentId: environment!.id, executionWorkspaceId: workspaceId, issueId, agentId,
          adapterType: "paperclip_runner", provider, runtimeFingerprint: "another image" } } : {}) } });
    // This run made the sandbox; it didn't borrow it from another one.
    await db.insert(sandboxCreationOperations).values({ id: randomUUID(), companyId, environmentId: environment!.id, originalEnvironmentId: environment!.id,
      executionWorkspaceId: workspaceId, issueId, runId, leaseId, provider, driverKey: provider, config, state: "resolved", nextAttemptAt: new Date(), metadata: { creationProviderLeaseId: sandbox } });
    await db.update(heartbeatRuns).set({ status: "succeeded", startedAt: new Date(Date.now() - 60_000), finishedAt: new Date() }).where(eq(heartbeatRuns.id, runId));
    const runtime = environmentRuntimeService(db, { pluginWorkerManager: workerManager });
    const heartbeat = heartbeatService(db, { environmentRuntime: runtime, pluginWorkerManager: workerManager });
    const lease = async () => (await db.select().from(environmentLeases).where(eq(environmentLeases.id, leaseId)))[0]!;
    return { db, store, runtime, companyId, agentId, issueId, workspaceId, runId, sandbox, leaseId, lease, environmentId: environment!.id, calls, refused, save,
      neverSleeps: () => { sleeps = false; },
      /** The provider's add-on is starting again: nobody can be asked anything. */
      addOnAway: (now: boolean) => { away = now; },
      /** The cleanup that runs every few minutes, as if its waiting time was over. */
      clean: async () => {
        await db.update(environmentLeases).set({ metadata: sql`${environmentLeases.metadata} || '{"pendingCleanupRetryAfterMs":0}'::jsonb` }).where(eq(environmentLeases.id, leaseId));
        await heartbeat.sweepPendingCleanupLeases();
      },
      /** The next message of the same conversation, after somebody changed the environment. */
      nextRun: async (image: string) => {
        const next = randomUUID();
        await db.insert(heartbeatRuns).values({ id: next, companyId, agentId, issueId, nativeIssueId: issueId, invocationSource: "automation", runtimeMode: "native",
          status: "running", startedAt: new Date(), contextSnapshot: { issueId } });
        await db.update(environments).set({ config: { ...config, image } }).where(eq(environments.id, environment!.id));
        await runtime.acquireRunLease({ companyId, agentId, issueId, heartbeatRunId: next, environment: { ...environment!, config: { ...config, image } } as unknown as Environment,
          adapterType: "paperclip_runner", persistedExecutionWorkspace: { id: workspaceId, mode: "isolated_workspace" } });
      } };
  }
  type Conversation = Awaited<ReturnType<typeof conversation>>;
  const wantsCleanup = async (t: Conversation) => { await environmentService(t.db).releaseLease(t.leaseId, "pending_cleanup", { cleanupStatus: "failed" }); };

  const roads: [string, (t: Conversation) => Promise<unknown>, { reusable?: boolean }?][] = [
    ["the task is finished", async t => {
      await t.db.update(issues).set({ status: "done" }).where(eq(issues.id, t.issueId));
      await t.runtime.destroyReusableSandboxLeases({ companyId: t.companyId, issueId: t.issueId });
    }],
    ["its folder is closed", t => t.runtime.destroyReusableSandboxLeases({ companyId: t.companyId, executionWorkspaceId: t.workspaceId })],
    ["its environment is deleted", t => t.runtime.destroyReusableSandboxLeasesForEnvironment({ environmentId: t.environmentId, consentedBy: "somebody" })],
    ["it no longer fits the settings", async t => {
      await environmentService(t.db).releaseLease(t.leaseId, "released");
      await t.nextRun("b");
    }],
    ["it has less than 2 GB free", async t => {
      expect(await retireLowSpaceReusableSandbox(t.db, (await environmentService(t.db).getLeaseById(t.leaseId))!, t.runId)).toBe(true);
      await environmentService(t.db).releaseLease(t.leaseId, "released");
      await t.nextRun("a");
    }],
    ["its lease is over", t => t.runtime.releaseRunLeases(t.runId, "expired")],
    ["its run removes it at its end", t => t.runtime.releaseRunLeases(t.runId, "released", undefined, "destroy")],
    ["it is not kept after its run", t => t.runtime.releaseRunLeases(t.runId, "released"), { reusable: false }],
    ["it could not be put to sleep", async t => { t.neverSleeps(); await t.runtime.releaseRunLeases(t.runId, "released"); await t.clean(); }],
    ["an earlier removal failed", async t => { await wantsCleanup(t); await t.clean(); }],
    ["an earlier removal failed and its environment is gone", async t => {
      await wantsCleanup(t);
      await t.db.delete(environments).where(eq(environments.id, t.environmentId));
      await t.clean();
    }],
    ["an earlier release failed", async t => { await wantsCleanup(t); await t.clean(); }, { reusable: false }],
  ];

  it.each(roads)("opens the save first when %s", async (_road, remove, options) => {
    const t = await conversation(options);
    await remove(t);
    expect(t.store.sent()).toEqual(["GET", REMOVED]);
    const [save] = await t.db.select().from(nativeHarnessBackups).where(eq(nativeHarnessBackups.issueId, t.issueId));
    expect(save!.reference).toHaveProperty("fullRead.versionId", [...t.store.objects.values()][0]!.version);
  });

  it.each(roads)("keeps the sandbox while the save can't be opened, when %s", async (_road, remove, options) => {
    const t = await conversation(options), object = [...t.store.objects.values()][0]!, good = object.bytes;
    object.bytes = flipped(good);
    await remove(t);
    expect(t.store.sent()).toEqual(["GET"]);
    expect(await t.lease()).toMatchObject({ status: "pending_cleanup", cleanupStatus: "failed", providerLeaseId: t.sandbox });
    // The store doesn't answer at all.
    t.store.objects.clear();
    await t.clean();
    expect(t.store.sent()).not.toContain(REMOVED);
    expect(await t.lease()).toMatchObject({ status: "pending_cleanup", cleanupStatus: "failed" });
    // The save is there again: the same cleanup removes the sandbox.
    object.bytes = good;
    t.store.objects.set(t.store.log.at(-1)!.key, object);
    await t.clean();
    expect(t.store.sent()).toEqual(["GET", REMOVED]);
  }, 60_000);

  it.each(roads)("asks whether a save that was opened before is still there, when %s", async (_road, remove, options) => {
    const t = await conversation(options), [key, object] = [...t.store.objects.entries()][0]!;
    await t.db.update(nativeHarnessBackups).set({ reference: sql`${nativeHarnessBackups.reference} || ${JSON.stringify({
      fullRead: { versionId: object.version, byteSize: object.bytes.length, at: new Date().toISOString() } })}::jsonb` }).where(eq(nativeHarnessBackups.issueId, t.issueId));
    t.store.objects.clear();
    await remove(t);
    expect(t.store.sent()).not.toContain(REMOVED);
    expect(await t.lease()).toMatchObject({ status: "pending_cleanup", cleanupStatus: "failed", providerLeaseId: t.sandbox });
    // It is there again: nothing is fetched.
    t.store.objects.set(key, object);
    await t.clean();
    expect(t.store.sent()).toEqual(["HEAD sum", REMOVED]);
  }, 60_000);

  // A removal need not wait for a stop that the provider has not confirmed yet. When it is refused, that stop is still owed.
  it.each(["is there", "is gone"])("goes back to the stop that a removal had put off when the save can't be opened and the environment %s", async environment => {
    const t = await conversation(), object = [...t.store.objects.values()][0]!, good = object.bytes;
    for (const method of ["environmentStopLease", "environmentDestroyLease"]) t.refused.add(method);
    await t.runtime.releaseRunLeases(t.runId, "released", undefined, "stop_and_retain").catch(() => undefined);
    const stop = (await t.lease()).metadata!.sandboxStopAndRetain;
    expect(stop).toBeDefined();
    // The removal waits for the provider's add-on, and puts the stop off.
    t.addOnAway(true);
    await t.runtime.destroyReusableSandboxLeases({ companyId: t.companyId, issueId: t.issueId });
    t.addOnAway(false);
    expect(await t.lease()).toMatchObject({ status: "pending_cleanup", failureReason: "sandbox_destroy_pending", metadata: { sandboxStopAndRetain: stop } });
    if (environment === "is gone") await t.db.delete(environments).where(eq(environments.id, t.environmentId));
    await t.db.update(nativeHarnessBackups).set({ reference: sql`${nativeHarnessBackups.reference} - 'fullRead'` }).where(eq(nativeHarnessBackups.issueId, t.issueId));
    object.bytes = flipped(good);
    t.refused.clear(); t.calls.length = 0;
    for (let pass = 0; pass < 2; pass++) await t.clean();
    expect(t.calls).toEqual(["environmentStopLease"]);
    expect(t.store.sent()).not.toContain(REMOVED);
    expect(await t.lease()).toMatchObject({ status: "released", cleanupStatus: "success", metadata: { remoteExecutionTermination: { state: "stopped" } } });
  }, 60_000);

  it.each(roads)("fetches nothing for a save that was fetched when it was made, when %s", async (_road, remove, options) => {
    const t = await conversation({ ...options, storeAnswers: false });
    await remove(t);
    expect(t.store.sent()).toEqual([REMOVED]);
  });

  /** The sandbox had another conversation before. Its save is gone from the store, a later start found that out, and the task went on in a new one. */
  async function lostConversationIn(t: Conversation, worked: boolean) {
    const session = randomUUID(), [end] = await t.db.select().from(nativeRunFinalizations).where(eq(nativeRunFinalizations.runId, t.runId)), [now] = await t.db.select().from(environmentLeases).where(eq(environmentLeases.id, t.leaseId));
    for (const [lost, here] of [[false, worked], [true, true]] as const) {
      const id = randomUUID(), { id: _lease, ...lease } = now!;
      await t.db.insert(heartbeatRuns).values({ id, companyId: t.companyId, agentId: t.agentId, issueId: t.issueId, nativeIssueId: t.issueId, nativeSessionId: session, invocationSource: "automation", runtimeMode: "native",
        status: lost ? "failed" : "succeeded", startedAt: new Date(Date.now() - 120_000), finishedAt: new Date(Date.now() - 90_000), createdAt: new Date(Date.now() - 120_000) });
      await t.db.insert(nativeRunFinalizations).values({ ...end!, runId: id, phase: "terminal_failure", leaseOwner: null, leaseExpiresAt: null, resultId: null, failureCode: "adapter_failed",
        failureDetail: lost ? { savedConversationUnread: "lost" } : null });
      if (here) await t.db.insert(environmentLeases).values({ ...lease, status: "expired", heartbeatRunId: id, createdAt: new Date(Date.now() - 120_000), metadata: { ...lease.metadata, nativeHarnessBackup: null } });
    }
  }

  const DELETED = "its environment is deleted";
  it.each(roads.filter(([road]) => road !== DELETED))("only stops a sandbox with the last copy of a lost conversation when %s", async (_road, remove, options) => {
    const t = await conversation({ ...options, storeAnswers: false });
    await lostConversationIn(t, true);
    await remove(t);
    for (let pass = 0; pass < 3; pass++) await t.clean();
    expect(t.store.sent()).not.toContain(REMOVED);
    expect(await t.lease()).toMatchObject({ status: "released", cleanupStatus: "success", metadata: { remoteExecutionTermination: { state: "stopped" }, lastCopyOfLostConversation: true } });
    // Nothing asks for it again and again.
    const asked = t.calls.length;
    await t.clean();
    expect(t.calls).toHaveLength(asked);
    await t.runtime.destroyReusableSandboxLeases({ companyId: t.companyId, issueId: t.issueId });
    for (let pass = 0; pass < 2; pass++) await t.clean();
    expect(t.store.sent()).not.toContain(REMOVED);
  }, 60_000);

  it("removes a sandbox with the last copy of a lost conversation when somebody deletes its environment and agrees to lose what is only there", async () => {
    const t = await conversation({ storeAnswers: false });
    await lostConversationIn(t, true);
    await roads.find(([road]) => road === DELETED)![1](t);
    expect(t.store.sent()).toEqual([REMOVED]);
  });

  it.each(roads.slice(0, 2))("removes a sandbox in which the lost conversation never was, when %s", async (_road, remove, options) => {
    const t = await conversation({ ...options, storeAnswers: false });
    await lostConversationIn(t, false);
    await remove(t);
    expect(t.store.sent()).toEqual([REMOVED]);
  });

  it("keeps the sandbox when the question for a lost conversation gets no answer", async () => {
    const t = await conversation({ storeAnswers: false }), lease = (await environmentService(t.db).getLeaseById(t.leaseId))!;
    const busy = new Proxy(t.db, { get: (db, key) => key === "execute" ? async () => { throw new Error("canceling statement due to lock timeout"); } : Reflect.get(db, key) });
    expect(await savesOpenedBeforeRemoval(busy, lease, "test")).toBe("keep");
    expect(await savesOpenedBeforeRemoval(t.db, lease, "test")).toBe("go");
  });

  const REPORTS: HomeLeftOut = [{ path: "reports/2026", again: false }];
  /** The time for which a sandbox is kept for such folders is over. */
  const timeIsOver = (t: Conversation) => t.db.update(environmentLeases).set({ metadata: sql`jsonb_set(${environmentLeases.metadata}, '{nativeHomeLeftOut,until}', '"2026-01-01T00:00:00.000Z"')` })
    .where(eq(environmentLeases.id, t.leaseId));

  // The reading takes seconds or minutes, and a home over the limit is saved without some of its folders. They are only in the sandbox then.
  it.each(roads)("keeps the sandbox when a save that comes in meanwhile leaves out a folder of the home, when %s", async (_road, remove, options) => {
    const t = await conversation(options);
    let saved = false;
    t.store.beforeGet = async () => { if (!saved) { saved = true; await t.save(REPORTS); } };
    await remove(t);
    expect(saved).toBe(true);
    expect(await homeLeftOutHeld(t.db, { id: t.leaseId })).toBe(true);
    await t.clean();
    expect(t.store.sent()).not.toContain(REMOVED);
    expect(t.calls).not.toContain("environmentDestroyLease");
    expect((await t.lease()).metadata).toMatchObject({ nativeHomeLeftOut: { paths: REPORTS }, [ORPHANED_SANDBOX_RECOVERY_KEY]: { homeLeftOut: true } });
  }, 60_000);

  it("discards such a sandbox when its environment is deleted once more", async () => {
    const t = await conversation(), discard = () => t.runtime.destroyReusableSandboxLeasesForEnvironment({ environmentId: t.environmentId, consentedBy: "somebody" });
    t.store.beforeGet = async () => { t.store.beforeGet = null; await t.save(REPORTS); };
    await discard();
    await t.clean();
    expect(t.store.sent()).not.toContain(REMOVED);
    await discard();
    expect(t.store.sent()).toContain(REMOVED);
  });

  it("removes a sandbox when the save that left a folder of its home out is old enough", async () => {
    const t = await conversation();
    await t.save(REPORTS);
    await timeIsOver(t);
    t.store.sent();
    await t.runtime.destroyReusableSandboxLeases({ companyId: t.companyId, issueId: t.issueId });
    expect(t.store.sent()).toEqual(["GET", REMOVED]);
  });

  it("removes a sandbox after the read when this login may not ask for a version of an object", async () => {
    const t = await conversation();
    t.store.refuses = request => request.includes("version"); // As with s3:GetObject alone.
    await t.runtime.destroyReusableSandboxLeases({ companyId: t.companyId, issueId: t.issueId });
    expect(t.store.sent()).toEqual(["GET", REMOVED]);
    expect(await t.lease()).toMatchObject({ status: "expired", cleanupStatus: "success" });
  });

  it("asks fast however many saves the company has", async () => {
    const t = await conversation();
    // 20,000 other conversations, and 50 leases of this sandbox. Blocks don't depend on the machine.
    await t.db.execute(sql`insert into native_harness_backups (company_id, issue_id, run_id, scope_digest, manifest_sha256, status, reference)
      select ${t.companyId}::uuid, gen_random_uuid(), gen_random_uuid(), md5(n::text) || md5(n::text), md5(n::text), 'current', '{"storeCheck": {}}'::jsonb from generate_series(1, 20000) n`);
    const { id: _id, ...held } = await t.lease();
    await t.db.insert(environmentLeases).values(Array.from({ length: 50 }, () => ({ ...held, id: randomUUID(), status: "expired" })));
    await t.db.execute(sql`analyze native_harness_backups`);
    const start = performance.now();
    const found = await unopenedSavesOfSandbox(t.db, { companyId: t.companyId, provider, providerLeaseId: t.sandbox });
    console.log(`20,000 saves, 51 leases: ${Math.round(performance.now() - start)} ms`);
    expect(found).toHaveLength(1);
    const plan = JSON.stringify(await t.db.execute(sql`explain (analyze, format json) ${unopenedSavesOfSandboxQuery({ companyId: t.companyId, provider, providerLeaseId: t.sandbox })}`));
    // The leases are read once, not once for each save.
    expect(Math.max(...[...plan.matchAll(/"Actual Loops":(\d+)/g)].map(([, loops]) => Number(loops)))).toBeLessThan(100);
  });

  it("reads a save that comes in while the last one is read", async () => {
    const t = await conversation();
    let saved = false;
    t.store.beforeGet = async () => { if (!saved) { saved = true; await t.save(); } };
    await t.runtime.destroyReusableSandboxLeases({ companyId: t.companyId, issueId: t.issueId });
    expect(t.store.sent().filter(request => !request.includes("sum"))).toEqual(["GET", "GET", REMOVED]);
  });

  it("does not remove a sandbox that a new run took while its save was read", async () => {
    const t = await conversation(), next = randomUUID();
    t.store.beforeGet = async () => {
      t.store.beforeGet = null;
      const { id: _id, ...held } = await t.lease();
      await t.db.insert(heartbeatRuns).values({ id: next, companyId: t.companyId, agentId: t.agentId, issueId: t.issueId, nativeIssueId: t.issueId,
        invocationSource: "automation", runtimeMode: "native", status: "running", startedAt: new Date(), contextSnapshot: { issueId: t.issueId } });
      await t.db.insert(environmentLeases).values({ ...held, id: randomUUID(), heartbeatRunId: next, status: "active", metadata: {} });
    };
    await t.runtime.releaseRunLeases(t.runId, "expired");
    expect(t.store.sent()).toEqual(["GET"]);
  });

  it("writes only the code word of a store's error into the log", () => {
    const named = (name: unknown) => errorWord(Object.assign(new Error("https://store.invalid/a-key"), { name }));
    expect(["AccessDenied", "NoSuchKey", "a key: company/save.pchn", "", undefined].map(named)).toEqual(["AccessDenied", "NoSuchKey", "unknown", "unknown", "unknown"]);
  });

  it("does not fetch the save when a reusable sandbox only goes to sleep", async () => {
    const t = await conversation();
    await t.runtime.releaseRunLeases(t.runId, "released");
    expect(t.calls).toEqual(["environmentReleaseLease"]);
    expect(t.store.sent()).toEqual([]);
  });
});
