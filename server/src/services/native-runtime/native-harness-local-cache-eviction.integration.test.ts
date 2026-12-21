// test-budget:allow-standalone-db: isolate local-cache eviction fixtures from other suites' backup rows and session scopes.
import { createHash, randomBytes, randomUUID } from "node:crypto";
import { existsSync } from "node:fs";
import { chmod, mkdir, readFile, writeFile } from "node:fs/promises";
import { join } from "node:path";
import { and, eq } from "drizzle-orm";
import {
  environmentLeases,
  heartbeatRuns,
  issues,
  nativeHarnessBackups,
  nativeRunFinalizations,
  nativeRunnerCheckpoints,
} from "@paperclipai/db";
import { afterEach, expect, it, vi } from "vitest";
import { describeEmbeddedPostgres, nativeRestartFixture } from "../../__tests__/helpers/native-restart.js";
import { createLocalDiskStorageProvider } from "../../storage/local-disk-provider.js";
import { createStorageService } from "../../storage/service.js";
import {
  nativeHarnessBackupOwner,
  persistNativeHarnessBackup,
  restoreDurableNativeHarnessBackup,
  verifyDurableNativeHarnessBackup,
} from "./native-harness-backup-storage.js";
import {
  evictNativeHarnessLocalCache,
  refuseNativeHarnessCustodyProof,
} from "./native-harness-local-cache-eviction.js";
import { withNativeHarnessScopeFence } from "./native-harness-scope-fence.js";
import { buildNativeHarnessBackupManifest } from "./native-session-executor.js";
import { savedPiHistory } from "./native-harness-session-export.js";
import { removeNativeHarnessBackup } from "./native-harness-backup-cleanup.js";

describeEmbeddedPostgres("native harness local cache eviction", () => {
  const environment = nativeRestartFixture();
  const ownedPaths: string[] = [];
  afterEach(async () => {
    for (const path of ownedPaths.splice(0)) await removeNativeHarnessBackup(path);
    vi.unstubAllEnvs();
  });

  function deferred() {
    let resolve!: () => void;
    const promise = new Promise<void>(done => { resolve = done; });
    return { promise, resolve };
  }

  type FixtureOptions = {
    layout?: "stock" | "pi_history_v1";
    historySeal?: { sealedEnd: number | string; sha256: string } | null;
  };

  async function fixture(options: FixtureOptions = {}) {
    vi.stubEnv("PAPERCLIP_SECRETS_MASTER_KEY", randomBytes(32).toString("hex"));
    const seeded = await environment.seedRun(randomUUID());
    const { db, runId, issueId } = seeded;
    const { runtimeRoot, companyId, agentId, successor } = environment.current;
    await db.update(nativeRunFinalizations).set({
      controllerBootId: successor.bootId,
      controllerGeneration: 1,
      leaseOwner: "backup-writer",
      leaseExpiresAt: new Date(Date.now() + 120_000),
    }).where(eq(nativeRunFinalizations.runId, runId));
    const normalizedSessionId = randomUUID();
    const providerSessionId = randomUUID();
    const runnerInstanceId = randomUUID();
    const leaseId = randomUUID();
    const scopeDigest = createHash("sha256").update(randomUUID()).digest("hex");
    const stateBase = join(runtimeRoot, `eviction-sessions-${randomUUID()}`);
    const objectRoot = join(runtimeRoot, `objects-${randomUUID()}`);
    ownedPaths.push(stateBase, objectRoot);
    const scopeRoot = join(stateBase, scopeDigest);
    const backupRoot = join(scopeRoot, "failover-backups");
    const currentRoot = join(backupRoot, "current");
    const piRelative = join("runner", "pi-sessions", createHash("sha256").update(normalizedSessionId).digest("hex"));
    await mkdir(join(currentRoot, piRelative), { recursive: true });
    await mkdir(join(currentRoot, "runner"), { recursive: true });
    const history = [
      JSON.stringify({ type: "session", id: providerSessionId }),
      JSON.stringify({ type: "message", role: "user", content: "sealed trace bytes", timestamp: new Date().toISOString() }),
      JSON.stringify({ type: "message", role: "assistant", content: "same session continuation", timestamp: new Date().toISOString() }),
    ].join("\n") + "\n";
    const piHistory = options.layout === "pi_history_v1";
    if (piHistory) {
      await writeFile(join(currentRoot, piRelative, "identity.json"), JSON.stringify({
        layout: "pi_history_v1",
        sessionId: providerSessionId,
        ...(options.historySeal === undefined ? {} : { historySeal: options.historySeal }),
      }), { mode: 0o600 });
    } else {
      await writeFile(join(currentRoot, piRelative, "session.jsonl"), history, { mode: 0o600 });
      await writeFile(join(currentRoot, piRelative, "trace.log"), "local trace bytes that custody must cover\n", { mode: 0o600 });
    }
    await writeFile(join(currentRoot, "runner", "runner-state.json"), JSON.stringify({
      schema: "paperclip.runner.durable.state.v1",
      runId,
      lifecycle: "suspended",
      runnerInstanceId,
      normalizedSessionId,
      environmentLeaseId: leaseId,
    }), { mode: 0o600 });

    const execution = {
      provider: { kind: "pi_rpc" },
      binding: { companyId, issueId, runId, agentId, executionWorkspaceId: randomUUID() },
      workspace: { cwd: "/workspace", repoUrl: null, repoRef: null, branchName: null },
      session: {
        normalizedSessionId,
        driverKind: "pi_rpc",
        protocolVersion: 1,
        lifecyclePolicy: { mode: "per_turn", idleTimeoutMs: null },
      },
    } as never;
    const providerLeaseId = randomUUID();
    const manifest = buildNativeHarnessBackupManifest({
      backupRoot: currentRoot,
      execution,
      runnerInstanceId,
      providerSessionIdentity: { providerSessionId },
      sourceProviderLeaseId: providerLeaseId,
      completedAt: new Date(Date.now() - 60_000).toISOString(),
    });
    await writeFile(join(currentRoot, "manifest.json"), JSON.stringify(manifest), { mode: 0o600 });
    await chmod(join(currentRoot, piRelative), 0o500);

    await db.update(heartbeatRuns).set({ nativeSessionId: normalizedSessionId, runnerInstanceId })
      .where(eq(heartbeatRuns.id, runId));
    const owner = await nativeHarnessBackupOwner(db, { companyId, issueId, runId, bootId: successor.bootId });
    const storage = createStorageService(createLocalDiskStorageProvider(objectRoot));
    await persistNativeHarnessBackup({ db, owner, storage, root: currentRoot, scopeDigest });

    const closedAt = new Date(Date.now() - 30_000);
    await db.update(heartbeatRuns).set({ status: "succeeded", finishedAt: closedAt }).where(eq(heartbeatRuns.id, runId));
    await db.update(nativeRunFinalizations).set({
      phase: "committed",
      leaseOwner: null,
      leaseExpiresAt: null,
      recoveryState: null,
      nextAttemptAt: null,
    }).where(eq(nativeRunFinalizations.runId, runId));
    await db.update(issues).set({
      status: "done",
      executionRunId: null,
      checkoutRunId: null,
      completedAt: closedAt,
    }).where(eq(issues.id, issueId));
    await db.insert(environmentLeases).values({
      id: leaseId,
      companyId,
      heartbeatRunId: runId,
      issueId,
      provider: "daytona",
      providerLeaseId,
      status: "released",
      cleanupStatus: "success",
      releasedAt: closedAt,
      metadata: { nativeHarnessBackup: { sessionScopeSha256: scopeDigest, normalizedSessionId } },
    });
    await mkdir(join(scopeRoot, "control-plane"), { recursive: true });
    await writeFile(join(scopeRoot, "control-plane", "control-plane-state.json"), JSON.stringify({
      schema: "paperclip.runner.durable.control-plane-state.v2",
      identity: { runId, normalizedSessionId, runnerInstanceId, environmentLeaseId: leaseId },
      ackedSourceSeq: 1,
      commands: [],
    }), { mode: 0o600 });
    await db.insert(nativeRunnerCheckpoints).values({
      companyId,
      runId,
      issueId,
      part: "header",
      material: { schema: "paperclip.runner.controller-checkpoint.v2", retained: true },
    });
    return {
      ...seeded,
      companyId,
      agentId,
      stateBase,
      scopeDigest,
      scopeRoot,
      backupRoot,
      currentRoot,
      storage,
      leaseId,
      normalizedSessionId,
      providerSessionId,
      runnerInstanceId,
      history,
      manifest,
    };
  }

  async function expectKept(
    f: Awaited<ReturnType<typeof fixture>>,
    custodyProof: ((input: unknown) => Promise<boolean>) | null = async () => true,
  ) {
    const result = await evictNativeHarnessLocalCache({
      db: f.db,
      storage: f.storage,
      companyId: f.companyId,
      scopeDigest: f.scopeDigest,
      stateBase: f.stateBase,
      ...(custodyProof === null ? {} : { custodyProof: custodyProof as never }),
    });
    expect(result.evicted).toBe(false);
    expect(result.bytesFreed).toBe(0);
    expect(existsSync(f.scopeRoot)).toBe(true);
    expect(existsSync(join(f.currentRoot, "manifest.json"))).toBe(true);
    return result;
  }

  it("evicts only the failover-backup slots after settlement and cold open rehydrates the same Pi session", async () => {
    const f = await fixture();
    const before = await f.db.select().from(nativeHarnessBackups)
      .where(and(eq(nativeHarnessBackups.companyId, f.companyId), eq(nativeHarnessBackups.scopeDigest, f.scopeDigest)));
    const previousRoot = join(f.backupRoot, "previous");
    await mkdir(previousRoot, { recursive: true });
    await writeFile(join(previousRoot, "old-previous.txt"), "previous slot bytes\n", { mode: 0o600 });
    const warmRoot = join(f.backupRoot, "warm");
    await mkdir(join(warmRoot, "current"), { recursive: true });
    await writeFile(join(warmRoot, "current", "manifest.json"), JSON.stringify(f.manifest), { mode: 0o600 });
    const controlPlaneState = join(f.scopeRoot, "control-plane", "control-plane-state.json");
    const localPiPath = join(f.currentRoot, "runner", "pi-sessions",
      createHash("sha256").update(f.normalizedSessionId).digest("hex"), "session.jsonl");
    const proof = vi.fn(async (input: {
      manifestSha256: string;
      root: string;
      localPiFile: { path: string; bytes: number; sha256: string; headerId: string };
    }) => {
      expect(input.manifestSha256).toBe(`sha256:${createHash("sha256").update(JSON.stringify(f.manifest)).digest("hex")}`);
      expect(existsSync(input.root)).toBe(true);
      expect(input.localPiFile).toEqual({
        path: localPiPath,
        bytes: Buffer.byteLength(f.history),
        sha256: createHash("sha256").update(f.history).digest("hex"),
        headerId: f.providerSessionId,
      });
      return true;
    });
    const result = await evictNativeHarnessLocalCache({
      db: f.db,
      storage: f.storage,
      companyId: f.companyId,
      scopeDigest: f.scopeDigest,
      stateBase: f.stateBase,
      custodyProof: proof,
    });
    console.log(`native harness local cache eviction freed ${result.bytesFreed} bytes for scope ${f.scopeDigest}`);
    expect(result).toMatchObject({ evicted: true, reason: "evicted", bytesFreed: expect.any(Number) });
    expect(result.bytesFreed).toBeGreaterThan(0);
    expect(proof).toHaveBeenCalledTimes(1);
    expect(existsSync(f.scopeRoot)).toBe(true);
    expect(existsSync(controlPlaneState)).toBe(true);
    for (const slot of ["current", "previous", "warm"]) {
      expect(existsSync(join(f.backupRoot, slot))).toBe(false);
    }

    expect(await f.db.select().from(nativeHarnessBackups).where(and(
      eq(nativeHarnessBackups.companyId, f.companyId), eq(nativeHarnessBackups.scopeDigest, f.scopeDigest),
    ))).toEqual(before);
    expect(await f.db.select().from(nativeRunFinalizations).where(eq(nativeRunFinalizations.runId, f.runId))).toHaveLength(1);
    expect(await f.db.select().from(nativeRunnerCheckpoints).where(eq(nativeRunnerCheckpoints.runId, f.runId))).toHaveLength(1);
    expect(await f.db.select().from(environmentLeases).where(eq(environmentLeases.id, f.leaseId))).toHaveLength(1);
    expect(await verifyDurableNativeHarnessBackup({
      db: f.db,
      storage: f.storage,
      companyId: f.companyId,
      scopeDigest: f.scopeDigest,
      manifestSha256: before[0].manifestSha256,
      backupId: before[0].id,
    })).toBe(true);

    expect(await restoreDurableNativeHarnessBackup({
      db: f.db,
      storage: f.storage,
      companyId: f.companyId,
      scopeDigest: f.scopeDigest,
      backupRoot: f.backupRoot,
    })).toBe(true);
    const restoredManifest = JSON.parse(await readFile(join(f.currentRoot, "manifest.json"), "utf8"));
    expect(restoredManifest).toMatchObject({
      normalizedSessionId: f.normalizedSessionId,
      providerSessionIdentity: { providerSessionId: f.providerSessionId },
      completedAt: f.manifest.completedAt,
    });
    const restoredHistory = await savedPiHistory({
      root: f.currentRoot,
      normalizedSessionId: f.normalizedSessionId,
      providerSessionId: f.providerSessionId,
      signal: new AbortController().signal,
    });
    expect(restoredHistory).toEqual({
      bytes: Buffer.byteLength(f.history),
      sha256: createHash("sha256").update(f.history).digest("hex"),
    });
  });

  it("refuses a pi_history_v1 scope with pi_history_seal_required and never passes a local Pi file to custody", async () => {
    const f = await fixture({ layout: "pi_history_v1" });
    const proof = vi.fn(async (input: Record<string, unknown>) => !("localPiFile" in input));
    const result = await evictNativeHarnessLocalCache({
      db: f.db,
      storage: f.storage,
      companyId: f.companyId,
      scopeDigest: f.scopeDigest,
      stateBase: f.stateBase,
      custodyProof: proof as never,
    });
    expect(result).toMatchObject({ evicted: false, reason: "pi_history_seal_required", bytesFreed: 0 });
    expect(existsSync(f.scopeRoot)).toBe(true);
    expect(existsSync(join(f.currentRoot, "manifest.json"))).toBe(true);
    expect(proof).toHaveBeenCalledTimes(1);
    expect(proof.mock.calls[0][0]).toMatchObject({
      layout: "pi_history_v1",
      sessionId: f.providerSessionId,
      historySeal: null,
    });
    expect(proof.mock.calls[0][0]).not.toHaveProperty("localPiFile");
  });

  it("evicts a pi_history_v1 scope after the custody proof accepts the history seal", async () => {
    const historySeal = { sealedEnd: 2, sha256: createHash("sha256").update("sealed history").digest("hex") };
    const f = await fixture({ layout: "pi_history_v1", historySeal });
    const proof = vi.fn(async (input: Record<string, unknown>) => {
      expect(input).toMatchObject({
        layout: "pi_history_v1",
        sessionId: f.providerSessionId,
        historySeal,
      });
      expect(input).not.toHaveProperty("localPiFile");
      return true;
    });
    const result = await evictNativeHarnessLocalCache({
      db: f.db,
      storage: f.storage,
      companyId: f.companyId,
      scopeDigest: f.scopeDigest,
      stateBase: f.stateBase,
      custodyProof: proof as never,
    });
    expect(result).toMatchObject({ evicted: true, reason: "evicted" });
    expect(result.bytesFreed).toBeGreaterThan(0);
    expect(proof).toHaveBeenCalledTimes(1);
    expect(existsSync(f.scopeRoot)).toBe(true);
    expect(existsSync(join(f.scopeRoot, "control-plane", "control-plane-state.json"))).toBe(true);
    expect(existsSync(f.currentRoot)).toBe(false);
  });

  it("keeps a pi_history_v1 scope when the production custody stub refuses its history seal", async () => {
    const historySeal = { sealedEnd: 2, sha256: createHash("sha256").update("sealed history").digest("hex") };
    const f = await fixture({ layout: "pi_history_v1", historySeal });
    const result = await expectKept(f, null);
    expect(result.reason).toBe("pi_history_seal_required");
  });

  it("refuses with the custody proof stub while history is unsealed", async () => {
    const f = await fixture();
    expect(await refuseNativeHarnessCustodyProof({} as never)).toBe(false);
    const result = await expectKept(f, null);
    expect(result.reason).toBe("custody_not_sealed");
    const explicitRefusal = await expectKept(f, async () => false);
    expect(explicitRefusal.reason).toBe("custody_not_sealed");
  });

  it("keeps the copy when only a superseded remote copy exists", async () => {
    const f = await fixture();
    await f.db.update(nativeHarnessBackups).set({ status: "superseded" }).where(and(
      eq(nativeHarnessBackups.companyId, f.companyId), eq(nativeHarnessBackups.scopeDigest, f.scopeDigest),
    ));
    expect((await expectKept(f)).reason).toBe("remote_current_missing");
  });

  it("keeps the copy when the current remote object fails verification", async () => {
    const f = await fixture();
    const [row] = await f.db.select().from(nativeHarnessBackups).where(and(
      eq(nativeHarnessBackups.companyId, f.companyId), eq(nativeHarnessBackups.scopeDigest, f.scopeDigest),
    ));
    await f.storage.deleteObject(f.companyId, row.reference.objectKey as string);
    await f.storage.putFile({
      companyId: f.companyId,
      namespace: "native-harness-backups",
      objectKey: row.reference.objectKey as string,
      originalFilename: null,
      contentType: "application/octet-stream",
      body: Buffer.from("corrupted remote copy"),
    });
    expect((await expectKept(f)).reason).toBe("remote_verify_failed");
  });

  it.each(["active", "retained", "pending_cleanup"] as const)("keeps the copy for a %s lease", async status => {
    const f = await fixture();
    await f.db.update(environmentLeases).set({ status }).where(eq(environmentLeases.id, f.leaseId));
    expect((await expectKept(f)).reason).toBe("live_lease");
  });

  it("keeps the copy when a private warm copy is newer than the verified current", async () => {
    const f = await fixture();
    const warmRoot = join(f.scopeRoot, "failover-backups", "warm", "current");
    await mkdir(warmRoot, { recursive: true });
    await writeFile(join(warmRoot, "manifest.json"), JSON.stringify({
      ...f.manifest,
      completedAt: new Date(Date.now() + 60_000).toISOString(),
    }), { mode: 0o600 });
    expect((await expectKept(f)).reason).toBe("warm_newer_than_current");
  });

  it("evicts an equally recent private warm copy once the verified current makes it redundant", async () => {
    const f = await fixture();
    const warmRoot = join(f.scopeRoot, "failover-backups", "warm", "current");
    await mkdir(warmRoot, { recursive: true });
    await writeFile(join(warmRoot, "manifest.json"), JSON.stringify(f.manifest), { mode: 0o600 });
    const result = await evictNativeHarnessLocalCache({
      db: f.db,
      storage: f.storage,
      companyId: f.companyId,
      scopeDigest: f.scopeDigest,
      stateBase: f.stateBase,
      custodyProof: async () => true,
    });
    expect(result).toMatchObject({ evicted: true, reason: "evicted" });
    expect(existsSync(f.scopeRoot)).toBe(true);
    expect(existsSync(join(f.scopeRoot, "control-plane", "control-plane-state.json"))).toBe(true);
    expect(existsSync(join(f.scopeRoot, "failover-backups", "current"))).toBe(false);
    expect(existsSync(join(f.scopeRoot, "failover-backups", "warm"))).toBe(false);
  });

  it.each([
    ["continuity-breaks", "continuity_breaks_present"],
    ["quarantine", "quarantine_present"],
  ] as const)("refuses and keeps a scope holding %s", async (entry, reason) => {
    const f = await fixture();
    const oldConversation = join(f.scopeRoot, entry, "server-only-old-conversation", "session.jsonl");
    await mkdir(join(f.scopeRoot, entry, "server-only-old-conversation"), { recursive: true });
    await writeFile(oldConversation, JSON.stringify({ type: "session", id: f.providerSessionId }) + "\n", { mode: 0o600 });
    const result = await evictNativeHarnessLocalCache({
      db: f.db,
      storage: f.storage,
      companyId: f.companyId,
      scopeDigest: f.scopeDigest,
      stateBase: f.stateBase,
      custodyProof: async () => true,
    });
    expect({
      evicted: result.evicted,
      reason: result.reason,
      bytesFreed: result.bytesFreed,
      scopeRootExists: existsSync(f.scopeRoot),
      oldConversationExists: existsSync(oldConversation),
      currentSlotExists: existsSync(f.currentRoot),
    }).toEqual({
      evicted: false,
      reason,
      bytesFreed: 0,
      scopeRootExists: true,
      oldConversationExists: true,
      currentSlotExists: true,
    });
  });

  it.each(["codex-home", "opencode", "acpx", "cursor-cloud"] as const)(
    "refuses and keeps a scope holding the %s non-Pi provider home",
    async home => {
      const f = await fixture();
      const providerState = join(f.scopeRoot, home, "provider-state.json");
      await mkdir(join(f.scopeRoot, home), { recursive: true });
      await writeFile(providerState, JSON.stringify({ kind: home }) + "\n", { mode: 0o600 });
      const result = await evictNativeHarnessLocalCache({
        db: f.db,
        storage: f.storage,
        companyId: f.companyId,
        scopeDigest: f.scopeDigest,
        stateBase: f.stateBase,
        custodyProof: async () => true,
      });
      expect({
        evicted: result.evicted,
        reason: result.reason,
        bytesFreed: result.bytesFreed,
        scopeRootExists: existsSync(f.scopeRoot),
        providerStateExists: existsSync(providerState),
        currentSlotExists: existsSync(f.currentRoot),
      }).toEqual({
        evicted: false,
        reason: "non_pi_provider_home_present",
        bytesFreed: 0,
        scopeRootExists: true,
        providerStateExists: true,
        currentSlotExists: true,
      });
    },
  );

  it("keeps the copy when the local owner is unknown", async () => {
    const f = await fixture();
    const identityPath = join(f.scopeRoot, "control-plane", "control-plane-state.json");
    const state = JSON.parse(await readFile(identityPath, "utf8"));
    state.identity.runId = randomUUID();
    await writeFile(identityPath, JSON.stringify(state), { mode: 0o600 });
    expect((await expectKept(f)).reason).toBe("owner_unknown");
  });

  it("waits for the exclusive scope fence shared with publication and restore", async () => {
    const f = await fixture();
    const entered = deferred();
    const release = deferred();
    const holding = withNativeHarnessScopeFence(f.db, { companyId: f.companyId, scopeDigest: f.scopeDigest }, async () => {
      entered.resolve();
      await release.promise;
    });
    await entered.promise;
    let settled = false;
    const eviction = evictNativeHarnessLocalCache({
      db: f.db,
      storage: f.storage,
      companyId: f.companyId,
      scopeDigest: f.scopeDigest,
      stateBase: f.stateBase,
      custodyProof: async () => true,
    }).then(result => { settled = true; return result; });
    await new Promise(resolveWait => setTimeout(resolveWait, 100));
    expect(settled).toBe(false);
    expect(existsSync(f.scopeRoot)).toBe(true);
    release.resolve();
    await holding;
    expect(await eviction).toMatchObject({ evicted: true, reason: "evicted" });
    expect(existsSync(f.scopeRoot)).toBe(true);
    expect(existsSync(join(f.scopeRoot, "control-plane", "control-plane-state.json"))).toBe(true);
    expect(existsSync(f.currentRoot)).toBe(false);
  });
});
