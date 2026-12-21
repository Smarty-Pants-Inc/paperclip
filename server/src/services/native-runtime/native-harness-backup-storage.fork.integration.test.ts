// test-budget:allow-standalone-db: fork-only companion to the upstream native-harness-backup-storage
// suite; the upstream file must stay byte-identical, so the seven retirement-refusal cases live here.
import { createHash, randomUUID } from "node:crypto";
import { chmod, mkdir, readFile, writeFile } from "node:fs/promises";
import { join } from "node:path";
import { and, eq } from "drizzle-orm";
import { agentTaskSessions, environmentLeases, heartbeatRuns, issues, nativeHarnessBackups, nativeRunFinalizations,
  nativeProviderArtifacts, nativeProviderArtifactReferences, nativeRunnerCheckpoints } from "@paperclipai/db";
import { afterEach, expect, it, vi } from "vitest";
import { describeEmbeddedPostgres, nativeRestartFixture } from "../../__tests__/helpers/native-restart.js";
import { createLocalDiskStorageProvider } from "../../storage/local-disk-provider.js";
import { createStorageService } from "../../storage/service.js";
import { nativeHarnessBackupOwner, persistNativeHarnessBackup, restoreDurableNativeHarnessBackup,
  verifyDurableNativeHarnessBackup, deleteRetiredNativeHarnessBackup } from "./native-harness-backup-storage.js";
import { removeNativeHarnessBackup } from "./native-harness-backup-cleanup.js";
import { nativeHarnessBackupExpirationService } from "./native-harness-backup-expiration.js";
import { DurablePrpControlPlane, captureLegacyDurablePrpCheckpoint } from "../../vendor/paperclip-runner/index.js";
import { loadNativeRunnerCheckpoint, nativeRunnerCheckpointWriter } from "./native-runner-checkpoint.js";
import { restoreNativeProviderArtifacts } from "./native-provider-artifacts.js";
import { canonicalProviderPackJson } from "./remote-provider-pack-verification.js";

describeEmbeddedPostgres("durable native provider backups (fork)", () => {
  const environment = nativeRestartFixture();
  const ownedHomes: string[] = [];
  afterEach(async () => {
    for (const home of ownedHomes.splice(0)) await removeNativeHarnessBackup(home);
    vi.unstubAllEnvs();
  });
  async function fixture(provider = "codex") {
    vi.stubEnv("PAPERCLIP_SECRETS_MASTER_KEY", "51".repeat(32));
    const f = await environment.seedRun(randomUUID());
    const { companyId, runtimeRoot, successor } = environment.current;
    await f.db.update(nativeRunFinalizations).set({ controllerBootId: successor.bootId, controllerGeneration: 1,
      leaseOwner: "backup-writer", leaseExpiresAt: new Date(Date.now() + 120_000) }).where(eq(nativeRunFinalizations.runId, f.runId));
    const owner = await nativeHarnessBackupOwner(f.db, { companyId, issueId: f.issueId, runId: f.runId, bootId: successor.bootId });
    const home = join(runtimeRoot, randomUUID()), root = join(home, "failover-backups", "current");
    ownedHomes.push(home);
    await mkdir(join(root, provider, "sessions"), { recursive: true });
    await mkdir(join(root, "runner"));
    const identity = { normalizedSessionId: randomUUID(), providerSessionId: randomUUID(), provider };
    await writeFile(join(root, provider, "sessions", "history.json"), JSON.stringify(identity), { mode: 0o600 });
    await writeFile(join(root, "runner", "runner-state.json"), JSON.stringify({ runId: f.runId, lifecycle: "suspended" }), { mode: 0o600 });
    const manifest = JSON.stringify({ schema: "paperclip.native-harness-backup.v1", ...identity, directories: [provider, "runner"] });
    await writeFile(join(root, "manifest.json"), manifest, { mode: 0o600 });
    await chmod(join(root, provider, "sessions"), 0o500);
    const sessionScopeId = randomUUID(), scopeDigest = createHash("sha256").update(sessionScopeId).digest("hex");
    const storage = createStorageService(createLocalDiskStorageProvider(join(runtimeRoot, "durable-objects")));
    return { ...f, home, root, companyId, owner, scopeDigest, sessionScopeId, storage, identity,
      manifestSha256: `sha256:${createHash("sha256").update(manifest).digest("hex")}` };
  }
  async function objectBytes(storage: Awaited<ReturnType<typeof fixture>>["storage"], companyId: string, objectKey: string) {
    const object = await storage.getObject(companyId, objectKey);
    const parts: Buffer[] = []; for await (const part of object.stream) parts.push(part);
    return Buffer.concat(parts);
  }

  async function artifactFixture(artifactVersion = randomUUID()) {
    const f = await fixture("opencode");
    const sourceRoot = join(f.home, "qualified-provider-pack");
    await mkdir(sourceRoot);
    const original = { nodeCommand: "qualified Node executable", opencodeExecutable: "qualified OpenCode executable",
      opencodeProxy: `qualified original proxy bytes ${artifactVersion}` };
    const artifacts = Object.fromEntries(await Promise.all(Object.entries(original).map(async ([name, bytes]) => {
      await writeFile(join(sourceRoot, name), bytes, { mode: 0o500 });
      return [name, { path: name, sha256: `sha256:${createHash("sha256").update(bytes).digest("hex")}` }];
    })));
    const payload = { runnerSourceRevision: "a".repeat(40), target: { platform: "linux", architecture: "x64" },
      pins: { opencode: "1.18.34" }, artifacts: { ...artifacts, opencodeCommand: artifacts.opencodeExecutable } };
    const manifest = { schema: "paperclip-runner/remote-provider-pack/v1", payload,
      digest: `sha256:${createHash("sha256").update(canonicalProviderPackJson(payload)).digest("hex")}` };
    const launchRoot = `/home/daytona/.paperclip-runtime/paperclip-runner/provider-artifacts/${manifest.digest.slice(7)}`;
    await f.db.update(heartbeatRuns).set({ nativeSessionId: f.identity.normalizedSessionId, driverKind: "opencode_server",
      runnerProfileJson: { ...f.preparedProfile, nativeProviderPackAdmissionState: {
        schema: "paperclip.native-provider-pack-admission-state.v1", state: "verified", admissionEpoch: randomUUID() },
      nativeProviderPackAdmission: { schema: "paperclip.native-provider-pack-admission.v1", stage: "session_admitted",
        authority: "core_verified_selection", companyId: f.companyId, agentId: environment.current.agentId,
        runId: f.runId, sessionId: f.identity.normalizedSessionId, runnerInstanceId: "artifact-fixture-runner",
        runnerEnvironmentLeaseId: "artifact-fixture-lease", providerPackDigest: manifest.digest,
        opencodeProxySha256: artifacts.opencodeProxy.sha256, sourceRevision: payload.runnerSourceRevision } },
    }).where(eq(heartbeatRuns.id, f.runId));
    return { ...f, original, manifest, launchRoot, providerArtifacts: { sourceRoot, manifest, launchRoot, accountUid: 1000 } };
  }

  async function settle(f: { db: Awaited<ReturnType<typeof fixture>>["db"]; runId: string; issueId: string }, closedAt = new Date()) {
    await f.db.update(heartbeatRuns).set({ status: "failed", finishedAt: closedAt }).where(eq(heartbeatRuns.id, f.runId));
    await f.db.update(nativeRunFinalizations).set({ phase: "terminal_failure", leaseOwner: null, leaseExpiresAt: null })
      .where(eq(nativeRunFinalizations.runId, f.runId));
    await f.db.update(issues).set({ status: "done", executionRunId: null, completedAt: closedAt }).where(eq(issues.id, f.issueId));
  }

  it("reuses a sequentially admitted closure and keeps retired backups and their provider artifact after checkpoints retire", async () => {
    const version = randomUUID(), first = await artifactFixture(version), other = await artifactFixture(version);
    const second = { ...other, storage: first.storage };
    const put = vi.spyOn(first.storage, "putFile");
    await persistNativeHarnessBackup(first); await persistNativeHarnessBackup(second);
    expect(put.mock.calls.filter(([input]) => input.namespace === "native-provider-artifacts")).toHaveLength(1);
    const [firstBackup] = await first.db.select().from(nativeHarnessBackups).where(eq(nativeHarnessBackups.scopeDigest, first.scopeDigest));
    const [secondBackup] = await first.db.select().from(nativeHarnessBackups).where(eq(nativeHarnessBackups.scopeDigest, second.scopeDigest));
    const artifactId = (firstBackup.reference.providerArtifacts as { artifactId: string }).artifactId;
    const [artifact] = await first.db.select().from(nativeProviderArtifacts).where(eq(nativeProviderArtifacts.id, artifactId));
    const stop = async (f: typeof first) => {
      await settle(f, new Date(Date.now() - 10 * 86_400_000));
      const leaseId = randomUUID(), providerLeaseId = randomUUID(), confirmedAt = new Date();
      await f.db.insert(environmentLeases).values({ id: leaseId, companyId: f.companyId, heartbeatRunId: f.runId,
        issueId: f.issueId, provider: "daytona", providerLeaseId, status: "expired", cleanupStatus: "success", releasedAt: confirmedAt,
        metadata: { remoteExecutionTermination: { schema: "paperclip.remote-termination.v1", companyId: f.companyId,
          runId: f.runId, leaseId, provider: "daytona", providerLeaseId, state: "destroyed", confirmedAt: confirmedAt.toISOString() } } });
    };
    await stop(first);
    await first.db.update(nativeHarnessBackups).set({ status: "retired" }).where(eq(nativeHarnessBackups.id, firstBackup.id));
    expect(await deleteRetiredNativeHarnessBackup(first.db, first.storage, firstBackup.id)).toBe(false);
    expect((await first.db.select().from(nativeHarnessBackups).where(eq(nativeHarnessBackups.id, firstBackup.id)))[0].status).toBe("retired");
    expect(await first.db.select().from(nativeProviderArtifacts).where(eq(nativeProviderArtifacts.id, artifact.id))).toHaveLength(1);
    expect((await objectBytes(first.storage, first.companyId, firstBackup.reference.objectKey as string)).length)
      .toBe(Number(firstBackup.reference.byteSize));
    const replacement = join(environment.current.runtimeRoot, randomUUID()); ownedHomes.push(replacement);
    expect(await restoreDurableNativeHarnessBackup({ ...second, backupRoot: replacement })).toBe(true);
    await stop(second);
    await second.db.update(nativeHarnessBackups).set({ status: "retired" }).where(eq(nativeHarnessBackups.id, secondBackup.id));
    expect(await deleteRetiredNativeHarnessBackup(second.db, second.storage, secondBackup.id)).toBe(false);
    expect((await first.db.select().from(nativeHarnessBackups).where(eq(nativeHarnessBackups.id, secondBackup.id)))[0].status).toBe("retired");
    expect(await first.db.select().from(nativeProviderArtifacts).where(eq(nativeProviderArtifacts.id, artifact.id))).toHaveLength(1);
    expect((await objectBytes(second.storage, second.companyId, secondBackup.reference.objectKey as string)).length)
      .toBe(Number(secondBackup.reference.byteSize));
    const runPins = await first.db.select().from(nativeProviderArtifactReferences).where(eq(nativeProviderArtifactReferences.artifactId, artifact.id));
    expect(runPins).toHaveLength(4);
    expect(runPins.filter(pin => pin.backupId === null)).toHaveLength(2);
    expect(runPins.filter(pin => pin.backupId !== null)).toHaveLength(2);
    await first.db.insert(nativeRunnerCheckpoints).values([first, second].map(f => ({ companyId: f.companyId,
      issueId: f.issueId, runId: f.runId, part: "header", material: { retained: "canonical checkpoint expiry fixture" } })));
    expect((await nativeHarnessBackupExpirationService(first.db, { storage: first.storage }).tickCheckpoints()).expiredCheckpoints).toBe(2);
    expect(await first.db.select().from(nativeProviderArtifacts).where(eq(nativeProviderArtifacts.id, artifact.id))).toHaveLength(1);
    const keptPins = await first.db.select().from(nativeProviderArtifactReferences).where(eq(nativeProviderArtifactReferences.artifactId, artifact.id));
    expect(keptPins).toHaveLength(2);
    expect(keptPins.map(pin => pin.backupId).sort()).toEqual([firstBackup.id, secondBackup.id].sort());
    expect((await objectBytes(first.storage, first.companyId, firstBackup.reference.objectKey as string)).length)
      .toBe(Number(firstBackup.reference.byteSize));
    expect((await objectBytes(second.storage, second.companyId, secondBackup.reference.objectKey as string)).length)
      .toBe(Number(secondBackup.reference.byteSize));
  });
  it("keeps a resumable run pin and the pending backup after its owner settles", async () => {
    const f = await artifactFixture(), put = f.storage.putFile.bind(f.storage);
    const interrupted = vi.spyOn(f.storage, "putFile").mockImplementation(async input => {
      const result = await put(input);
      if (input.namespace === "native-harness-backups") throw new Error("harness upload reply lost");
      return result;
    });
    await expect(persistNativeHarnessBackup(f)).rejects.toThrow("harness upload reply lost"); interrupted.mockRestore();
    const [pending] = await f.db.select().from(nativeHarnessBackups).where(eq(nativeHarnessBackups.scopeDigest, f.scopeDigest));
    expect(pending.status).toBe("pending");
    const receipt = pending.reference.providerArtifacts as NonNullable<Parameters<typeof restoreNativeProviderArtifacts>[0]["receipt"]>;
    const identity = { runnerInstanceId: f.native.runnerInstanceId, environmentLeaseId: f.native.environmentLeaseId,
      runId: f.runId, normalizedSessionId: f.identity.normalizedSessionId, turnId: f.native.turnId, itemId: f.native.itemId };
    const controller = new DurablePrpControlPlane({ stateDirectory: join(f.home, "resumable-controller"), identity,
      expectedRunnerVersion: "0.0.0", expectedRunnerDigest: "sha256:" + "1".repeat(64) });
    const checkpoint = captureLegacyDurablePrpCheckpoint(JSON.stringify(controller.store.state), {
      runId: f.runId, runnerInstanceId: identity.runnerInstanceId, normalizedSessionId: identity.normalizedSessionId },
      { version: "0.0.0", digest: "sha256:" + "1".repeat(64) });
    await nativeRunnerCheckpointWriter(f.db, { ...f.owner, leaseOwner: f.owner.leaseOwner! })(checkpoint);
    const old = new Date(Date.now() - 10 * 86_400_000); await settle(f, old);
    await f.db.update(nativeHarnessBackups).set({ createdAt: old, updatedAt: old }).where(eq(nativeHarnessBackups.id, pending.id));
    const leaseId = randomUUID(), providerLeaseId = randomUUID(), confirmedAt = new Date();
    await f.db.insert(environmentLeases).values({ id: leaseId, companyId: f.companyId, heartbeatRunId: f.runId,
      issueId: f.issueId, provider: "daytona", providerLeaseId, status: "expired", cleanupStatus: "success", releasedAt: confirmedAt,
      metadata: { remoteExecutionTermination: { schema: "paperclip.remote-termination.v1", companyId: f.companyId,
        runId: f.runId, leaseId, provider: "daytona", providerLeaseId, state: "destroyed", confirmedAt: confirmedAt.toISOString() } } });
    const [selected] = await f.db.insert(agentTaskSessions).values({ companyId: f.companyId, agentId: environment.current.agentId,
      adapterType: "paperclip_runner", taskKey: f.issueId, lastRunId: f.runId,
      sessionParamsJson: { sessionId: f.identity.normalizedSessionId } }).returning();
    const retention = nativeHarnessBackupExpirationService(f.db, { storage: f.storage });
    const first = await retention.tickCheckpoints();
    expect(first.expired).toBe(0); expect(first.expiredCheckpoints).toBe(0);
    expect(first.failed).toBe(0); expect(first.checked).toBeGreaterThanOrEqual(1);
    expect((await f.db.select().from(nativeHarnessBackups).where(eq(nativeHarnessBackups.id, pending.id)))[0].status).toBe("pending");
    const pins = await f.db.select().from(nativeProviderArtifactReferences).where(eq(nativeProviderArtifactReferences.runId, f.runId));
    expect(pins).toHaveLength(2);
    expect(pins.filter(pin => pin.backupId === null)).toMatchObject([{ artifactId: receipt.artifactId }]);
    expect(pins.filter(pin => pin.backupId === pending.id)).toMatchObject([{ artifactId: receipt.artifactId }]);
    expect((await loadNativeRunnerCheckpoint(f.db, { companyId: f.companyId, issueId: f.issueId, runId: f.runId }))?.recoveryEvidence.normalizedSessionId)
      .toBe(f.identity.normalizedSessionId);
    await removeNativeHarnessBackup(f.providerArtifacts.sourceRoot);
    const restored = join(environment.current.runtimeRoot, randomUUID()); ownedHomes.push(restored);
    await restoreNativeProviderArtifacts({ ...f, receipt, targetRoot: restored });
    expect(await readFile(join(restored, "opencodeProxy"), "utf8")).toBe(f.original.opencodeProxy);
    await f.db.delete(agentTaskSessions).where(eq(agentTaskSessions.id, selected.id));
    const second = await retention.tickCheckpoints();
    expect(second.expired).toBe(0); expect(second.expiredCheckpoints).toBe(1); expect(second.failed).toBe(0);
    expect((await f.db.select().from(nativeHarnessBackups).where(eq(nativeHarnessBackups.id, pending.id)))[0].status).toBe("pending");
    expect(await f.db.select().from(nativeProviderArtifacts).where(eq(nativeProviderArtifacts.id, receipt.artifactId))).toHaveLength(1);
    const remainingPins = await f.db.select().from(nativeProviderArtifactReferences).where(eq(nativeProviderArtifactReferences.runId, f.runId));
    expect(remainingPins).toHaveLength(1);
    expect(remainingPins[0].backupId).toBe(pending.id);
    expect((await objectBytes(f.storage, f.companyId, pending.reference.objectKey as string)).length)
      .toBe(Number(pending.reference.byteSize));
  });
  it("refuses publication after a pending upload was retired without demoting the current backup", async () => {
    const f = await fixture(); await persistNativeHarnessBackup(f);
    const [current] = await f.db.select().from(nativeHarnessBackups).where(eq(nativeHarnessBackups.scopeDigest, f.scopeDigest));
    const put = f.storage.putFile.bind(f.storage);
    f.storage.putFile = async input => {
      const result = await put(input);
      await f.db.update(nativeHarnessBackups).set({ status: "retired" }).where(and(eq(nativeHarnessBackups.scopeDigest, f.scopeDigest), eq(nativeHarnessBackups.status, "pending")));
      return result;
    };
    await expect(persistNativeHarnessBackup(f)).rejects.toThrow("native_harness_storage_publication_retired");
    expect((await f.db.select().from(nativeHarnessBackups).where(eq(nativeHarnessBackups.id, current.id)))[0].status).toBe("current");
    const [retired] = await f.db.select().from(nativeHarnessBackups).where(and(eq(nativeHarnessBackups.scopeDigest, f.scopeDigest), eq(nativeHarnessBackups.status, "retired")));
    expect(await deleteRetiredNativeHarnessBackup(f.db, f.storage, retired.id)).toBe(false);
    const kept = await f.db.select().from(nativeHarnessBackups).where(eq(nativeHarnessBackups.scopeDigest, f.scopeDigest));
    expect(kept.filter(row => row.status === "current").map(row => row.id)).toEqual([current.id]);
    expect(kept.filter(row => row.status === "retired").map(row => row.id)).toEqual([retired.id]);
    expect((await objectBytes(f.storage, f.companyId, current.reference.objectKey as string)).length)
      .toBe(Number(current.reference.byteSize));
    expect((await objectBytes(f.storage, f.companyId, retired.reference.objectKey as string)).length)
      .toBe(Number(retired.reference.byteSize));
  });
  it("retains live work and keeps the settled backup and its object through the startup retention pass", async () => {
    const f = await fixture(); await persistNativeHarnessBackup(f);
    const old = new Date(Date.now() - 10 * 86_400_000);
    await f.db.update(nativeHarnessBackups).set({ createdAt: old }).where(eq(nativeHarnessBackups.scopeDigest, f.scopeDigest));
    const [before] = await f.db.select().from(nativeHarnessBackups).where(eq(nativeHarnessBackups.scopeDigest, f.scopeDigest));
    const retention = nativeHarnessBackupExpirationService(f.db, { storage: f.storage });
    expect((await retention.tickCheckpoints()).expired).toBe(0);
    await settle(f, old);
    const drop = vi.spyOn(f.storage, "deleteObject");
    const settled = await retention.tickCheckpoints();
    expect(settled.expired).toBe(0); expect(settled.failed).toBe(0); expect(settled.checked).toBeGreaterThanOrEqual(1);
    expect(await f.db.select().from(nativeHarnessBackups).where(eq(nativeHarnessBackups.scopeDigest, f.scopeDigest)))
      .toMatchObject([{ id: before.id, status: "current" }]);
    expect((await objectBytes(f.storage, f.companyId, before.reference.objectKey as string)).length)
      .toBe(Number(before.reference.byteSize));
    expect((await retention.tickCheckpoints()).expired).toBe(0);
    expect(await f.db.select().from(nativeHarnessBackups).where(eq(nativeHarnessBackups.scopeDigest, f.scopeDigest))).toHaveLength(1);
    expect(drop).not.toHaveBeenCalled();
  });
  it("keeps an obsolete backup and its object without clearing an open conversation or its exact lease backup", async () => {
    const f = await fixture(); await persistNativeHarnessBackup(f);
    const [obsolete] = await f.db.select().from(nativeHarnessBackups).where(eq(nativeHarnessBackups.scopeDigest, f.scopeDigest));
    await writeFile(join(f.root, "manifest.json"), JSON.stringify({ revision: 2 }));
    await persistNativeHarnessBackup(f);
    const old = new Date(Date.now() - 10 * 86_400_000);
    await f.db.update(nativeHarnessBackups).set({ createdAt: old, updatedAt: old }).where(eq(nativeHarnessBackups.id, obsolete.id));
    const [selected] = await f.db.insert(agentTaskSessions).values({ companyId: f.companyId, agentId: environment.current.agentId,
      adapterType: "paperclip_runner", taskKey: f.issueId, lastRunId: f.runId }).returning();
    const [lease] = await f.db.insert(environmentLeases).values({ companyId: f.companyId, issueId: f.issueId,
      heartbeatRunId: f.runId, status: "pending_cleanup", metadata: { nativeHarnessBackup: {
        sessionScopeSha256: f.scopeDigest, manifestSha256: obsolete.manifestSha256 } } }).returning();
    const retention = nativeHarnessBackupExpirationService(f.db, { storage: f.storage });
    expect((await retention.tickCheckpoints()).expired).toBe(0);
    await f.db.update(environmentLeases).set({ status: "expired" }).where(eq(environmentLeases.id, lease.id));
    expect((await retention.tickCheckpoints({ dryRun: true })).expired).toBe(0);
    expect(await f.db.select().from(nativeHarnessBackups).where(eq(nativeHarnessBackups.id, obsolete.id))).toHaveLength(1);
    const real = await retention.tickCheckpoints();
    expect(real.expired).toBe(0); expect(real.failed).toBe(0);
    const rows = await f.db.select().from(nativeHarnessBackups).where(eq(nativeHarnessBackups.scopeDigest, f.scopeDigest));
    expect(rows).toHaveLength(2);
    expect(rows.filter(row => row.status === "current")).toHaveLength(1);
    expect(rows.filter(row => row.id === obsolete.id && row.status === "superseded")).toHaveLength(1);
    expect((await objectBytes(f.storage, f.companyId, obsolete.reference.objectKey as string)).length)
      .toBe(Number(obsolete.reference.byteSize));
    expect((await f.db.select().from(agentTaskSessions).where(eq(agentTaskSessions.id, selected.id)))[0]).toEqual(selected);
    expect((await f.db.select().from(heartbeatRuns).where(eq(heartbeatRuns.id, f.runId)))[0].status).toBe("running");
  });
  it("retains an in-flight pending upload and keeps it after its owner settles", async () => {
    const f = await fixture(); await persistNativeHarnessBackup(f);
    const [current] = await f.db.select().from(nativeHarnessBackups).where(eq(nativeHarnessBackups.scopeDigest, f.scopeDigest));
    const put = vi.spyOn(f.storage, "putFile").mockRejectedValueOnce(new Error("upload unavailable"));
    await expect(persistNativeHarnessBackup(f)).rejects.toThrow("upload unavailable"); put.mockRestore();
    const rows = await f.db.select().from(nativeHarnessBackups).where(eq(nativeHarnessBackups.scopeDigest, f.scopeDigest));
    const pending = rows.find(row => row.status === "pending")!;
    const old = new Date(Date.now() - 10 * 86_400_000);
    await f.db.update(nativeHarnessBackups).set({ createdAt: old, updatedAt: old }).where(eq(nativeHarnessBackups.id, pending.id));
    const retention = nativeHarnessBackupExpirationService(f.db, { storage: f.storage });
    expect((await retention.tickCheckpoints()).expired).toBe(0);
    await settle(f);
    const real = await retention.tickCheckpoints();
    expect(real.expired).toBe(0); expect(real.failed).toBe(0);
    const remaining = await f.db.select().from(nativeHarnessBackups).where(eq(nativeHarnessBackups.scopeDigest, f.scopeDigest));
    expect(remaining).toHaveLength(2);
    expect(remaining.filter(row => row.id === current.id && row.status === "current")).toHaveLength(1);
    expect(remaining.filter(row => row.id === pending.id && row.status === "pending")).toHaveLength(1);
    expect((await objectBytes(f.storage, f.companyId, current.reference.objectKey as string)).length)
      .toBe(Number(current.reference.byteSize));
  });
  it("keeps deleted-source objects unchanged during retention and a dry run", async () => {
    const f = await fixture(); await persistNativeHarnessBackup(f);
    const old = new Date(Date.now() - 10 * 86_400_000);
    await f.db.update(nativeHarnessBackups).set({ createdAt: old, runId: randomUUID() })
      .where(eq(nativeHarnessBackups.scopeDigest, f.scopeDigest));
    const [before] = await f.db.select().from(nativeHarnessBackups).where(eq(nativeHarnessBackups.scopeDigest, f.scopeDigest));
    const retention = nativeHarnessBackupExpirationService(f.db, { storage: f.storage });
    expect((await retention.tickCheckpoints({ dryRun: true })).expired).toBe(0);
    expect((await f.db.select().from(nativeHarnessBackups).where(eq(nativeHarnessBackups.id, before.id)))[0]).toEqual(before);
    expect(await verifyDurableNativeHarnessBackup(f)).toBe(true);
    const real = await retention.tickCheckpoints();
    expect(real.expired).toBe(0); expect(real.failed).toBe(0); expect(real.checked).toBeGreaterThanOrEqual(1);
    expect(await f.db.select().from(nativeHarnessBackups).where(eq(nativeHarnessBackups.id, before.id))).toHaveLength(1);
    expect(await verifyDurableNativeHarnessBackup(f)).toBe(true);
    expect((await objectBytes(f.storage, f.companyId, before.reference.objectKey as string)).length)
      .toBe(Number(before.reference.byteSize));
  });
});
