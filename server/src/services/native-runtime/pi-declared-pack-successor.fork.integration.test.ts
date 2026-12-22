import { createHash, randomUUID } from "node:crypto";
import { mkdir, readFile, writeFile } from "node:fs/promises";
import { dirname, join } from "node:path";
import { eq, sql } from "drizzle-orm";
import { expect, it, vi } from "vitest";
import { completionContracts, heartbeatRuns, issues, nativeRunFinalizations } from "@paperclipai/db";
import type { NativeExecutionInputV1 } from "@paperclipai/paperclip-runner";
import { describeEmbeddedPostgres, fakeCodexAppServer, nativeRestartFixture } from "../../__tests__/helpers/native-restart.js";
import { nativeProviderPackAdmissionPending, recordNativeProviderPackAdmission, rememberAdmittedNativeProviderPack } from "./native-provider-pack-admission.js";
import { readColdPiLaunch } from "./pi-pack-successor.fork.js";
import { createNativeSessionBackend, createRunnerdCodexTransport, PROVIDER_PACK_COMPATIBILITY } from "../../vendor/paperclip-runner/index.js";
import { resolveRemoteProviderPackAuthority } from "./remote-provider-pack-authority.js";
import { PI_PACK_ADMISSION_SCHEMA, verifiedProviderPackAdmissionReceipt } from "./remote-provider-pack.js";
import { canonicalProviderPackJson } from "./remote-provider-pack-verification.js";
import { providerPackPathForEnvironment } from "./provider-pack-path.js";
import { sha256DirectoryTree, verifyRemoteProviderPackManifest } from "./native-session-executor.js";

const sha = (s: string) => `sha256:${createHash("sha256").update(s).digest("hex")}`;
async function pack(root: string, resources: string, runtime: string, predecessors?: unknown, target?: { platform: string; architecture: string }) {
  const artifact = async (path: string, text: string) => {
    await mkdir(dirname(join(root, path)), { recursive: true });
    await writeFile(join(root, path), text, { mode: 0o700 });
    return { path, sha256: sha(text) };
  };
  const nodeCommand = await artifact("node_modules/node/bin/node", `#!/bin/sh\nexec '${process.execPath}' "$@"\n`);
  const productionLock = await artifact("pnpm-lock.yaml", "lockfileVersion: '9.0'\n");
  const piProxy = await artifact("dist/cli/pi-app-server-proxy.cjs", "process.exit(0);\n");
  const piExecutable = await artifact("pi-runtime/cli.js", runtime);
  await artifact("pi-resources/addon.js", resources);
  const tree = (path: string) => ({ path, sha256: sha256DirectoryTree(join(root, path)) });
  const payload = { compatibility: { pi_rpc: PROVIDER_PACK_COMPATIBILITY.pi_rpc }, pins: { nodeMinimum: "24.11.0" },
    runnerSourceRevision: "a".repeat(40), target: target ?? { platform: process.platform, architecture: process.arch },
    pi_rpc: { version: "fixture", runtime: tree("pi-runtime"), resources: tree("pi-resources") },
    artifacts: { nodeCommand, productionLock, piProxy, piExecutable }, distDigest: tree("dist").sha256,
    ...(predecessors === undefined ? {} : { predecessors }) };
  await writeFile(join(root, "provider-pack.json"), JSON.stringify({ schema: "paperclip-runner/remote-provider-pack/v1",
    payload, digest: sha(canonicalProviderPackJson(payload)) }));
  return verifyRemoteProviderPackManifest(root);
}

describeEmbeddedPostgres("a declared successor to the pack of a kept Pi conversation", () => {
  const fixture = nativeRestartFixture();
  it.each(["declared", "undeclared", "different runtime", "wrong digest", "wrong declared runtime", "reattach", "same run",
    "modified files", "pending receipt", "unverified receipt", "default path", "map does not name", "different target", "wrong prior pack"])(
    "keeps exact authority unless a new cold Pi launch qualifies: %s", async mode => {
      const first = await fixture.seedRun(randomUUID());
      const { db, runId, native, issueId } = first;
      const { companyId, agentId, runtimeRoot } = fixture.current;
      const stateDirectory = join(runtimeRoot, runId);
      await mkdir(stateDirectory);
      const x = await pack(join(stateDirectory, "x"), "old", "same");
      const binding = { companyId, agentId, sessionId: native.normalizedSessionId, runnerInstanceId: native.runnerInstanceId,
        environmentLeaseId: native.environmentLeaseId, remoteCwd: stateDirectory, providerDigest: sha("pi"), workspaceId: randomUUID() };
      const launch = { stateDirectory, binding, reattach: false, current: () => x,
        runnerArtifact: () => ({ version: "test", digest: sha("runner") }) };
      resolveRemoteProviderPackAuthority(launch).verified();
      const receipt = { schema: PI_PACK_ADMISSION_SCHEMA, stage: "session_admitted", authority: "core_verified_selection",
        companyId, agentId, runId, sessionId: binding.sessionId, runnerInstanceId: native.runnerInstanceId,
        runnerEnvironmentLeaseId: native.environmentLeaseId, providerPackDigest: x.digest,
        sourceRevision: x.payload.runnerSourceRevision, piProxySha256: x.payload.artifacts.piProxy!.sha256 };
      const state = { schema: "paperclip.native-provider-pack-admission-state.v1", admissionEpoch: randomUUID(), state: "verified" };
      const storedReceipt = mode === "unverified receipt" ? { ...receipt, authority: "unverified" } : receipt;
      await db.update(heartbeatRuns).set({ status: "succeeded", driverKind: "pi_rpc", nativeSessionId: binding.sessionId,
        finishedAt: new Date(), runnerProfileJson: { nativeProviderPackAdmission: storedReceipt,
          nativeProviderPackAdmissionState: mode === "pending receipt" ? { ...state, state: "pending" } : state,
        } }).where(eq(heartbeatRuns.id, runId));
      const prior = async () => (await db.select({ hash: sql<string>`encode(sha256(convert_to((${heartbeatRuns.runnerProfileJson}->'nativeProviderPackAdmission')::text,'UTF8')),'hex')`,
        profile: heartbeatRuns.runnerProfileJson }).from(heartbeatRuns).where(eq(heartbeatRuns.id, runId)))[0]!;
      const original = await prior();
      const source = verifiedProviderPackAdmissionReceipt({ ...binding, runId, receipt: original.profile!.nativeProviderPackAdmission,
        state: original.profile!.nativeProviderPackAdmissionState });
      expect(Boolean(source)).toBe(mode !== "pending receipt" && mode !== "unverified receipt");
      const yRoot = join(stateDirectory, "y");
      const yTarget = mode === "different target"
        ? { platform: process.platform === "darwin" ? "linux" : "darwin", architecture: process.arch }
        : undefined;
      const y = await pack(yRoot, "updated", mode === "different runtime" ? "changed" : "same", mode === "undeclared" ? undefined : [{
        digest: mode === "wrong digest" ? sha("another") : x.digest,
        piRuntimeSha256: mode === "wrong declared runtime" ? sha("another") : x.payload.pi_rpc!.runtime.sha256,
      }], yTarget);
      if (mode === "modified files") await writeFile(join(yRoot, "pi-resources/addon.js"), "changed after sealing");
      const nextId = mode === "same run" ? runId : randomUUID();
      const map = JSON.stringify(mode === "map does not name" ? { other: yRoot } : { test: yRoot });
      const selectedRoot = mode === "map does not name" ? yRoot
        : providerPackPathForEnvironment("test", { PAPERCLIP_RUNNER_REMOTE_PROVIDER_PACK_PATH_BY_ENVIRONMENT: map });
      vi.stubEnv("PAPERCLIP_RUNNER_REMOTE_PROVIDER_PACK_PATH_BY_ENVIRONMENT", mode === "default path" ? undefined : map);
      const coldPi = await readColdPiLaunch({ db, binding, issueId, runId: nextId, sourceRunId: runId, environmentId: "test",
        configuredRoot: selectedRoot, current: () => y, verify: verifyRemoteProviderPackManifest }).finally(() => vi.unstubAllEnvs());
      const expectsColdPi = ["declared", "reattach", "wrong prior pack", "different target"].includes(mode);
      expect(Boolean(coldPi), `${mode}: successor eligibility`).toBe(expectsColdPi);
      const saved = mode === "wrong prior pack" ? await pack(join(stateDirectory, "other"), "other", "same") : x;
      if (saved !== x) resolveRemoteProviderPackAuthority({ ...launch, current: () => saved }).verified();
      const next = resolveRemoteProviderPackAuthority({ ...launch, reattach: mode === "reattach", retainProviderPack: true,
        current: () => y, coldPi });
      expect(next.manifest.digest).toBe(mode === "declared" ? y.digest : saved.digest);
      const onDisk = async () => JSON.parse(await readFile(join(stateDirectory, "provider-pack-authority.json"), "utf8")).manifest.digest;
      expect(await onDisk()).toBe(saved.digest);
      expect((await prior()).hash).toBe(original.hash);
      if (mode !== "declared") { expect(next.predecessor).toBeUndefined(); return; }

      // Exercise the real receipt writer against a live Runner session under the new claim.
      const identity = { companyId, agentId, issueId, runId: nextId, sessionId: native.normalizedSessionId };
      const admissionEpoch = randomUUID(), claim = { leaseOwner: randomUUID(), attempt: 0, controllerGeneration: 1, controllerBootId: randomUUID() };
      await db.insert(heartbeatRuns).values({ id: nextId, companyId, agentId, nativeIssueId: issueId, status: "running", runtimeMode: "native",
        invocationSource: "on_demand", nativeSessionId: binding.sessionId, runnerInstanceId: binding.runnerInstanceId,
        runnerProfileJson: { nativeProviderPackAdmissionState: nativeProviderPackAdmissionPending(admissionEpoch) } });
      await db.update(issues).set({ executionRunId: nextId }).where(eq(issues.id, issueId));
      await db.insert(nativeRunFinalizations).values({ ...claim, companyId, issueId, runId: nextId, phase: "observed",
        leaseExpiresAt: new Date(Date.now() + 60_000) });
      const [contract] = await db.select().from(completionContracts).where(eq(completionContracts.issueId, issueId));
      const model = "example/model", proxy = join(stateDirectory, "pi-proxy");
      await writeFile(proxy, `#!/bin/sh\nexec '${fakeCodexAppServer}' --state-file '${stateDirectory}/peer.json'\n`, { mode: 0o700 });
      const execution: NativeExecutionInputV1 = {
        schema: "paperclip.native-execution-input.v1", binding: { companyId, agentId, issueId, runId: nextId, executionWorkspaceId: nextId },
        provider: { kind: "pi_rpc", model }, workspace: { cwd: stateDirectory, repoUrl: null, repoRef: null, branchName: null },
        task: { identifier: issueId, title: "Authority", description: null, prompt: "Inspect the task.", workMode: "standard" },
        session: { normalizedSessionId: binding.sessionId, driverKind: "pi_rpc", protocolVersion: 1, lifecyclePolicy: { mode: "per_turn", idleTimeoutMs: null } },
        completionContract: { id: contract!.id, sha256: contract!.canonicalSha256, schemaVersion: "paperclip.completion-contract.v1",
          contract: { ...contract!.contractJson, revision: String(contract!.revision) } } as NativeExecutionInputV1["completionContract"],
        interactionResponses: [], credentialBindings: [],
      };
      const runner = createRunnerdCodexTransport({ ...fixture.transportOptions({ ...first, runId: nextId }, join(stateDirectory, "session")),
        provider: "pi_rpc", piProxyPath: proxy, piRpcModel: model, lifecyclePolicy: execution.session.lifecyclePolicy });
      const backend = createNativeSessionBackend(execution, { codexTransportFactory: () => runner.transport });
      const session = await backend.openSession({ identity, workingDirectory: stateDirectory });
      try {
        const selection = { identity, runnerInstanceId: binding.runnerInstanceId, environmentLeaseId: binding.environmentLeaseId,
          manifest: next.manifest, predecessor: next.predecessor };
        expect(rememberAdmittedNativeProviderPack(session, selection)).toBe(true);
        const record = () => recordNativeProviderPackAdmission(db, { session, identity, claim, admissionEpoch });
        expect(await record()).toBe(true);
        next.verified();
        expect(await record()).toBe(true);
        const [row] = await db.select().from(heartbeatRuns).where(eq(heartbeatRuns.id, nextId));
        expect(row!.runnerProfileJson).toMatchObject({ nativeProviderPackAdmission: { runId: nextId, providerPackDigest: y.digest },
          nativeProviderPackAdmissionPredecessor: { runId, providerPackDigest: x.digest, successorDigest: y.digest } });
        expect(await onDisk()).toBe(y.digest);
        expect((await prior()).hash).toBe(original.hash);
        // The driver record follows the launch: one without an attachment to read it from doesn't keep an earlier value.
        const driver = { command: "/pack/dist/cli/pi-rpc-command.sh", packRoot: "/pack", insideAdmittedPack: true };
        const recorded = async () => (await db.select().from(heartbeatRuns).where(eq(heartbeatRuns.id, nextId)))[0]!.runnerProfileJson!.nativeProviderPackDriver;
        rememberAdmittedNativeProviderPack(session, { ...selection, driver });
        expect(await record()).toBe(true);
        expect(await recorded()).toEqual(driver);
        rememberAdmittedNativeProviderPack(session, selection);
        expect(await record()).toBe(true);
        expect(await recorded()).toBeNull();
      } finally { await session.close({ reason: "finished" }); }
    }, 30_000);
});
