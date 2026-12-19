import { createHash, randomUUID } from "node:crypto";
import { mkdir, readFile, writeFile } from "node:fs/promises";
import { dirname, join } from "node:path";
import { eq, sql } from "drizzle-orm";
import { expect, it } from "vitest";
import { heartbeatRuns } from "@paperclipai/db";
import { describeEmbeddedPostgres, nativeRestartFixture } from "../../__tests__/helpers/native-restart.js";
import { PROVIDER_PACK_COMPATIBILITY } from "../../vendor/paperclip-runner/index.js";
import { resolveRemoteProviderPackAuthority } from "./remote-provider-pack-authority.js";
import { PI_PACK_ADMISSION_SCHEMA, verifiedProviderPackAdmissionReceipt } from "./remote-provider-pack.js";
import { canonicalProviderPackJson } from "./remote-provider-pack-verification.js";
import { providerPackPathForEnvironment } from "./provider-pack-path.js";
import { sha256DirectoryTree, verifyRemoteProviderPackManifest } from "./native-session-executor.js";

const sha = (s: string) => `sha256:${createHash("sha256").update(s).digest("hex")}`;
async function pack(root: string, resources: string, runtime: string, predecessors?: unknown) {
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
    runnerSourceRevision: "a".repeat(40), target: { platform: process.platform, architecture: process.arch },
    pi_rpc: { version: "fixture", runtime: tree("pi-runtime"), resources: tree("pi-resources") },
    artifacts: { nodeCommand, productionLock, piProxy, piExecutable }, distDigest: tree("dist").sha256,
    ...(predecessors === undefined ? {} : { predecessors }) };
  await writeFile(join(root, "provider-pack.json"), JSON.stringify({ schema: "paperclip-runner/remote-provider-pack/v1",
    payload, digest: sha(canonicalProviderPackJson(payload)) }));
  return verifyRemoteProviderPackManifest(root);
}

describeEmbeddedPostgres("a declared successor to the pack of a kept Pi conversation", () => {
  const fixture = nativeRestartFixture();
  it.each(["declared", "undeclared", "different runtime", "wrong digest", "wrong declared runtime", "reattach", "same run"])(
    "keeps exact authority unless a new cold Pi launch qualifies: %s", async mode => {
      const { db, runId, native } = await fixture.seedRun(randomUUID());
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
      await db.update(heartbeatRuns).set({ status: "succeeded", finishedAt: new Date(), runnerProfileJson: {
        nativeProviderPackAdmission: receipt, nativeProviderPackAdmissionState: state } }).where(eq(heartbeatRuns.id, runId));
      const prior = async () => (await db.select({ hash: sql<string>`md5((${heartbeatRuns.runnerProfileJson}->'nativeProviderPackAdmission')::text)`,
        profile: heartbeatRuns.runnerProfileJson }).from(heartbeatRuns).where(eq(heartbeatRuns.id, runId)))[0]!;
      const original = await prior();
      const source = verifiedProviderPackAdmissionReceipt({ ...binding, runId, receipt: original.profile!.nativeProviderPackAdmission,
        state: original.profile!.nativeProviderPackAdmissionState });
      expect(source).toBeTruthy();
      const yRoot = join(stateDirectory, "y");
      const y = await pack(yRoot, "updated", mode === "different runtime" ? "changed" : "same", mode === "undeclared" ? undefined : [{
        digest: mode === "wrong digest" ? sha("another") : x.digest,
        piRuntimeSha256: mode === "wrong declared runtime" ? sha("another") : x.payload.pi_rpc!.runtime.sha256,
      }]);
      const selectedRoot = providerPackPathForEnvironment("test", { PAPERCLIP_RUNNER_REMOTE_PROVIDER_PACK_PATH_BY_ENVIRONMENT: JSON.stringify({ test: yRoot }) });
      const candidate = await verifyRemoteProviderPackManifest(selectedRoot!);
      const coldPi = { runId: mode === "same run" ? runId : randomUUID(), sourceRunId: runId, receipt: source!, candidate };
      const next = resolveRemoteProviderPackAuthority({ ...launch, reattach: mode === "reattach", retainProviderPack: true,
        current: () => candidate, ...{ coldPi } });
      expect(next.manifest.digest).toBe(mode === "declared" ? y.digest : x.digest);
      expect(JSON.parse(await readFile(join(stateDirectory, "provider-pack-authority.json"), "utf8")).manifest.digest).toBe(x.digest);
      expect((await prior()).hash).toBe(original.hash);
    });
});
