import { createHash, randomUUID } from "node:crypto";
import { mkdir, readFile, rm, writeFile } from "node:fs/promises";
import { dirname, join } from "node:path";
import { eq } from "drizzle-orm";
import { expect, it } from "vitest";
import { completionContracts, heartbeatRuns, issues, nativeRunFinalizations } from "@paperclipai/db";
import type { NativeExecutionInputV1 } from "@paperclipai/paperclip-runner";
import { describeEmbeddedPostgres, fakeCodexAppServer, nativeRestartFixture } from "../../__tests__/helpers/native-restart.js";
import { createNativeSessionBackend, createRunnerdCodexTransport, PROVIDER_PACK_COMPATIBILITY } from "../../vendor/paperclip-runner/index.js";
import { nativeRunnerCheckpointRegistration } from "./native-runner-checkpoint.js";
import { resolveRemoteProviderPackAuthority } from "./remote-provider-pack-authority.js";
import { canonicalProviderPackJson } from "./remote-provider-pack-verification.js";
import { sha256DirectoryTree, verifyRemoteProviderPackManifest } from "./native-session-executor.js";

const sha = (value: string | Buffer) => `sha256:${createHash("sha256").update(value).digest("hex")}`;
const PACK_STORE = "/var/tmp/paperclip/pi-pack";

async function writePack(root: string, proxyScript: string) {
  const artifact = async (path: string, text: string, mode = 0o644) => {
    await mkdir(dirname(join(root, path)), { recursive: true });
    await writeFile(join(root, path), text, { mode });
    return { path, sha256: sha(text) };
  };
  const nodeCommand = await artifact("node_modules/node/bin/node", `#!/bin/sh\nexec '${process.execPath}' "$@"\n`, 0o755);
  const productionLock = await artifact("pnpm-lock.yaml", "lockfileVersion: '9.0'\n");
  const piProxy = await artifact("dist/cli/pi-rpc-command.sh", proxyScript, 0o755);
  const piExecutable = await artifact("pi-runtime/cli.js", "export const fixture = true;\n", 0o644);
  await artifact("pi-resources/addon.js", "export const resources = true;\n", 0o644);
  const tree = (path: string) => ({ path, sha256: sha256DirectoryTree(join(root, path)) });
  const payload = {
    compatibility: { pi_rpc: PROVIDER_PACK_COMPATIBILITY.pi_rpc },
    pins: { nodeMinimum: "24.11.0" },
    runnerSourceRevision: "a".repeat(40),
    target: { platform: process.platform, architecture: process.arch },
    pi_rpc: { version: "fixture", runtime: tree("pi-runtime"), resources: tree("pi-resources") },
    artifacts: { nodeCommand, productionLock, piProxy, piExecutable },
    distDigest: tree("dist").sha256,
  };
  await writeFile(join(root, "provider-pack.json"), JSON.stringify({
    schema: "paperclip-runner/remote-provider-pack/v1",
    payload,
    digest: sha(canonicalProviderPackJson(payload)),
  }));
  return verifyRemoteProviderPackManifest(root);
}

async function proxyFile(path: string, stateFile: string, replyFile: string) {
  await writeFile(path, `#!/bin/sh\nexec '${fakeCodexAppServer}' --state-file '${stateFile}' --terminal-result-file '${replyFile}' --durable-turn-ids\n`, { mode: 0o755 });
}

describeEmbeddedPostgres("a cold Pi successor rebinds to its own verified launcher", () => {
  const fixture = nativeRestartFixture();

  it("does not keep using the launcher path of a released pack that was reclaimed", async () => {
    const first = await fixture.seedRun(randomUUID());
    const { db, issueId, runId, native } = first;
    const { companyId, agentId, runtimeRoot } = fixture.current;
    const stateDirectory = join(runtimeRoot, runId);
    await mkdir(stateDirectory, { recursive: true });
    const hexA = randomUUID().replaceAll("-", "") + randomUUID().replaceAll("-", "");
    const hexB = randomUUID().replaceAll("-", "") + randomUUID().replaceAll("-", "");
    const rootA = join(PACK_STORE, hexA.slice(0, 64));
    const rootB = join(PACK_STORE, hexB.slice(0, 64));
    const replyA = join(stateDirectory, "reply-a.json");
    await proxyFile(join(stateDirectory, "proxy-a.mjs"), join(stateDirectory, "state-a.json"), replyA);
    await proxyFile(join(stateDirectory, "proxy-b.mjs"), join(stateDirectory, "state-a.json"), join(stateDirectory, "reply-b.json"));
    const proxyA = await readFile(join(stateDirectory, "proxy-a.mjs"), "utf8");
    const proxyB = await readFile(join(stateDirectory, "proxy-b.mjs"), "utf8");
    const packA = await writePack(rootA, proxyA);
    const packB = await writePack(rootB, proxyB);
    expect(packA.digest).not.toBe(packB.digest);
    const piProxyA = join(rootA, "dist/cli/pi-rpc-command.sh");
    const piProxyB = join(rootB, "dist/cli/pi-rpc-command.sh");

    const binding = { companyId, agentId, sessionId: native.normalizedSessionId, runnerInstanceId: native.runnerInstanceId,
      environmentLeaseId: native.environmentLeaseId, remoteCwd: stateDirectory, providerDigest: sha("pi"), workspaceId: randomUUID() };
    resolveRemoteProviderPackAuthority({ stateDirectory, binding, reattach: false, current: () => packA,
      runnerArtifact: () => ({ version: "test", digest: sha("runner") }) }).verified();

    const [contract] = await db.select().from(completionContracts).where(eq(completionContracts.issueId, issueId));
    const executionA: NativeExecutionInputV1 = {
      schema: "paperclip.native-execution-input.v1",
      binding: { companyId, agentId, issueId, runId, executionWorkspaceId: runId },
      provider: { kind: "pi_rpc", model: "example/model" },
      workspace: { cwd: stateDirectory, repoUrl: null, repoRef: null, branchName: null },
      task: { identifier: issueId, title: "Pi cold launcher", description: null, prompt: "Reply with FIRST.", workMode: "standard" },
      session: { normalizedSessionId: native.normalizedSessionId, driverKind: "pi_rpc", protocolVersion: 1, lifecyclePolicy: { mode: "per_turn", idleTimeoutMs: null } },
      completionContract: { id: contract!.id, sha256: contract!.canonicalSha256, schemaVersion: "paperclip.completion-contract.v1",
        contract: { ...contract!.contractJson, revision: String(contract!.revision) } } as NativeExecutionInputV1["completionContract"],
      interactionResponses: [], credentialBindings: [],
    };
    await writeFile(replyA, JSON.stringify({ reportedWorkDisposition: "yielded", summary: "FIRST",
      completionClaim: { contractRevision: executionA.completionContract.contract.revision, objectiveSatisfied: false,
        criteria: executionA.completionContract.contract.criteria.map(criterion => ({ criterionId: criterion.id, status: "unknown", evidenceRefs: [] })),
        remainingWork: [] }, evidence: [], verification: [],
      continuation: { kind: "response_wake", summary: "Wait for the next chat message.", idempotencyKey: `wait-${runId}` } }));

    const transportFor = (targetRunId: string, runFor: typeof first, proxy: string, ids: { turnId: ReturnType<typeof randomUUID>; itemId: ReturnType<typeof randomUUID> },
      persistedSession?: Parameters<typeof createNativeSessionBackend>[1] extends infer O ? O extends { codexTransportFactory?: (context?: infer C) => unknown } ? C extends { persistedSession?: infer P } ? P : never : never : never) =>
      createRunnerdCodexTransport({
        ...fixture.transportOptions({ ...runFor, runId: targetRunId } as never, join(stateDirectory, "session")),
        provider: "pi_rpc", piProxyPath: proxy, piRpcModel: "example/model",
        ...(persistedSession ? { resumeProviderSession: persistedSession } : {}),
        lifecyclePolicy: { mode: "per_turn", idleTimeoutMs: null },
        prpIdentity: { runnerInstanceId: native.runnerInstanceId, environmentLeaseId: native.environmentLeaseId,
          runId: targetRunId, normalizedSessionId: native.normalizedSessionId, ...ids } as never,
        controlPlaneRegistration: async authority => {
          const [owner] = await db.select().from(nativeRunFinalizations).where(eq(nativeRunFinalizations.runId, targetRunId));
          if (owner?.controllerBootId) await nativeRunnerCheckpointRegistration({ db, binding: { companyId, issueId, runId: targetRunId },
            bootId: owner.controllerBootId })(authority);
          await authority.start();
          return { release: () => undefined };
        },
      });

    const runnerA = transportFor(runId, first, piProxyA, { turnId: native.turnId, itemId: native.itemId } as never);
    const backendA = createNativeSessionBackend(executionA, { codexTransportFactory: () => runnerA.transport });
    const identityA = { companyId, issueId, runId, agentId, sessionId: native.normalizedSessionId };
    const sessionA = await backendA.openSession({ identity: identityA, workingDirectory: stateDirectory });
    await sessionA.startTurn({ message: { role: "user", text: "Reply with FIRST." } });
    for await (const event of sessionA.events()) if (["turn.completed", "turn.failed"].includes(event.eventType)) break;
    const savedA = await sessionA.snapshot();
    await sessionA.close({ reason: "turn finished" });
    await db.update(heartbeatRuns).set({ status: "succeeded", finishedAt: new Date(), runnerProfileJson: { ...first.preparedProfile,
      nativeExecutionInput: executionA, sessionCheckpoint: savedA } }).where(eq(heartbeatRuns.id, runId));

    await writeFile(join(stateDirectory, "reply-b.json"), await readFile(replyA, "utf8"));
    // Pack A is no longer admitted after this lease releases; the box reclaims its digest.
    await rm(rootA, { recursive: true, force: true });

    const runB = randomUUID();
    const [inserted] = await db.insert(heartbeatRuns).values({ id: runB, companyId, agentId, status: "running",
      runtimeMode: "native", nativeIssueId: issueId, invocationSource: "on_demand", triggerDetail: "manual",
      nativeSessionId: native.normalizedSessionId, runnerInstanceId: native.runnerInstanceId,
      contextSnapshot: { issueId } }).returning();
    await db.insert(nativeRunFinalizations).values({ runId: runB, companyId, issueId, phase: "observed" });
    const executionB: NativeExecutionInputV1 = { ...executionA, binding: { ...executionA.binding, runId: runB, executionWorkspaceId: runB },
      task: { ...executionA.task, prompt: "Reply with SECOND." } };
    let runnerB!: ReturnType<typeof transportFor>;
    const backendB = createNativeSessionBackend(executionB, { codexTransportFactory: context => {
      runnerB = transportFor(runB, first, piProxyB, { turnId: randomUUID(), itemId: randomUUID() }, context?.persistedSession);
      return runnerB.transport;
    } });
    const recovered = await backendB.recoverSession!({
      ...savedA,
      identity: { ...savedA.identity, runId: runB, issueId, agentId, companyId },
    }, { signal: new AbortController().signal });
    expect(recovered.recovered, recovered.reason).toBe(true);
    const sessionB = recovered.session!;
    try {
      // The saved provider config now names the verified launcher B, not reclaimed A.
      const state = JSON.parse(await readFile(join(stateDirectory, "session", "runner", "codex-provider-state.json"), "utf8"));
      expect(state.config.command).toBe(piProxyB);
      expect(state.config.command).not.toBe(piProxyA);
    } finally {
      await sessionB.close({ reason: "finished" }).catch(() => undefined);
      await runnerB.transport.close().catch(() => undefined);
      await db.update(issues).set({ executionRunId: runB }).where(eq(issues.id, issueId));
      await rm(rootB, { recursive: true, force: true });
    }
    expect(inserted.id).toBe(runB);
  }, 120_000);
});
