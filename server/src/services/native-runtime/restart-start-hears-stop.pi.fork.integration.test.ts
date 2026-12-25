// Fork: a server restarts while a run is still being prepared, so no provider has worked in it. The next server starts Pi for
// it, and the sandbox's disk is still coming back. Real restart recovery, queue, PostgreSQL, Stop route and Runner; the
// provider is an isolated fixture process behind the Pi boundary.
import { randomUUID } from "node:crypto";
import { existsSync } from "node:fs";
import { mkdir, writeFile } from "node:fs/promises";
import { join } from "node:path";
import express from "express";
import request from "supertest";
import { eq } from "drizzle-orm";
import { expect } from "vitest";
import { authUsers, companies, companyMemberships, completionContracts, heartbeatRuns, issues, nativeRunFinalizations } from "@paperclipai/db";
import { describeEmbeddedPostgres, fakeCodexAppServer, nativeRestartFixture, realProcessIt, waitForCondition } from "../../__tests__/helpers/native-restart.js";
import { errorHandler } from "../../middleware/index.js";
import { registerRunnerPrpAuthority } from "../../realtime/runner-prp-ws.js";
import { agentRoutes } from "../../routes/agents.js";
import { canonicalNativeRuntimeContextDigest, createNativeSessionBackend, createRunnerdCodexTransport, defaultCapabilityRunnerdBinary } from "../../vendor/paperclip-runner/index.js";
import { heartbeatService } from "../heartbeat.js";
import { buildNativeCompletionContract } from "./completion-contracts.js";
import { buildNativeExecutionInput } from "./native-execution-input.js";
import { nativeToolContractFingerprintForTarget } from "./native-session-resume.js";
import { materializeAsset } from "./runtime-context.js";
import { nativeRuntimeContextFixture } from "./runtime-context.test-fixture.js";

describeEmbeddedPostgres("Pi's start after a restart that found nothing had run (fork)", () => {
  const environment = nativeRestartFixture();

  realProcessIt("a person's Stop ends it", async () => {
    const { companyId, agentId, runtimeRoot } = environment.current;
    const seeded = await environment.seedRun("STOP-START"), { db, issueId, runId, native } = seeded;
    const person = randomUUID(), root = join(runtimeRoot, `session-${native.normalizedSessionId}`), asked = join(root, "asked"), proxy = join(root, "pi-proxy");
    await mkdir(root, { recursive: true });
    await db.insert(authUsers).values({ id: person, name: "Avery", email: `${person}@example.test`, emailVerified: true, createdAt: new Date(), updatedAt: new Date() });
    await db.insert(companyMemberships).values({ companyId, principalId: person, principalType: "user", status: "active", membershipRole: "owner" });
    await db.update(companies).set({ defaultResponsibleUserId: person }).where(eq(companies.id, companyId));
    await db.update(issues).set({ responsibleUserId: person }).where(eq(issues.id, issueId));
    const runtimeContext = nativeRuntimeContextFixture();
    runtimeContext.instructions.bundle = await materializeAsset([{ path: "AGENTS.md", mode: 0o444, content: Buffer.from("Check March.\n") }]);
    runtimeContext.aggregateDigest = canonicalNativeRuntimeContextDigest(runtimeContext);
    const [issue] = await db.select().from(issues).where(eq(issues.id, issueId));
    const [contract] = await db.select().from(completionContracts).where(eq(completionContracts.issueId, issueId));
    const execution = buildNativeExecutionInput({ companyId, agentId, runId, provider: "pi_rpc", model: "example/model",
      issue: { id: issueId, identifier: issue!.identifier!, title: issue!.title, description: null, workMode: "standard" },
      taskPrompt: "Check March.", workspace: { id: runId, cwd: root, repoUrl: null, repoRef: null, branchName: null },
      normalizedSessionId: native.normalizedSessionId, runtimeContext, lifecyclePolicy: { mode: "per_turn", idleTimeoutMs: null },
      completionContract: { id: contract!.id, sha256: contract!.canonicalSha256, schemaVersion: "paperclip.completion-contract.v1",
        contract: buildNativeCompletionContract(issue!, { revision: contract!.revision }) } });
    await db.update(heartbeatRuns).set({ runnerProfileJson: { ...seeded.preparedProfile, nativeExecutionInput: execution,
      nativeToolContractFingerprint: nativeToolContractFingerprintForTarget("local", "pi_rpc") } }).where(eq(heartbeatRuns.id, runId));
    // Pi never answers the request for a conversation: its program is still being read from the slow disk.
    await writeFile(proxy, `#!${process.execPath}
const child = require('node:child_process').spawn(${JSON.stringify(fakeCodexAppServer)}, ['--state-file', ${JSON.stringify(join(root, "pi.json"))}], { stdio: ['pipe', 'pipe', 'inherit'] });
const waiting = new Set();
require('node:readline').createInterface({ input: child.stdout }).on('line', line => {
  const frame = JSON.parse(line);
  if (waiting.delete(frame.id) && frame.result) frame.result = { user: { sessionId: 'pi' }, serverInfo: { name: 'pi', version: 'fixture' } };
  process.stdout.write(JSON.stringify(frame) + '\\n');
});
require('node:readline').createInterface({ input: process.stdin }).on('line', line => {
  const { id, method } = JSON.parse(line);
  if (method === 'initialize') waiting.add(id);
  if (method === 'thread/start') return require('node:fs').writeFileSync(${JSON.stringify(asked)}, '');
  child.stdin.write(line + '\\n');
});
process.stdin.on('end', () => child.stdin.end());
`, { mode: 0o700 });
    const transports: ReturnType<typeof createRunnerdCodexTransport>[] = [];
    const heartbeat = heartbeatService(db, { nativeSessionBackendFactory: next => createNativeSessionBackend(next, {
      runnerInstanceId: native.runnerInstanceId, codexTransportFactory: () => {
        const bundle = createRunnerdCodexTransport({ provider: "pi_rpc", piProxyPath: proxy, piRpcModel: "example/model", codexCommand: fakeCodexAppServer, codexArgs: [],
          runnerBinary: defaultCapabilityRunnerdBinary(), stateDirectory: join(root, "runner"), sandboxDiskRestoring: () => true,
          lifecyclePolicy: next.session.lifecyclePolicy, prpIdentity: { runnerInstanceId: native.runnerInstanceId, environmentLeaseId: native.environmentLeaseId,
            runId, normalizedSessionId: native.normalizedSessionId, turnId: native.turnId, itemId: native.itemId },
          controlPlaneRegistration: authority => registerRunnerPrpAuthority({ companyId, runId, authority }) });
        transports.push(bundle);
        return bundle.transport;
      } }) });
    const app = express();
    app.use(express.json());
    app.use((req, _res, next) => { req.actor = { type: "board", source: "session", userId: person, companyIds: [companyId], isInstanceAdmin: false } as never; next(); });
    app.use("/api", agentRoutes(db));
    app.use(errorHandler);
    try {
      await heartbeat.recoverNativeRunsAfterRestart(new Date(), [runId]);
      await waitForCondition("the next server asks Pi for a conversation", async () => existsSync(asked), 30_000);
      const [owner] = await db.select().from(nativeRunFinalizations).where(eq(nativeRunFinalizations.runId, runId));
      const pressed = performance.now(), answer = await request(app).post(`/api/heartbeat-runs/${runId}/cancel`).send({}), answered = performance.now() - pressed;
      await heartbeat.drainActiveRunExecutions();
      const ended = performance.now() - pressed, [run] = await db.select().from(heartbeatRuns).where(eq(heartbeatRuns.id, runId));
      expect({ status: answer.status, answered: answered < 20_000, ended: ended < 25_000, run: run!.status, by: run!.resultJson?.cancelledByUserId },
        `${Math.round(answered)} ms, ${Math.round(ended)} ms, recovery ${owner?.recoveryState}, ${JSON.stringify(answer.body).slice(0, 300)}, ${run!.error}`)
        .toEqual({ status: 200, answered: true, ended: true, run: "cancelled", by: person });
    } finally {
      await Promise.allSettled(transports.map(bundle => bundle.transport.close()));
      await db.$client.end();
    }
  }, 240_000);
});
