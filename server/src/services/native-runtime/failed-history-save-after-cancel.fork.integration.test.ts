import { randomUUID } from "node:crypto";
import { existsSync } from "node:fs";
import { mkdir, writeFile } from "node:fs/promises";
import { join } from "node:path";
import { and, eq } from "drizzle-orm";
import express from "express";
import request from "supertest";
import { expect } from "vitest";
import { agents, authUsers, companies, companyMemberships, createDb, heartbeatRuns, issues, nativeRunFinalizations } from "@paperclipai/db";
import { describeEmbeddedPostgres, fakeCodexAppServer, nativeRestartFixture, realProcessIt, waitForCondition } from "../../__tests__/helpers/native-restart.js";
import { createNativeSessionBackend, createRunnerdCodexTransport, defaultCapabilityRunnerdBinary } from "../../vendor/paperclip-runner/index.js";
import { registerRunnerPrpAuthority } from "../../realtime/runner-prp-ws.js";
import { errorHandler } from "../../middleware/index.js";
import { agentRoutes } from "../../routes/agents.js";
import { heartbeatService } from "../heartbeat.js";

// Fork suite. The system cancels a run while its agent writes, and the Pi driver then can't save the conversation's history.
// Real: Postgres, heartbeat, native executor, Runner daemon and its protocol, the board's routes. Made up: Pi's command with
// its model. After the cancel it sends what the installed driver can still send, in the driver's own frames and order.
const FIRST = "made-up text from before the cancel";
const LATE = "made-up text from after the cancel";
/** The two lines the installed driver sent for a store that was down after the cancel: codes, ids and numbers. */
const failures = (runId: string) => [
  `pi_history_deadline:fence_expired run=${runId} fenceMs=8000 childResultsMs=0 cutMs=0 claimWaitMs=7992 inFlight=null inFlightMs=null `
    + "inFlightAttempt=null waiting=backoff waitingFor=part waitingMs=0 turnReplays=0",
  `pi_history_boundary:unsettled_cancelled run=${runId}`,
];

/** The made-up Pi command. It writes one piece, then holds the turn until it is told to stop. */
const command = (started: string, after: object[]) => `#!${process.execPath}
const { writeFileSync } = require("node:fs");
const { createInterface } = require("node:readline");
const send = frame => process.stdout.write(JSON.stringify(frame) + "\\n");
const threadId = "made-up-thread", turnId = "made-up-turn", itemId = turnId + ":m1:b0";
const text = delta => send({ method: "item/agentMessage/delta", params: { threadId, turnId, itemId, delta, text: delta, kind: "agentMessage", channel: "commentary",
  item: { id: itemId, type: "agentMessage", text: delta, channel: "commentary", phase: "commentary" } } });
createInterface({ input: process.stdin }).on("line", line => {
  const { id, method, params = {} } = JSON.parse(line);
  if (!method || id === undefined) return;
  if (method === "initialize") send({ id, result: { user: { sessionId: "pi" }, serverInfo: { name: "pi", version: "made-up" } } });
  else if (method === "thread/start") send({ id, result: { thread: { id: threadId, sessionId: threadId, cwd: params.cwd }, model: params.model } });
  else if (method === "thread/read") send({ id, result: { thread: { id: threadId, turns: [{ id: turnId, status: "inProgress" }] } } });
  else if (method === "turn/start") {
    send({ id, result: { turn: { id: turnId, status: "inProgress" } } });
    send({ method: "turn/started", params: { threadId, turnId, turn: { id: turnId, status: "inProgress" } } });
    text(${JSON.stringify(FIRST)});
    writeFileSync(${JSON.stringify(started)}, "");
  } else if (method === "turn/interrupt") {
    send({ id, result: { abort: { type: "response", command: "abort", success: true } } });
    text(${JSON.stringify(LATE)});
    for (const warning of ${JSON.stringify(after)}) send({ method: "warning", params: { threadId, ...warning } });
    send({ method: "turn/completed", params: { threadId, turnId, turn: { id: turnId, status: "cancelled" } } });
  } else send({ id, error: { code: -32601, message: "Unsupported Pi proxy method" } });
}).on("close", () => process.exit(0));
`;

describeEmbeddedPostgres("a history save that fails after a system cancel (fork)", () => {
  const fixture = nativeRestartFixture();

  /** One run, cancelled by the system while its agent writes. `after`: the driver's warnings between the stop and the turn's end. */
  async function cancelledRun(after: (runId: string) => object[]) {
    const { companyId, runtimeRoot, temporary } = fixture.current;
    const db = createDb(temporary.connectionString);
    const agentId = randomUUID(), issueId = randomUUID(), owner = randomUUID();
    const root = join(runtimeRoot, issueId), pi = join(root, "pi-command"), started = join(root, "started");
    await mkdir(root, { recursive: true });
    await db.insert(authUsers).values({ id: owner, name: "Owner", email: `${owner}@example.test`, emailVerified: true, createdAt: new Date(), updatedAt: new Date() });
    await db.insert(companyMemberships).values({ companyId, principalId: owner, principalType: "user", status: "active", membershipRole: "owner" });
    await db.update(companies).set({ defaultResponsibleUserId: owner }).where(eq(companies.id, companyId));
    await db.insert(agents).values({ id: agentId, companyId, name: "Worker", role: "engineer", status: "active", adapterType: "paperclip_runner",
      adapterConfig: { provider: "pi_rpc", model: "example/model", lifecycleMode: "per_turn" }, runtimeConfig: {}, permissions: {} });
    await db.insert(issues).values({ id: issueId, companyId, title: "Write a made-up answer", status: "in_progress", priority: "medium",
      assigneeAgentId: agentId, responsibleUserId: owner, createdByUserId: owner });
    const transports: ReturnType<typeof createRunnerdCodexTransport>[] = [];
    const heartbeat = heartbeatService(db, { nativeSessionBackendFactory: execution => {
      const { runId } = execution.binding;
      const backend = (async () => {
        const [run] = await db.select().from(heartbeatRuns).where(and(eq(heartbeatRuns.companyId, companyId), eq(heartbeatRuns.id, runId)));
        await writeFile(pi, command(started, after(runId)), { mode: 0o700 });
        return createNativeSessionBackend(execution, { runnerInstanceId: run!.runnerInstanceId!, codexTransportFactory: () => {
          const bundle = createRunnerdCodexTransport({ provider: "pi_rpc", piProxyPath: pi, piRpcModel: "example/model", codexCommand: fakeCodexAppServer,
            runnerBinary: defaultCapabilityRunnerdBinary(), codexArgs: [], stateDirectory: join(root, "session"), lifecyclePolicy: execution.session.lifecyclePolicy,
            prpIdentity: { runnerInstanceId: run!.runnerInstanceId!, environmentLeaseId: execution.binding.executionWorkspaceId!, runId,
              normalizedSessionId: execution.session.normalizedSessionId!, turnId: `turn-${runId}`, itemId: `item-${runId}` },
            controlPlaneRegistration: authority => registerRunnerPrpAuthority({ companyId, runId, authority }) });
          transports.push(bundle);
          return bundle.transport;
        } });
      })();
      return { descriptor: async () => (await backend).descriptor(), openSession: async input => (await backend).openSession(input) };
    } });
    // The board's own routes, as the person who owns the company.
    const app = express();
    app.use((req, _res, next) => {
      req.actor = { type: "board", source: "session", userId: owner, companyIds: [companyId], isInstanceAdmin: false,
        memberships: [{ companyId, membershipRole: "owner", status: "active" }] } as never;
      next();
    });
    app.use("/api", agentRoutes(db));
    app.use(errorHandler);
    const events = async (runId: string) => {
      const response = await request(app).get(`/api/heartbeat-runs/${runId}/events`).query({ afterSeq: 0, limit: 1000 });
      expect(response.status).toBe(200);
      return response.body as { eventType: string; payload: { prpEvent?: { payload?: { category?: string; severity?: string; userActionable?: boolean; summary?: string } } } | null }[];
    };
    try {
      const waking = heartbeat.wakeup(agentId, { source: "on_demand", triggerDetail: "manual", reason: "manual", payload: { issueId },
        contextSnapshot: { issueId, taskId: issueId } });
      void waking.catch(() => undefined);
      await waitForCondition("the agent to be writing", () => existsSync(started), 60_000);
      const [{ id: runId }] = await db.select({ id: heartbeatRuns.id }).from(heartbeatRuns)
        .where(and(eq(heartbeatRuns.companyId, companyId), eq(heartbeatRuns.agentId, agentId))) as [{ id: string }];
      await waitForCondition("its text saved", async () => JSON.stringify(await events(runId)).includes(FIRST), 30_000);
      // As every system cause does it.
      expect(await heartbeat.cancelRun(runId, "Made-up system cancel")).toMatchObject({ id: runId, status: "cancelled" });
      await waking;
      await heartbeat.drainActiveRunExecutions();
      const [run] = await db.select().from(heartbeatRuns).where(and(eq(heartbeatRuns.companyId, companyId), eq(heartbeatRuns.id, runId)));
      const [finalization] = await db.select().from(nativeRunFinalizations)
        .where(and(eq(nativeRunFinalizations.companyId, companyId), eq(nativeRunFinalizations.runId, runId)));
      const [issue] = await db.select().from(issues).where(and(eq(issues.companyId, companyId), eq(issues.id, issueId)));
      const said = await events(runId);
      return { runId, said, notices: said.filter(event => event.eventType === "provider.notice.recorded").map(event => event.payload?.prpEvent?.payload ?? {}),
        end: { status: run!.status, errorCode: run!.errorCode, error: run!.error, cancellation: (run!.resultJson?.nativeCancellation as { dispatchState?: string } | undefined)?.dispatchState,
          phase: finalization!.phase, failureCode: finalization!.failureCode, recoveryState: finalization!.recoveryState, result: finalization!.resultId,
          task: issue!.status, turn: said.filter(event => event.eventType.startsWith("turn.")).map(event => event.eventType) } };
    } finally {
      for (const bundle of transports) await bundle.transport.close().catch(() => undefined);
    }
  }

  realProcessIt("the cancelled run says that its history was not saved, and nothing else, and ends as it does without that", async () => {
    const failed = await cancelledRun(runId => [
      // Other warnings of the driver, and a failure line that carries text. None of them passes after the cancel.
      { code: "pi_extension_error", message: "made-up warning with text" },
      { code: "pi_history_unverified", message: `pi_history_unverified run=${runId}` },
      { code: "pi_history_failure", message: `pi_history_boundary:refused run=${runId} ${LATE}` },
      ...failures(runId).map(message => ({ code: "pi_history_failure", message, detail: { start: "new" } })),
    ]);
    const saved = await cancelledRun(() => []);

    // The chat draws a notice of a category it does not know only when a person can act on it. This one belongs in the run's record.
    expect(failed.notices.map(({ category, severity, userActionable, summary }) => ({ category, severity, userActionable, summary })), "what the run says of the failed save")
      .toEqual(failures(failed.runId).map(summary => ({ category: "pi_history_failure", severity: "warning", userActionable: false, summary })));
    expect(JSON.stringify(failed.said)).not.toContain(LATE);
    expect(JSON.stringify(failed.said)).not.toContain("made-up warning with text");
    // The save that worked says nothing, and both runs end the same way.
    expect(saved.notices).toEqual([]);
    expect(failed.end).toEqual(saved.end);
    expect(failed.end).toMatchObject({ status: "cancelled", errorCode: "cancelled", cancellation: "acknowledged", result: null });
  }, 240_000);
});
