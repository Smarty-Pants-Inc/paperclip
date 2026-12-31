import { randomUUID } from "node:crypto";
import { copyFile, mkdir, readFile, writeFile } from "node:fs/promises";
import { join } from "node:path";
import { eq } from "drizzle-orm";
import { expect } from "vitest";
import { completionContracts, heartbeatRunEvents, heartbeatRuns, issues, nativeRunFinalizations } from "@paperclipai/db";
import type { NativeExecutionInputV1, NativeSessionBackend } from "@paperclipai/paperclip-runner";
import { createNativeSessionBackend, createRunnerdCodexTransport } from "../../vendor/paperclip-runner/index.js";
import { describeEmbeddedPostgres, fakeCodexAppServer, nativeRestartFixture, processAlive, realProcessIt } from "../../__tests__/helpers/native-restart.js";
import { createRunPreparationTiming, drainRunPreparationPhases } from "../execution-preparation-timing.js";
import { appendHeartbeatRunEvent } from "../heartbeat-run-events.js";
import { NativeSessionDiagnostics } from "./native-session-diagnostics.js";
import { retireNativeRunnerIncarnation } from "./native-runner-retirement.js";
import { closeIdleWarmNativeSessionsForRestart, executePaperclipNativeSession, readNativeSessionIdleWork, reserveWarmNativeInstructionDirectory } from "./native-session-executor.js";
import { prepareNativeHeartbeatRun } from "./prepare-native-run.js";

// Real Core, Runner, PRP socket, coordinator and span writer. The provider is the
// Runner's protocol fixture, launched as the Pi proxy instead of a paid model.
describeEmbeddedPostgres("retiring a warm Runner on the next run's path", () => {
  const fixture = nativeRestartFixture();
  realProcessIt.each(["configuration_changed", "environment_runs_per_turn", "canonical-edit", "replaced-environment", "refused-stop"])(
    "persists successor timings for %s", async road => {
      const first = await fixture.seedRun(road);
      const { db, issueId, runId: previousRunId, native } = first;
      const { companyId, agentId, runtimeRoot } = fixture.current;
      const root = join(runtimeRoot, previousRunId);
      await mkdir(root);
      const proxy = join(root, "pi-proxy"), report = join(root, "result.json");
      await writeFile(proxy, `#!/bin/sh\nexec '${fakeCodexAppServer}' --state-file '${root}/state.json' --durable-turn-ids --terminal-result-file '${report}'\n`, { mode: 0o700 });
      const [contract] = await db.select().from(completionContracts).where(eq(completionContracts.issueId, issueId));
      const executionFor = (runId: string, perTurn: boolean): NativeExecutionInputV1 => ({
        schema: "paperclip.native-execution-input.v1",
        binding: { companyId, agentId, issueId, runId, executionWorkspaceId: runId },
        provider: { kind: "pi_rpc", model: "example/model" },
        task: { identifier: issueId, title: "Trace a successor", description: null, prompt: "Finish the task.", workMode: "standard" },
        workspace: { cwd: root, repoUrl: null, repoRef: null, branchName: null },
        session: { normalizedSessionId: native.normalizedSessionId, driverKind: "pi_rpc", protocolVersion: 1,
          lifecyclePolicy: perTurn ? { mode: "per_turn", idleTimeoutMs: null } : { mode: "warm", idleTimeoutMs: 60_000 } },
        completionContract: { id: contract!.id, sha256: contract!.canonicalSha256, schemaVersion: "paperclip.completion-contract.v1",
          contract: { ...contract!.contractJson, revision: String(contract!.revision) } } as NativeExecutionInputV1["completionContract"],
        interactionResponses: [], credentialBindings: [],
      });
      const successorId = randomUUID();
      const initial = executionFor(previousRunId, false);
      await writeFile(report, JSON.stringify({ schema: "paperclip.run_result.v1", reportedWorkDisposition: "done", summary: "Completed.",
        completionClaim: { contractRevision: initial.completionContract.contract.revision, objectiveSatisfied: true,
          criteria: initial.completionContract.contract.criteria.map(c => ({ criterionId: c.id, status: "satisfied", evidenceRefs: [] })), remainingWork: [] },
        evidence: [], verification: [], artifacts: [], attentionRequests: [] }));
      const canonical = join(root, "instructions"), working = join(root, "working");
      await writeFile(canonical, "First instructions");
      await copyFile(canonical, working);
      const unchanged = async () => (await readFile(working)).equals(await readFile(canonical));
      const preAdmission = road === "canonical-edit" || road === "replaced-environment";
      const refused = road === "refused-stop";
      const transports: ReturnType<typeof createRunnerdCodexTransport>[] = [];
      let stopAllowed: boolean | undefined;
      let paused: number | null = null;
      const execute = async (execution: NativeExecutionInputV1, ids: typeof native, preparationSpans = drainRunPreparationPhases(execution.binding.runId)) => {
        const runId = execution === initial ? previousRunId : successorId;
        const owner = { companyId, runId, sessionScope: native.normalizedSessionId };
        const diagnostics = new NativeSessionDiagnostics(owner, owner, () => {}, () => {});
        const newRoot = runId !== previousRunId && (refused || road === "environment_runs_per_turn");
        const options = fixture.transportOptions({ ...first, runId, native: ids }, join(root, newRoot ? runId : "session"));
        const runner = createRunnerdCodexTransport({ ...options, provider: "pi_rpc", piProxyPath: proxy, piRpcModel: "example/model",
          lifecyclePolicy: execution.session.lifecyclePolicy,
          // Only the frozen Runner has to run out of time. The others stop within the product's own bound, also on a busy machine.
          ...(refused ? { closeGraceMs: 1000 } : {}),
          onCloseTimings: timings => diagnostics.closeTimings(timings),
          controlPlaneRegistration: async authority => {
            const registration = await options.controlPlaneRegistration(authority);
            if (!refused || runId !== previousRunId) return registration;
            return { ...registration, retireRunner: async () => {
              const [row] = await db.select().from(nativeRunFinalizations).where(eq(nativeRunFinalizations.runId, runId));
              stopAllowed = await retireNativeRunnerIncarnation(db, { companyId, issueId, authorityRunId: runId,
                bootId: row!.controllerBootId!, generation: row!.controllerGeneration - 1, leaseOwner: "old-owner" }, ids.runnerInstanceId, null);
              return stopAllowed;
            } };
          },
        });
        transports.push(runner);
        const driver = createNativeSessionBackend(execution, { runnerInstanceId: ids.runnerInstanceId, codexTransportFactory: () => runner.transport });
        const backend: NativeSessionBackend = runId !== previousRunId ? driver : {
          descriptor: () => driver.descriptor(),
          async openSession(request) {
            const session = await driver.openSession(request);
            diagnostics.bind(session);
            return session;
          },
        };
        const [prepared] = await db.select().from(heartbeatRuns).where(eq(heartbeatRuns.id, runId));
        await db.update(heartbeatRuns).set({ runnerProfileJson: { ...prepared!.runnerProfileJson, nativeExecutionInput: execution } })
          .where(eq(heartbeatRuns.id, runId));
        const result = await executePaperclipNativeSession({ db, execution, backend, runnerInstanceId: ids.runnerInstanceId,
          preparationSpans, refreshTools: runId !== previousRunId, turnTimeoutMs: 15_000,
          instructionWorkingCopy: runId === previousRunId ? { runId, root, checkpointWarm: unchanged, hasChanges: async () => !await unchanged(),
            // The run log omits retirements under 50 ms. For pre-admission stops, collect new entries
            // across 16 notes, measuring after each copy because a fixed file count can finish too fast.
            collectStopped: async () => {
              if (preAdmission) {
                const startedAt = Date.now();
                let entry = 0;
                do {
                  const note = join(root, `note-${entry % 16}.md`);
                  await writeFile(note, `Entry ${entry}\n`, { flag: "a" });
                  await copyFile(note, `${note}.collected`);
                  entry++;
                } while (Date.now() - startedAt < 50);
              }
              await copyFile(working, join(root, "collected"));
            } } : undefined,
          onSpanEvent: async event => { await appendHeartbeatRunEvent(db, { ...event, companyId, agentId, runId }); },
        });
        expect(result.exitCode).toBe(0);
      };
      try {
        await execute(initial, native);
        expect(readNativeSessionIdleWork()).toBe("present");
        await db.update(heartbeatRuns).set({ status: "succeeded", finishedAt: new Date() }).where(eq(heartbeatRuns.id, previousRunId));
        await db.update(nativeRunFinalizations).set({ phase: "committed", leaseOwner: null, leaseExpiresAt: null })
          .where(eq(nativeRunFinalizations.runId, previousRunId));
        const runId = successorId;
        const [run] = await db.insert(heartbeatRuns).values({ id: runId, companyId, agentId, status: "running", runtimeMode: "native",
          nativeIssueId: issueId, nativeSessionId: native.normalizedSessionId, runnerInstanceId: native.runnerInstanceId,
          completionContractId: contract!.id, invocationSource: "assignment", contextSnapshot: { issueId } }).returning();
        await db.update(issues).set({ executionRunId: runId }).where(eq(issues.id, issueId));
        const next = await prepareNativeHeartbeatRun({ db, run: run!, issue: { id: issueId, title: "Trace a successor", description: null,
          reviewPolicy: null }, environmentLeaseId: native.environmentLeaseId });
        await db.insert(nativeRunFinalizations).values({ runId, companyId, issueId, phase: "observed" });
        if (preAdmission) {
          if (road === "canonical-edit") await writeFile(canonical, "Changed instructions");
          const reservation = await createRunPreparationTiming(runId)("instructions", () => reserveWarmNativeInstructionDirectory({
            companyId, agentId, runId, previousRunId, canReuse: unchanged,
            ...(road === "replaced-environment" ? { target: { kind: "local" as const, environmentId: randomUUID() }, observabilityCompatibilityKey: randomUUID() } : {}),
          }));
          expect(reservation).toBeNull();
          expect(readNativeSessionIdleWork()).toBe("none");
        }
        if (refused) {
          paused = transports[0]!.evidence().runnerPid;
          if (!paused) throw new Error("Missing local Runner");
          process.kill(paused, "SIGSTOP");
        }
        const successor = execute(executionFor(runId, road === "environment_runs_per_turn"), next);
        // The old owner still has the only live Runner. A second local state root cannot resume it.
        if (refused) await expect(successor).rejects.toThrow("PRP provider resume state is unavailable");
        else await successor;
        const rows = await db.select().from(heartbeatRunEvents).where(eq(heartbeatRunEvents.runId, runId)).orderBy(heartbeatRunEvents.seq);
        const events = rows.filter(r => r.eventType === "native.warm_predecessor_closed");
        const spans = rows.filter(r => r.eventType === "run.performance.span").map(r => r.payload!);
        const span = (name: string) => spans.find(s => s.span === name);
        const measured = span("task.provider_session.measured");
        const evidence = { road, runId, measured, spans: spans.filter(s => String(s.span).includes("warm_predecessor")),
          events: events.map(e => e.payload), ...(refused ? { stopAllowed, alive: processAlive(paused) } : {}) };
        process.stdout.write(`RETIREMENT ${JSON.stringify(evidence)}\n`);
        expect(measured).toBeDefined();
        const prior = await db.select({ type: heartbeatRunEvents.eventType }).from(heartbeatRunEvents)
          .where(eq(heartbeatRunEvents.runId, previousRunId));
        expect(prior.some(r => r.type === "native.warm_predecessor_closed")).toBe(false);
        if (preAdmission) {
          expect(span("execution.warm_predecessor_retire")).toMatchObject({
            reason: "managed agent files changed or environment replaced",
            detail: road === "canonical-edit" ? "files_not_reusable" : "observability_changed,target_changed",
          });
          expect(events).toHaveLength(0);
          return;
        }
        if (refused) {
          expect(stopAllowed).toBe(false);
          expect(processAlive(paused)).toBe(true);
          expect(events).toHaveLength(0);
        } else {
          expect(events).toHaveLength(1);
          expect(events[0]).toMatchObject({ companyId, agentId, runId, payload: { road, closeTimingsMs: { totalMs: expect.any(Number) } } });
          if (road === "configuration_changed") {
            expect(events[0]!.payload!.causes).toEqual(["refresh_tools", "process_config"]);
            expect(events[0]!.payload!.changedParts).toEqual(["instructionRoot"]);
          }
          const timings = Object.entries(events[0]!.payload!.closeTimingsMs as Record<string, number>);
          expect(timings.length).toBeLessThanOrEqual(32);
          expect(timings.every(([key, value]) => /^[A-Za-z]{1,40}$/.test(key) && Number.isInteger(value) && value >= 0)).toBe(true);
        }
        const retirement = "native.controller.warm_predecessor_retire";
        const parent = span(retirement)!;
        expect(parent).toMatchObject({ parentSpan: "task.provider_session", outcome: "ok" });
        expect(Number(parent.startOffsetMs)).toBeGreaterThanOrEqual(0);
        expect(Number(parent.startOffsetMs) + Number(parent.durationMs)).toBeLessThanOrEqual(Number(measured!.durationMs));
        for (const child of ["close", "instruction_collection"]) {
          const step = span(`native.controller.warm_predecessor_${child}`)!;
          expect(step).toMatchObject({ parentSpan: retirement, outcome: "ok" });
          expect(Number(step.startOffsetMs)).toBeGreaterThanOrEqual(Number(parent.startOffsetMs));
          expect(Number(step.startOffsetMs) + Number(step.durationMs)).toBeLessThanOrEqual(Number(parent.startOffsetMs) + Number(parent.durationMs));
        }
      } finally {
        if (paused && processAlive(paused)) { process.kill(paused, "SIGCONT"); process.kill(paused, "SIGTERM"); }
        await closeIdleWarmNativeSessionsForRestart();
        for (const runner of transports) await runner.transport.close();
      }
    }, 60_000);
});
