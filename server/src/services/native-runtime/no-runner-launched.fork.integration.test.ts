import { randomUUID } from "node:crypto";
import { eq } from "drizzle-orm";
import { afterEach, expect, it } from "vitest";
import { heartbeatRunEvents, heartbeatRuns, nativeRunFinalizations } from "@paperclipai/db";
import { environmentSyncErrorData, JsonRpcCallError, PLUGIN_RPC_ERROR_CODES } from "@paperclipai/plugin-sdk";
import { describeEmbeddedPostgres, nativeRestartFixture } from "../../__tests__/helpers/native-restart.js";
import { isRefusedRead, isTransferFailure, launchTransferRepeat, launchTransportFailure, noteFailedTransfer, repeatTransfer } from "./launch-transport.fork.js";
import { addNoRunnerLaunched, runLaunchedNoRunner } from "./no-runner-launched.fork.js";

const refused = () => new JsonRpcCallError({ code: PLUGIN_RPC_ERROR_CODES.WORKER_ERROR, message: "Boat signed upload failed: the transfer was refused" });
const { delaysMs, limitMs } = launchTransferRepeat;
afterEach(() => { Object.assign(launchTransferRepeat, { delaysMs, limitMs }); });

it("repeats a refused transfer three times, and gives back the refusal itself", async () => {
  launchTransferRepeat.delaysMs = [1, 1, 1];
  let tries = 0;
  const last = refused();
  await expect(repeatTransfer(async () => { throw ++tries === 4 ? last : refused(); })).rejects.toBe(last);
  expect(tries).toBe(4);
  tries = 0;
  expect(await repeatTransfer(async () => { if (++tries < 3) throw refused(); return "through"; })).toBe("through");
});

it("does not begin a repeat after the limit, nor after a Stop", async () => {
  launchTransferRepeat.delaysMs = [50, 50, 50];
  let tries = 0;
  const work = async () => { tries++; throw refused(); };
  launchTransferRepeat.limitMs = 10;
  await expect(repeatTransfer(work)).rejects.toThrow("refused");
  expect(tries).toBe(1);
  launchTransferRepeat.limitMs = 600_000;
  launchTransferRepeat.delaysMs = [600_000];
  const stop = new AbortController();
  const waiting = repeatTransfer(work, stop.signal);
  stop.abort();
  await expect(waiting).rejects.toThrow("refused");
  expect(tries).toBe(2);
});

it("comes back no sooner than the provider asks for, and leaves a longer wait to the next run", async () => {
  launchTransferRepeat.delaysMs = [1, 1, 1];
  const asks = (retryAfterMs: number) => new JsonRpcCallError({ code: PLUGIN_RPC_ERROR_CODES.WORKER_ERROR, message: "refused",
    data: environmentSyncErrorData({ status: 429, retryAfterMs }) });
  let tries = 0;
  const since = Date.now();
  await repeatTransfer(async () => { if (++tries === 1) throw asks(200); });
  expect(Date.now() - since).toBeGreaterThanOrEqual(195);
  tries = 0;
  await expect(repeatTransfer(async () => { tries++; throw asks(120_000); })).rejects.toThrow("refused");
  expect(tries).toBe(1);
});

it("tells a failed transfer from an answer about the files", () => {
  expect(isTransferFailure(refused())).toBe(true);
  expect(isTransferFailure(Object.assign(new Error("runner_remote_staging_failed: full"), { code: "ENOSPC" }))).toBe(false);
  expect(isTransferFailure(new Error("runner_harness_state_mismatch: runner_identity"))).toBe(false);
  expect(isTransferFailure(Object.assign(new Error("ENOENT: no such file"), { code: "ENOENT", syscall: "open" }))).toBe(false);
  // A read has to say that it was refused: a saved state that can never be read must not hold the task in its conversation.
  const answered = (evidence: object) => new JsonRpcCallError({ code: PLUGIN_RPC_ERROR_CODES.WORKER_ERROR, message: "no",
    data: environmentSyncErrorData(evidence) });
  for (const passing of [refused(), answered({ status: 429 }), answered({ status: 503 }), answered({ code: "ECONNRESET" })])
    expect(isRefusedRead(passing)).toBe(true);
  for (const lasting of [new SyntaxError("Unexpected token"), new Error("Boat sync command failed (exit 2, timedOut false)"),
    answered({ status: 404 }), answered({ exitCode: 2 })]) expect(isRefusedRead(lasting)).toBe(false);
  // By the transfer that threw it, never by its words.
  const failed = refused();
  expect(launchTransportFailure(new Error("resume failed", { cause: failed }))).toBeNull();
  noteFailedTransfer(failed, "upload");
  expect(launchTransportFailure(new Error("resume failed", { cause: failed }))).toBe("upload");
});

describeEmbeddedPostgres("the record that no try of a run launched a Runner", () => {
  const fixture = nativeRestartFixture();
  /** A run that failed `attempt` times, with the given causes on record. */
  async function failed(attempt: number, causes: ("upload" | "download" | "address")[], of?: string) {
    const { companyId } = fixture.current, { db, runId } = await fixture.seedRun(randomUUID());
    let record: unknown;
    for (const [index, cause] of causes.entries()) record = addNoRunnerLaunched(record, { runId: of ?? runId, attempt: index + 1, cause });
    const detail = { providerEventsExist: false, noRunnerLaunched: record };
    await db.update(nativeRunFinalizations).set({ phase: "terminal_failure", attempt, leaseOwner: null, leaseExpiresAt: null, failureDetail: detail })
      .where(eq(nativeRunFinalizations.runId, runId));
    await db.update(heartbeatRuns).set({ status: "failed", finishedAt: new Date(), processPid: null, processGroupId: null, processStartedAt: null })
      .where(eq(heartbeatRuns.id, runId));
    const run = { companyId, runId };
    return { db, run, detail, proven: () => runLaunchedNoRunner(db, run) };
  }

  it("covers a run only when it names every try", async () => {
    const whole = await failed(3, ["address", "download", "upload"]);
    expect(await whole.proven()).toBe(true);
    const gap = await failed(3, ["address", "upload"]);
    expect(await gap.proven(), "one try is not on record").toBe(false);
    expect(addNoRunnerLaunched(gap.detail.noRunnerLaunched, { runId: gap.run.runId, attempt: 4, cause: "upload" }), "and no later try mends it").toBeNull();
    expect(await (await failed(1, ["upload"], randomUUID())).proven(), "another run's record").toBe(false);
    expect(await (await failed(1, [])).proven(), "no record").toBe(false);
  }, 60_000);

  it("has no force once the run names a process of its own, an owner or a provider event", async () => {
    const own = await failed(1, ["upload"]);
    await own.db.insert(heartbeatRunEvents).values({ companyId: own.run.companyId, runId: own.run.runId,
      agentId: fixture.current.agentId, seq: 900, eventType: "native.process_identity_recorded" });
    expect(await own.proven()).toBe(false);
    const foreign = await failed(1, ["upload"]);
    await foreign.db.update(heartbeatRuns).set({ processPid: 4_000_001, processStartedAt: new Date() }).where(eq(heartbeatRuns.id, foreign.run.runId));
    expect(await foreign.proven(), "a process that no earlier run of the session names").toBe(false);
    const held = await failed(1, ["upload"]);
    await held.db.update(nativeRunFinalizations).set({ leaseOwner: "somebody" }).where(eq(nativeRunFinalizations.runId, held.run.runId));
    expect(await held.proven()).toBe(false);
    const worked = await failed(1, ["upload"]);
    await worked.db.update(nativeRunFinalizations).set({ failureDetail: { ...worked.detail, providerEventsExist: true } })
      .where(eq(nativeRunFinalizations.runId, worked.run.runId));
    expect(await worked.proven()).toBe(false);
  }, 60_000);
});
