import { readFile, rm, writeFile } from "node:fs/promises";
import { join } from "node:path";
import { and, eq, sql } from "drizzle-orm";
import { afterEach, beforeEach, expect, it, vi } from "vitest";
import { heartbeatRunEvents, heartbeatRuns } from "@paperclipai/db";
import { createDeliveryWorkCoordinator } from "../services/delivery-work-coordinator.js";
import { registerNativeCancellationDelivery } from "../services/native-runtime/native-cancellation-delivery.js";
import { deliverOwnedPersonStops, personStopsHeldHere } from "../services/native-runtime/native-person-stop-delivery.js";
import { currentNativeControllerIdentity } from "../services/native-runtime/native-restart-recovery.js";
import { piConversationFixture } from "./helpers/pi-crash-continuation.fork.js";

beforeEach(() => { vi.stubEnv("PAPERCLIP_CROSS_PROCESS_WORK", undefined); });
const open = piConversationFixture();
type Task = Awaited<ReturnType<typeof open>>;
const active: { t: Task; id: string }[] = [];
afterEach(async () => {
  for (const { t, id } of active) {
    personStopsHeldHere.delete(id);
    await writeFile(t.mode, "ok");
    await rm(join(t.root, "hold-start"), { force: true });
    const run = (await t.runs()).find(row => row.id === id);
    if (run?.status === "running" || run?.status === "queued") await t.heartbeat.cancelRun(id, "End fixture");
  }
  for (const { t } of active.splice(0)) {
    await t.drain();
    await t.db.$client.end();
  }
  vi.unstubAllEnvs();
});

async function turn(t: Task, state: "inherited" | "starting" | "held here" | "working") {
  const { db, heartbeat, agentId, issueId } = t;
  const gate = join(t.root, "hold-start"), interruptLog = join(t.root, "interrupts");
  if (state === "starting") await writeFile(gate, "");
  await writeFile(interruptLog, "");
  await writeFile(t.mode, "hold");
  const run = await heartbeat.wakeup(agentId, { source: "on_demand", triggerDetail: "manual", reason: "manual",
    payload: { issueId }, contextSnapshot: { issueId, taskId: issueId } });
  const id = run!.id;
  active.push({ t, id });
  await heartbeat.resumeQueuedRuns();
  const started = async () => (await db.select({ turnId: sql<string>`${heartbeatRunEvents.payload} #>> '{prpEvent,turnId}'` })
    .from(heartbeatRunEvents).where(and(eq(heartbeatRunEvents.runId, id), eq(heartbeatRunEvents.eventType, "turn.started"),
      sql`${heartbeatRunEvents.payload} #>> '{prpEvent,turnId}' is not null`)))[0]?.turnId;
  if (state === "starting") await expect.poll(t.inputs, { timeout: 15_000 }).toHaveLength(2);
  else await expect.poll(started, { timeout: 15_000 }).toBeTruthy();

  if (state === "held here") personStopsHeldHere.add(id);
  if (state !== "working") {
    const at = new Date().toISOString();
    const mark = { personStop: { requestedAt: at, userId: t.owner }, personStopHeld: { pressedAt: at, userId: t.owner } };
    await db.update(heartbeatRuns).set({ resultJson: sql`coalesce(${heartbeatRuns.resultJson}, '{}'::jsonb) || ${JSON.stringify(mark)}::jsonb` })
      .where(eq(heartbeatRuns.id, id));
  }
  return { db, id, gate, started, interrupts: () => readFile(interruptLog, "utf8") };
}

async function deliver(stopped: Awaited<ReturnType<typeof turn>>, waiting = false) {
  const { db, id, started, interrupts } = stopped;
  const errors: unknown[] = [];
  const coordinator = createDeliveryWorkCoordinator({ owner: db, canRun: () => true, onError: error => errors.push(error) });
  const worker = registerNativeCancellationDelivery(db, coordinator, { onlyHeldStops: true });
  try {
    await worker.ready;
    if (waiting) {
      expect(await deliverOwnedPersonStops(db, [id], (await currentNativeControllerIdentity()).bootId, new AbortController().signal)).toBe(true);
      expect(await started()).toBeUndefined();
      expect(await interrupts()).toBe("");
      await rm(stopped.gate);
    }
    await expect.poll(async () => {
      const [row] = await db.select().from(heartbeatRuns).where(eq(heartbeatRuns.id, id));
      return row?.resultJson?.personStopAttempts;
    }, { timeout: 15_000 }).toMatchObject([{ state: "acknowledged" }]);
    expect(await interrupts()).toBe(`${await started()}\n`);
    expect(errors).toEqual([]);
  } finally {
    await worker.stop();
    await coordinator.stop();
  }
}

it("ends the turn that the held Stop of the server before it was for", async () => {
  await deliver(await turn(await open(), "inherited"));
});

it("waits for the turn when it hasn't begun, and ends it then", async () => {
  await deliver(await turn(await open(), "starting"), true);
});

it.each(["held here", "working"] as const)("leaves a turn alone when it is %s", async state => {
  const a = await open(), b = await open();
  const untouched = await turn(a, state);
  await deliver(await turn(b, "inherited"));
  expect(await untouched.interrupts()).toBe("");
});
