// Fork: a person presses Stop before the first turn is known, and is told that the Stop is taken. The server waits for that turn in its own memory.
// When it goes away meanwhile, the next server takes over the run and has to end the turn, also when it is the only one. PostgreSQL, the run's
// records, its owner and the delivery pass are real; the provider is a stand-in.
import { randomUUID } from "node:crypto";
import { eq } from "drizzle-orm";
import { afterAll, afterEach, beforeAll, expect, it, vi } from "vitest";
import { agents, companies, createDb, heartbeatRunEvents, heartbeatRuns, issues, nativeRunFinalizations } from "@paperclipai/db";
import { createDeliveryWorkCoordinator } from "../services/delivery-work-coordinator.js";
import { setNativeExecutionActive } from "../services/native-runtime/native-active-runs.js";
import { registerNativeCancellationDelivery } from "../services/native-runtime/native-cancellation-delivery.js";
import { notifyNativeCommandOwnerAttached } from "../services/native-runtime/native-command-delivery.js";
import { personStopsHeldHere } from "../services/native-runtime/native-person-stop-delivery.js";
import { currentNativeControllerIdentity } from "../services/native-runtime/native-restart-recovery.js";
import { startEmbeddedPostgresTestDatabase } from "./helpers/embedded-postgres.js";

const provider = vi.hoisted(() => ({ attached: new Set<string>(), interrupts: [] as string[] }));
vi.mock("../services/native-runtime/native-session-executor.js", () => ({
  interruptAttachedPersonTurn: async (runId: string, turnId: string, claim: () => Promise<boolean>) => {
    if (!provider.attached.has(runId) || !await claim()) return undefined;
    provider.interrupts.push(`${runId} ${turnId}`);
    return { turnId };
  },
}));

let database: Awaited<ReturnType<typeof startEmbeddedPostgresTestDatabase>>, db: ReturnType<typeof createDb>;
let coordinator: ReturnType<typeof createDeliveryWorkCoordinator>, worker: ReturnType<typeof registerNativeCancellationDelivery>;
const companyId = randomUUID(), agentId = randomUUID(), errors: unknown[] = [], active: string[] = [];
beforeAll(async () => {
  vi.stubEnv("PAPERCLIP_CROSS_PROCESS_WORK", undefined);
  database = await startEmbeddedPostgresTestDatabase("held-stop-");
  db = createDb(database.connectionString);
  await db.insert(companies).values({ id: companyId, name: "Held Stop", issuePrefix: "HELD" });
  await db.insert(agents).values({ id: agentId, companyId, name: "Worker" });
  coordinator = createDeliveryWorkCoordinator({ owner: db, canRun: () => true, onError: error => errors.push(error) });
  worker = registerNativeCancellationDelivery(db, coordinator, { onlyHeldStops: true });
  await worker.ready;
}, 90_000);
afterEach(() => { for (const runId of active.splice(0)) setNativeExecutionActive(runId, false); });
afterAll(async () => {
  await worker?.stop();
  await coordinator?.stop();
  await db?.$client.end({ timeout: 1 });
  await database?.cleanup();
  vi.unstubAllEnvs();
});

const turnStarts = (runId: string) => db.insert(heartbeatRunEvents).values({ companyId, runId, agentId, seq: 1, eventType: "turn.started",
  payload: { prpEvent: { turnId: "turn-1", eventType: "turn.started" } } } as never);
/** A run that this server has taken over from the one before it. */
async function takenOver(options: { stop?: boolean; turn?: boolean; heldHere?: boolean; unsent?: boolean } = {}) {
  const runId = randomUUID(), issueId = randomUUID(), pressed = { userId: "person", at: new Date().toISOString() };
  await db.insert(issues).values({ id: issueId, companyId, title: "Stopped work", status: "in_progress" });
  await db.insert(heartbeatRuns).values({ id: runId, companyId, agentId, runtimeMode: "native", status: "running", nativeIssueId: issueId,
    // Unsent: the route had written the press, and its server went away before it could send it.
    resultJson: options.stop === false ? {} : options.unsent ? { personStop: { requestedAt: pressed.at, userId: pressed.userId, requestId: null, pending: [randomUUID()] } } : { personStop: { requestedAt: pressed.at, userId: pressed.userId }, personStopHeld: { pressedAt: pressed.at, userId: pressed.userId } } });
  await db.insert(nativeRunFinalizations).values({ runId, companyId, issueId, phase: "executing", controllerBootId: (await currentNativeControllerIdentity()).bootId,
    leaseOwner: "this-server", leaseExpiresAt: new Date(Date.now() + 120_000) });
  if (options.turn !== false) await turnStarts(runId);
  if (options.heldHere) personStopsHeldHere.add(runId);
  active.push(runId);
  setNativeExecutionActive(runId, true);
  return runId;
}
const attach = (runId: string) => { provider.attached.add(runId); notifyNativeCommandOwnerAttached(); };
const interrupts = (runId: string) => provider.interrupts.filter(entry => entry.startsWith(runId));
const attempts = async (runId: string) => ((await db.select().from(heartbeatRuns).where(eq(heartbeatRuns.id, runId)))[0]!.resultJson as { personStopAttempts?: { state: string }[] }).personStopAttempts?.map(attempt => attempt.state);

it("ends the turn that the held Stop of the server before it was for", async () => {
  const runId = await takenOver();
  attach(runId);
  await expect.poll(() => attempts(runId), { timeout: 15_000 }).toEqual(["acknowledged"]);
  expect(interrupts(runId)).toEqual([`${runId} turn-1`]);
  expect(errors).toEqual([]);
});

it("waits for the turn when it hasn't begun, and ends it then", async () => {
  const runId = await takenOver({ turn: false });
  attach(runId);
  await vi.waitFor(async () => expect((await db.select().from(heartbeatRuns).where(eq(heartbeatRuns.id, runId)))[0]!.status).toBe("running"));
  expect(interrupts(runId)).toEqual([]);
  await turnStarts(runId);
  await expect.poll(() => attempts(runId), { timeout: 15_000 }).toEqual(["acknowledged"]);
  expect(interrupts(runId)).toEqual([`${runId} turn-1`]);
});

const mark = async (runId: string) => ((await db.select().from(heartbeatRuns).where(eq(heartbeatRuns.id, runId)))[0]!.resultJson as { personStop?: object }).personStop;

it("ends the turn whose Stop was written and not yet sent when its server went away, also a later turn of the run", async () => {
  const first = await takenOver({ unsent: true }), later = await takenOver({ unsent: true });
  await db.insert(heartbeatRunEvents).values(["turn.completed", "turn.started"].map((eventType, index) => ({ companyId, runId: later, agentId, seq: index + 2, eventType,
    payload: { prpEvent: { turnId: `turn-${index + 1}`, eventType } } })) as never);
  attach(first);
  attach(later);
  for (const runId of [first, later]) await expect.poll(() => attempts(runId), { timeout: 15_000 }).toEqual(["acknowledged"]);
  expect([...interrupts(first), ...interrupts(later)]).toEqual([`${first} turn-1`, `${later} turn-2`]);
  // No claim is left: it would keep the Stop unsettled, and everything that waits for it.
  for (const runId of [first, later]) expect(await mark(runId)).toEqual(expect.not.objectContaining({ pending: expect.anything() }));
  expect(errors).toEqual([]);
});

it("leaves alone a Stop that this server holds or sends itself, and a run that nobody stopped", async () => {
  const held = await takenOver({ heldHere: true }), working = await takenOver({ stop: false }), sending = await takenOver({ heldHere: true, unsent: true });
  attach(held);
  attach(sending);
  attach(working);
  // The pass has gone over all of them once the third one's turn has ended.
  const stopped = await takenOver();
  attach(stopped);
  await expect.poll(() => attempts(stopped), { timeout: 15_000 }).toEqual(["acknowledged"]);
  expect([...interrupts(held), ...interrupts(working), ...interrupts(sending)]).toEqual([]);
});
