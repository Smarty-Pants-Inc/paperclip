import { randomUUID } from "node:crypto";
import { eq, sql } from "drizzle-orm";
import { afterAll, afterEach, beforeAll, beforeEach, describe, expect, it, vi } from "vitest";
import { agents, companies, controllerInstances, createDb, heartbeatRunEvents, heartbeatRuns, issues } from "@paperclipai/db";
import { setDatabaseWorkReconnectHint, signalDatabaseWork, subscribeDatabaseWork } from "@paperclipai/db/work-signals";
import { getEmbeddedPostgresTestSupport, startEmbeddedPostgresTestDatabase } from "./helpers/embedded-postgres.js";
import { registerCrossProcessWorkTopic, startCrossProcessWork } from "../services/cross-process-work.js";
import { DELIVERY_QUEUES } from "../services/delivery-work-notifications.js";
import { appendHeartbeatRunEventBatch } from "../services/heartbeat-run-events.js";
import { RUN_START_HANDOVER_RENEW_MS, registerRunStartHandover } from "../services/run-start-handover.js";

const support = await getEmbeddedPostgresTestSupport();
(support.supported ? describe : describe.skip)("hints to other servers after the commit", () => {
  let temporary: Awaited<ReturnType<typeof startEmbeddedPostgresTestDatabase>>;
  let here: ReturnType<typeof createDb>, there: ReturnType<typeof createDb>, stops: (() => Promise<void>)[];
  let self: { bootId: string; epoch: number; expiresAt: Date } | null, peers: { bootId: string; epoch: number; expiresAt: Date }[], changed: () => void;
  const lease = (bootId: string) => ({ bootId, epoch: 1, expiresAt: new Date(Date.now() + 20_000) });
  beforeAll(async () => { temporary = await startEmbeddedPostgresTestDatabase("hints-after-commit-"); }, 90_000);
  afterAll(async () => { await temporary?.cleanup(); });
  beforeEach(async () => {
    vi.stubEnv("PAPERCLIP_CROSS_PROCESS_WORK", "true"); vi.stubEnv("PAPERCLIP_NOTIFY_AFTER_COMMIT", "1");
    self = lease("here"); peers = [];
    const listeners = new Set<() => void>(); changed = () => { for (const listener of listeners) listener(); };
    registerRunStartHandover({ subscribe: () => () => undefined, dispatchGuards: null, readReadiness: () => ({ self, peers }),
      subscribeReadiness: (listener: () => void) => { listeners.add(listener); return () => { listeners.delete(listener); }; } } as never);
    here = createDb(temporary.connectionString); there = createDb(temporary.connectionString);
    stops = [];
    for (const db of [here, there]) {
      registerCrossProcessWorkTopic(db, "thing", { roles: ["controller", "api"] });
      registerCrossProcessWorkTopic(db, DELIVERY_QUEUES.chatNativeProgress, { roles: ["controller", "api"] });
      stops.push(await startCrossProcessWork(db, temporary.connectionString, () => db === here));
    }
  });
  afterEach(async () => {
    registerRunStartHandover(null);
    for (const stop of stops) await stop();
    await Promise.all([here.$client.end(), there.$client.end()]);
    vi.unstubAllEnvs();
  });
  function heardThere(topic: string) {
    const heard: (string[] | "all")[] = [];
    subscribeDatabaseWork(there, topic, (event, hints) => { if (event === "settled") heard.push(hints ? [...hints] : "all"); });
    return heard;
  }
  /** What a transaction of `here` asks the database while it signals. */
  async function asked(hint: string) {
    const texts: string[] = [], real = here.$client.options.debug;
    here.$client.options.debug = (_connection: number, text: string) => { texts.push(text); };
    try { await here.transaction(async tx => { await signalDatabaseWork(tx, "thing", hint); }); }
    finally { here.$client.options.debug = real; }
    return texts.join("\n");
  }

  it("tells the other server after the commit, and in it once this server has no lease", async () => {
    const heard = heardThere("thing");
    expect(await asked("w")).not.toContain("pg_notify");
    await vi.waitFor(() => expect(heard).toEqual([["w"]]));
    self = null;
    expect(await asked("x")).toContain("pg_notify");
    await vi.waitFor(() => expect(heard).toEqual([["w"], ["x"]]));
  });
  it("reads its own queues anew when another server fell, not when one left in order", async () => {
    // `slow`: the database stood still, so its lease ran out for a moment; it's alive and has renewed it.
    const [fell, left, slow] = [randomUUID(), randomUUID(), randomUUID()], until = { [fell]: new Date(Date.now() - 1_000), [left]: null, [slow]: new Date(Date.now() + 60_000) };
    await here.insert(controllerInstances).values([fell, left, slow].map(bootId => ({ bootId, processSpace: "p", pid: 1, leaseExpiresAt: new Date(),
      dispatchingAt: new Date(), dispatchLeaseExpiresAt: until[bootId]! })));
    // A queue that looks only for changed rows when its own line comes back.
    setDatabaseWorkReconnectHint(here, "thing", "{\"reload\":true}");
    const reads: string[] = [];
    subscribeDatabaseWork(here, "thing", (event, hints) => { if (event === "settled") reads.push(hints ? "hint" : "all"); });
    reads.length = 0;
    peers = [lease(fell), lease(left), lease(slow)]; changed();
    peers = [lease(fell)]; changed();
    await new Promise(resolve => setTimeout(resolve, RUN_START_HANDOVER_RENEW_MS + 1_500));
    expect(reads).toEqual([]);
    peers = []; changed();
    await vi.waitFor(() => expect(reads).toEqual(["all"]), { timeout: RUN_START_HANDOVER_RENEW_MS + 5_000 });
  }, 30_000);
  it("asks again when the database was too slow to know, and reads nothing if the other server is alive after all", async () => {
    const bootId = randomUUID(), reads: string[] = [];
    await here.insert(controllerInstances).values({ bootId, processSpace: "p", pid: 1, leaseExpiresAt: new Date(), dispatchingAt: new Date(),
      dispatchLeaseExpiresAt: new Date(Date.now() - 1_000) });
    subscribeDatabaseWork(here, "thing", (event, hints) => { if (event === "settled") reads.push(hints ? "hint" : "all"); });
    // The table stands still while the question is asked. The lease is renewed right after.
    let release!: () => void;
    const still = here.transaction(async tx => {
      await tx.execute(sql`lock table controller_instances in access exclusive mode`);
      await new Promise<void>(resolve => { release = resolve; });
    });
    peers = [lease(bootId)]; changed(); peers = []; changed();
    await new Promise(resolve => setTimeout(resolve, RUN_START_HANDOVER_RENEW_MS + 2_500));
    release(); await still;
    await here.update(controllerInstances).set({ dispatchLeaseExpiresAt: new Date(Date.now() + 60_000) }).where(eq(controllerInstances.bootId, bootId));
    await new Promise(resolve => setTimeout(resolve, RUN_START_HANDOVER_RENEW_MS + 2_000));
    expect(reads).toEqual([]);
  }, 30_000);
  it("tells the other server of a turn's events after their insert, by the task's name", async () => {
    const [companyId, agentId, issueId, runId] = [randomUUID(), randomUUID(), randomUUID(), randomUUID()];
    await here.insert(companies).values({ id: companyId, name: "c", issuePrefix: companyId.slice(0, 6).toUpperCase() });
    await here.insert(agents).values({ id: agentId, companyId, name: "a", role: "engineer", adapterType: "paperclip_runner" });
    await here.insert(issues).values({ id: issueId, companyId, title: "t", status: "in_progress", assigneeAgentId: agentId });
    await here.insert(heartbeatRuns).values({ id: runId, companyId, agentId, invocationSource: "assignment", status: "running",
      runtimeMode: "native", issueId, nativeIssueId: issueId, contextSnapshot: { issueId } });
    const heard = heardThere(DELIVERY_QUEUES.chatNativeProgress);
    const event = (seq: number) => ({ companyId, runId, agentId, eventType: "tool.execution.progressed", payload: { text: "hello" },
      nativeSource: { sourceInstanceId: "s", sourceEventId: `e${seq}`, sourceSeq: seq, canonicalPayload: { seq }, protocolSchemaVersion: 1 } });
    await appendHeartbeatRunEventBatch(here, [event(1), event(2)] as never);
    expect(await here.select().from(heartbeatRunEvents)).toHaveLength(2);
    // It names the task and never asks for everything, as the hint inside the insert did.
    await vi.waitFor(() => expect(heard).toEqual([[JSON.stringify({ companyId, issueId })]]));
    self = null;
    await appendHeartbeatRunEventBatch(here, [event(3)] as never);
    await vi.waitFor(() => expect(heard).toEqual([[JSON.stringify({ companyId, issueId })], "all"]));
  });
});
