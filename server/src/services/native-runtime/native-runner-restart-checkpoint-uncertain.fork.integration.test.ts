import { once } from "node:events";
import { createServer, connect, type Socket } from "node:net";
import { resolve } from "node:path";
import { eq, sql } from "drizzle-orm";
import { expect } from "vitest";
import { closeRegisteredClients, createDb, databaseWorkPending, nativeRunFinalizations,
  reconcileDatabaseWork, subscribeDatabaseWork } from "@paperclipai/db";
import { describeEmbeddedPostgres, nativeRestartFixture, realProcessIt, waitForCondition } from "../../__tests__/helpers/native-restart.js";
import { createRunnerdCodexTransport } from "../../vendor/paperclip-runner/index.js";
import { DELIVERY_QUEUES } from "../delivery-work-notifications.js";
import { createNativeRunnerExecutionDriver } from "./native-runner-execution-driver.js";

// A disconnected checkpoint client has no reply, but its server can still
// acquire the coordinator row and commit. No other session uses the relay.
describeEmbeddedPostgres("uncertain runner checkpoint delivery", () => {
  const environment = nativeRestartFixture();
  realProcessIt("keeps the local wake pending across a disconnect until the late write finishes", async () => {
    const { temporary, companyId, runtimeRoot, successor } = environment.current;
    const fixture = await environment.seedRun("LATE-COMMIT");
    const { db, issueId, runId } = fixture;
    const root = resolve(runtimeRoot, runId);
    await db.update(nativeRunFinalizations).set({
      controllerBootId: successor.bootId, controllerGeneration: 1, controllerPid: successor.pid,
      controllerProcessStartedAt: successor.processStartedAt, leaseOwner: "late-writer",
      leaseExpiresAt: sql`clock_timestamp() + interval '15 minutes'`,
    }).where(eq(nativeRunFinalizations.runId, runId));

    const url = new URL(temporary.connectionString);
    const host = url.hostname;
    const port = Number(url.port || 5432);
    const sockets = new Map<Socket, Socket>();
    const relay = createServer(client => {
      const upstream = connect(port, host);
      sockets.set(client, upstream);
      client.on("error", () => upstream.destroy());
      upstream.on("error", () => client.destroy());
      client.on("close", () => { sockets.delete(client); upstream.destroy(); });
      client.pipe(upstream).pipe(client);
    });
    relay.listen(0, "127.0.0.1");
    await once(relay, "listening");
    const address = relay.address();
    if (!address || typeof address === "string") throw new Error("Missing relay port");
    url.port = String(address.port);
    url.hostname = "127.0.0.1";
    const writer = createDb(url.toString());
    const topic = DELIVERY_QUEUES.activeExecutionRecovery;
    const events: string[] = [];
    const unsubscribe = subscribeDatabaseWork(writer, topic, (event, hints) => {
      if (hints?.has(JSON.stringify({ companyId, runId }))) events.push(event);
    });
    let flush!: () => Promise<void>;
    let send!: (id: string) => void;
    let ready!: () => boolean;
    const driver = createNativeRunnerExecutionDriver({
      target: { kind: "local" }, binding: { companyId, issueId, runId },
      controllerPersistence: { db: writer, bootId: successor.bootId },
      beforeConnect: async (_, authority) => {
        flush = () => authority.flushCheckpoint();
        send = id => { authority.queueCommand("session.snapshot", {}, id, true); };
        ready = () => authority.commandOutcome("setup-snapshot")?.status === "completed";
      },
    });
    const { transport } = createRunnerdCodexTransport({
      ...environment.transportOptions(fixture, root), controlPlaneRegistration: driver.controlPlaneRegistration,
    });
    try {
      await transport.request("thread/start", { cwd: root, dynamicTools: [] });
      // The thread can open before its final setup event is persisted. Put a
      // real command and its completed result ahead of the lock barrier.
      send("setup-snapshot");
      await waitForCondition("setup snapshot completed", ready);
      await flush();
      events.length = 0;
      let pid = 0;
      const version = async () => {
        const [row] = await db.execute(sql`select xmin::text as xid from native_runner_checkpoints
          where run_id = ${runId} and part = 'cursor'`);
        expect(row?.xid).toBeTruthy();
        return row!.xid;
      };
      const before = await version();
      const pending = await db.transaction(async tx => {
        const [owner] = await tx.execute(sql`select pg_backend_pid() as pid from native_run_finalizations
          where run_id = ${runId} for update`);
        send("late-snapshot");
        const reply = flush().then(() => "saved", (error: Error & { code?: string }) => error.code);
        let blocked: Socket | undefined;
        await waitForCondition("delivery blocked on this run", async () => {
          const [waiting] = await db.execute(sql`select pid, client_port from pg_stat_activity
            where ${owner!.pid}::int = any(pg_blocking_pids(pid)) and datname = current_database()`);
          if (!waiting) return false;
          pid = Number(waiting.pid);
          blocked = [...sockets].find(([, upstream]) => upstream.localPort === waiting.client_port)?.[0];
          return blocked !== undefined;
        });
        expect(events).toEqual(["intent"]);
        blocked!.destroy();
        expect(await reply).toBe("CONNECTION_CLOSED");
        const afterDrop = databaseWorkPending(writer, topic);
        await reconcileDatabaseWork(writer, topic);
        return { afterDrop, whileLocked: databaseWorkPending(writer, topic) };
      });
      await waitForCondition("the disconnected writer has left", async () => {
        const rows = await db.execute(sql`select 1 from pg_stat_activity where pid = ${pid}`);
        return rows.length === 0;
      });
      const cursorChanged = (await version()) !== before;
      events.length = 0;
      // Overlapping delivery passes must publish only one final scoped wake.
      await Promise.all([reconcileDatabaseWork(writer, topic), reconcileDatabaseWork(writer, topic)]);
      const result = { ...pending, cursorChanged, afterExit: databaseWorkPending(writer, topic), events };
      console.info("late checkpoint", JSON.stringify(result));
      expect(result).toEqual({
        afterDrop: true, whileLocked: true, cursorChanged: true, afterExit: false, events: ["settled"],
      });
    } finally {
      unsubscribe();
      try { await transport.close(); }
      finally {
        await closeRegisteredClients(url.toString(), { scope: "database" });
        relay.close();
        for (const socket of sockets.keys()) socket.destroy();
      }
    }
  }, 90_000);
});
