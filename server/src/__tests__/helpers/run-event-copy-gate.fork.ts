import { once } from "node:events";
import { connect, createServer, type AddressInfo } from "node:net";
import { sql } from "drizzle-orm";
import { vi } from "vitest";
import type { RunEventCopyFixture } from "./run-event-copies.fork.js";

// A BEFORE trigger waits on the test's lock *only* at publication. At that
// point both reads have finished. Find the exact socket via pg_stat_activity.
export async function atVerification(fixture: RunEventCopyFixture, shortening = false) {
  const { db } = fixture;
  const lock = await db.$client.reserve();
  await lock`select pg_advisory_lock(879121)`;
  await db.execute(sql`create or replace function stop_verification() returns trigger language plpgsql as $$
    begin perform pg_advisory_xact_lock(879121); return new; end $$`);
  await db.execute(shortening ? sql`create or replace trigger gate after insert on heartbeat_run_event_shortenings
    for each row execute function stop_verification()` : sql`create or replace trigger gate before update on heartbeat_run_event_copies
    for each row when (new.state = 'verified' and old.state = 'copying') execute function stop_verification()`);
  const url = new URL(fixture.databaseUrl);
  const port = Number(url.port);
  let cut: number | undefined;
  let withheld = false;
  const relay = createServer(client => {
    const upstream = connect(port, "127.0.0.1");
    client.pipe(upstream);
    client.on("error", () => upstream.destroy());
    client.on("close", () => upstream.destroy());
    upstream.on("error", () => client.destroy());
    upstream.on("close", () => client.destroy());
    let reply = Buffer.alloc(0);
    upstream.on("data", data => {
      if (!cut || upstream.localPort !== cut) return void client.write(data);
      // The server is blocked inside UPDATE when armed. Withhold through
      // ReadyForQuery idle (implicit commit); explicit transactions must
      // still receive ReadyForQuery 'T' so the driver can send COMMIT.
      reply = Buffer.concat([reply, data]);
      const end = reply.length - 6;
      if (end < 0 || reply[end] !== 90 || reply.readUInt32BE(end + 1) !== 5) return;
      if (reply[end + 5] === 73) {
        withheld = true;
        client.destroy();
        upstream.destroy();
      } else {
        client.write(reply);
        reply = Buffer.alloc(0);
      }
    });
  });
  relay.listen(0, "127.0.0.1");
  await once(relay, "listening");
  url.port = String((relay.address() as AddressInfo).port);
  let released = false;
  async function release() {
    if (released) return;
    released = true;
    await lock`select pg_advisory_unlock(879121)`;
    lock.release();
  }
  return {
    url: url.href,
    release,
    withheld: () => withheld,
    async reached(loseReply: boolean, timeout = 60_000) {
      const row = await vi.waitFor(async () => {
        const [waiting] = await db.execute<{ port: number }>(sql`select client_port as port from pg_stat_activity a
          join pg_locks l on l.pid = a.pid where l.locktype = 'advisory' and l.objid = 879121 and not l.granted`);
        if (!waiting) throw new Error("not at verification yet");
        return waiting;
      }, { timeout });
      if (loseReply) {
        cut = row.port;
        await release();
      }
    },
    async disconnectBlockedBackend() {
      // A vanished client cannot cancel SQL already in flight. Disconnect
      // that backend too before releasing the gate, not after commit.
      await db.execute(sql`select pg_terminate_backend(pid, 10000) from pg_locks
        where locktype = 'advisory' and objid = 879121 and not granted`);
    },
    async close() {
      await release();
      relay.close();
      await db.execute(shortening ? sql`drop trigger gate on heartbeat_run_event_shortenings` : sql`drop trigger gate on heartbeat_run_event_copies`);
    },
  };
}
