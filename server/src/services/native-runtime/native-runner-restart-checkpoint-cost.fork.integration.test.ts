import { once } from "node:events";
import { writeFile } from "node:fs/promises";
import { resolve } from "node:path";
import { eq, sql } from "drizzle-orm";
import { expect } from "vitest";
import { checkpointDb, livenessDb, nativeRunFinalizations } from "@paperclipai/db";
import { describeEmbeddedPostgres, nativeRestartFixture, realProcessIt } from "../../__tests__/helpers/native-restart.js";
import { createRunnerdCodexTransport } from "../../vendor/paperclip-runner/index.js";
import { createNativeRunnerExecutionDriver } from "./native-runner-execution-driver.js";
import { startNativeSessionExecutionLeaseRenewal } from "./native-execution-lease.js";

// The upstream cost check stops before its stream assertion when all writes start
// with WITH. Exercise the local execution driver and observe the real SQL instead.
describeEmbeddedPostgres("runner checkpoint delivery and text streaming", () => {
  const environment = nativeRestartFixture();

  realProcessIt("keeps the header on turn start and issues no SQL while the runner streams text", async () => {
    const { companyId, runtimeRoot, successor } = environment.current;
    for (const chunks of [8, 512, 8192]) {
      const fixture = await environment.seedRun(`DELIVERY-COST-${chunks}`);
      const { db, issueId, runId } = fixture;
      const root = resolve(runtimeRoot, runId);
      const gate = resolve(root, "release-text");
      await db.update(nativeRunFinalizations).set({
        controllerBootId: successor.bootId, controllerPid: successor.pid,
        controllerProcessStartedAt: successor.processStartedAt, controllerGeneration: 1,
        leaseOwner: "stream-controller", leaseExpiresAt: sql`clock_timestamp() + interval '15 minutes'`,
      }).where(eq(nativeRunFinalizations.runId, runId));
      // Read row versions, not sealed material. A rewrite changes xmin even for equal bytes.
      const versions = async () => {
        const rows = await db.execute(sql`select part, xmin::text as xid from native_runner_checkpoints
          where run_id = ${runId}`);
        return new Map(rows.map(row => [String(row.part), String(row.xid)] as const));
      };

      let flush!: () => Promise<void>;
      let snapshot!: () => void;
      const driver = createNativeRunnerExecutionDriver({
        target: { kind: "local" },
        binding: { companyId, issueId, runId },
        controllerPersistence: { db, bootId: successor.bootId },
        beforeConnect: async (_, authority) => {
          flush = () => authority.flushCheckpoint();
          snapshot = () => { authority.queueCommand("session.snapshot", {}, `cost-positive-control-${chunks}`); };
        },
      });
      const options = environment.transportOptions(fixture, root);
      const { transport } = createRunnerdCodexTransport({
        ...options,
        controlPlaneRegistration: driver.controlPlaneRegistration,
        codexArgs: [...options.codexArgs, "--linger-after-turn-start", "--held-output",
          "--held-output-count", String(chunks), "--held-output-release-file", gate],
      });

      // Observe statement text only, never arguments or checkpoint contents.
      const liveness = livenessDb(db).$client;
      const clients = [...new Set([db.$client, checkpointDb(db).$client, liveness])];
      const previous = clients.map(client => client.options.debug);
      let statements = 0, writes = 0, begins = 0;
      let leaseLost = false;
      const renewal = startNativeSessionExecutionLeaseRenewal({
        db, companyId, issueId, runId, leaseOwner: "stream-controller", attempt: 0,
        controller: successor, remote: true, onLost: async () => { leaseLost = true; },
      });
      try {
        await transport.request("thread/start", { cwd: root, dynamicTools: [] });
        await flush();
        const before = await versions();
        expect(before.has("header")).toBe(true);
        for (const client of clients) {
          client.options.debug = (_connection, query) => {
            // Lease renewal is separate traffic. Never exempt a checkpoint query on any pool.
            if (client === liveness && !query.includes("native_runner_checkpoints")) return;
            statements++;
            if (/^\s*begin\b/i.test(query)) begins++;
            if (/\b(?:insert\s+into|update|delete\s+from)\s+"?native_runner_checkpoints\b/i.test(query)) writes++;
          };
        }
        await transport.request("turn/start", { input: [{ type: "text", text: "Stream the held text." }] });
        await flush();
        expect(writes).toBeGreaterThan(0);
        const atStart = await versions();
        expect(atStart.get("header")).toBe(before.get("header"));
        expect(atStart).not.toEqual(before);

        const baseline = { statements, begins };
        await writeFile(gate, "release\n", { flag: "wx" });
        const expected = Array.from({ length: chunks }, (_, i) => `still computing ${i} `).join("");
        let received = "";
        for await (const event of transport.notifications()) {
          if (event.method === "item/agentMessage/delta") received += event.params.delta;
          if (received.length >= expected.length || event.method === "turn/completed") break;
        }
        expect(received).toBe(expected);
        await flush();
        const streamSql = statements - baseline.statements;
        const explicitTransactions = begins - baseline.begins;
        const atEnd = await versions();
        const changed = [...new Set([...atStart.keys(), ...atEnd.keys()])]
          .filter(part => atStart.get(part) !== atEnd.get(part));
        // Include autocommit writes, which need not send a BEGIN.
        const writeTransactions = new Set(changed.map(part => atEnd.get(part)));
        expect({ streamSql, explicitTransactions, writeTransactions: writeTransactions.size, changedRows: changed.length })
          .toEqual({ streamSql: 0, explicitTransactions: 0, writeTransactions: 0, changedRows: 0 });

        // This is the measured quiet interval, not a delay to wait for setup to settle.
        const idleStart = statements;
        await once(AbortSignal.timeout(100), "abort");
        await flush();
        const idleSql = statements - idleStart;
        expect(idleSql).toBe(0);
        expect(leaseLost).toBe(false);
        const [lease] = await db.execute(sql`select lease_owner, lease_expires_at > clock_timestamp() as active
          from native_run_finalizations where run_id = ${runId}`);
        expect(lease).toMatchObject({ lease_owner: "stream-controller", active: true });

        const priorWrites = writes;
        snapshot();
        await flush();
        expect(writes).toBeGreaterThan(priorWrites);
        expect(await versions()).not.toEqual(atEnd);
        expect(leaseLost).toBe(false);
        console.info("checkpoint stream", JSON.stringify({ chunks, streamSql, explicitTransactions,
          writeTransactions: writeTransactions.size, changedRows: changed.length, leaseLost, idleSql,
          snapshotWrites: writes - priorWrites }));
      } finally {
        clients.forEach((client, i) => { client.options.debug = previous[i]!; });
        try { await transport.close(); }
        finally { await renewal.stop(); }
      }
    }
  }, 540_000);
});
