import { existsSync, readdirSync, readFileSync, readlinkSync, statSync } from "node:fs";
import { readFile, writeFile } from "node:fs/promises";
import { join } from "node:path";
import { pathToFileURL } from "node:url";
import { and, asc, eq, sql } from "drizzle-orm";
import { expect } from "vitest";
import { agentWakeupRequests, heartbeatRunEvents, heartbeatRuns } from "@paperclipai/db";
import { describeEmbeddedPostgres, nativeRestartFixture, realProcessIt, waitForCondition } from "../../__tests__/helpers/native-restart.js";
import { boxSupported, objectStorage, sandboxConversation } from "../../__tests__/helpers/sandbox-conversation.fork.js";

// Fork suite. A person interrupts a run in a sandbox to send a queued message, and the server is killed while the turn has not ended yet. The next
// server goes on with what is saved: the turn keeps all its text and its conversation, also one that its Runner has to end, and the message
// goes out once. The server is left alone after the press, as a quiet one is. Real: Postgres, both server processes with the board's routes, the Runner in its box, journal and stored copies.
// Made up: the sandbox provider's API, and Pi with its model (helpers/made-up-pi.fork.mjs).
const piece = (name: string) => `made-up-${name}-`.padEnd(39, "x") + " ";
const FIRST = piece("first"), BURST = Array.from({ length: 9 }, (_, index) => piece(`burst-${index + 1}`)), LATE = [piece("late-1"), piece("late-2")];
const NEXT_MESSAGE = "One more thing.";

describeEmbeddedPostgres("an interrupt in a sandbox, with a server restart before the turn has ended (fork)", () => {
  const fixture = nativeRestartFixture();
  objectStorage(fixture);

  /** The Runner of this task's own box dies: it lives in another process space than ours, under the number that Pi wrote down, on this box's files. */
  function killRunner(shared: string) {
    const inner = readFileSync(join(shared, "runner-pid"), "utf8").trim(), ours = readlinkSync("/proc/self/ns/pid"), root = join(shared, "..");
    const files = readdirSync(root).filter(name => name.startsWith("b-")).map(name => statSync(join(root, name, "files")).ino);
    const found = readdirSync("/proc").filter(id => { try { return /^\d+$/.test(id) && readlinkSync(`/proc/${id}/ns/pid`) !== ours
      && readFileSync(`/proc/${id}/cmdline`, "utf8").includes("paperclip-runnerd") && files.includes(statSync(`/proc/${id}/root/box`).ino)
      && /^NSpid:.*\t(\d+)$/m.exec(readFileSync(`/proc/${id}/status`, "utf8"))?.[1] === inner; } catch { return false; } });
    expect(found, "the Runner of this box").toHaveLength(1);
    process.kill(Number(found[0]), "SIGKILL");
  }

  (boxSupported ? realProcessIt : realProcessIt.skip).each([
    ["without a restart, the turn ends", false, { stopEndsAfterMs: 1_000 }], ["the turn ends after the restart", true, { stopEndsAfterMs: 20_000 }],
    ["the turn does not end", true, { endsOnCancel: true }],
    ["without a restart, the turn does not end", false, { endsOnCancel: true }],
    ["without a restart, Pi refuses the Stop", false, { refusesStop: true }],
    ["several servers, the one that is asked does not own the run", false, { stopEndsAfterMs: 1_000 }, true],
    ["several servers, the turn ends after the restart", true, { stopEndsAfterMs: 20_000 }, true],
    ["several servers, the turn does not end", true, { endsOnCancel: true }, true],
    ["several servers, the killed one is back only after 35 s, the turn does not end", true, { endsOnCancel: true }, true, 35_000],
    ["the server is killed before the Runner hears of the press", true, { stopEndsAfterMs: 2_000, killedBefore: "native_runner_checkpoints" }],
    ["the server is killed before it has the press on the run", true, { stopEndsAfterMs: 2_000, killedBefore: "heartbeat_runs" }],
    ["the run has ended and the server is killed before it sends the queue", true, { stopEndsAfterMs: 2_000, killedAt: "end" }],
    ["the server is also killed before it takes its mark off the saved files", true, { stopEndsAfterMs: 2_000, killedAt: "mark" }],
    ["several servers, the run has ended and the server is killed before it sends the queue", true, { stopEndsAfterMs: 2_000, killedAt: "end" }, true],
    ["the Runner dies while the turn is starting", false, { startsLate: true, endsOnCancel: true }],
    ["several servers, the Runner dies while the turn is starting", false, { startsLate: true, endsOnCancel: true }, true],
  ] as [string, boolean, Record<string, unknown>, boolean?, number?][])("%s: the message goes out once", async (_name, restart, plan, severalServers, backAfter) => {
    const t = await sandboxConversation(fixture, { severalServers, piProxySource: shared =>
      `import(${JSON.stringify(pathToFileURL(join(import.meta.dirname, "../../__tests__/helpers/made-up-pi.fork.mjs")).href)}).then(pi => pi.runMadeUpPi(${JSON.stringify(shared)}));\n` });
    try {
      const reached = (name: string) => waitForCondition(`the made-up Pi to reach ${name}`, () => existsSync(join(t.shared, name)), 90_000);
      const step = (name: string) => writeFile(join(t.shared, name), "");
      await writeFile(join(t.shared, "plan.json"), JSON.stringify({ first: FIRST, burst: BURST, late: LATE, other: piece("other"), turn: 2, refuses: NEXT_MESSAGE, ...plan }));
      let server = await t.startController(), board = await server.serve();
      await server.work();
      const call = async (method: string, path: string, body?: object) => {
        const response = await fetch(`${board}/api/issues/${t.issueId}${path}`, { method,
          headers: { "content-type": "application/json" }, ...(body ? { body: JSON.stringify(body) } : {}) });
        expect(response.ok, `${method} ${path}: ${response.status}`).toBe(true);
        return await response.json() as any;
      };
      const runs = () => t.db.select().from(heartbeatRuns).where(and(eq(heartbeatRuns.companyId, t.companyId), eq(heartbeatRuns.agentId, t.agentId)))
        .orderBy(asc(heartbeatRuns.createdAt));
      expect(await server.say("Made-up question one about kestrels.")).toMatchObject({ status: "succeeded" });
      await call("PATCH", "", { status: "in_progress" });
      await call("POST", "/comments", { body: "Made-up question two about herons." });
      const starting = "startsLate" in plan;
      if (starting) await reached("turn-asked"); else { await reached("command-started"); await step("command-ends"); await reached("burst-sent"); }
      const runId = (await runs()).at(-1)!.id;
      await call("POST", "/comments", { body: NEXT_MESSAGE });
      let queue!: { queueId: string; revision: string; targetRunId: string };
      await waitForCondition("the message queued behind the run", async () => { queue = await call("GET", "/queued-comments"); return queue.targetRunId === runId && Boolean(queue.queueId); }, 20_000);
      if (severalServers && !restart) { const asked = await t.startController(); board = await asked.serve(); await asked.work(); }
      const at = Date.now();
      const press = () => call("POST", "/queued-comments/interrupt", { queueId: queue.queueId, revision: queue.revision, targetRunId: runId });
      if (typeof plan.killedBefore === "string") {
        // The press goes from the queue to the run, and from there as a command for the Runner into its journal. The test holds the step that is named, until its server is gone.
        await t.db.execute(sql`create function hold_press() returns trigger language plpgsql as $$ begin
          if not pg_try_advisory_xact_lock_shared(29377) then perform pg_advisory_xact_lock_shared(29377); raise exception 'its server is gone'; end if; return new; end $$`);
        await t.db.execute(plan.killedBefore === "heartbeat_runs"
          ? sql`create trigger hold_press before update on heartbeat_runs for each row when (new.result_json->'personStop' is not null and old.result_json->'personStop' is null) execute function hold_press()`
          : sql`create trigger hold_press before insert on native_runner_checkpoints for each row when (new.part like 'command:%') execute function hold_press()`);
        await t.db.transaction(async held => {
          await held.execute(sql`select pg_advisory_xact_lock(29377)`);
          void press().catch(() => undefined);
          await waitForCondition("the press to wait at that step", async () => (await t.db.execute(sql`select 1 from pg_locks where locktype = 'advisory' and objid = 29377 and not granted`)).length > 0, 20_000);
          await server.kill();
        });
        await t.db.execute(sql`drop function hold_press() cascade`); // the next case has the same database
        expect((await runs()).find(run => run.id === runId)!.resultJson?.personStop !== undefined).toBe(plan.killedBefore !== "heartbeat_runs");
      }
      const pressed = "killedBefore" in plan ? null : press();
      if (starting) { await new Promise(resolve => setTimeout(resolve, 500)); killRunner(t.shared); } // test-budget:allow-sleep: the press is waiting for the turn when its Runner dies
      await pressed;
      if ("killedBefore" in plan) {
        expect(existsSync(join(t.shared, "interrupts")), "Pi has not heard of it").toBe(false);
        server = await t.startController(); board = await server.serve();
        await server.recover(); await server.work();
      } else if ("killedAt" in plan) {
        // The run ends while the test holds the queue's row, so the server cannot send the queue before it is killed.
        const profile = sql`runner_profile_json`, ended = async () => (await runs()).find(run => run.id === runId)!;
        await t.db.transaction(async held => {
          await held.select().from(agentWakeupRequests).where(eq(agentWakeupRequests.id, queue.queueId)).for("update");
          let mark: unknown;
          await waitForCondition("the interrupted run to end", async () => { const run = await ended(); mark = run.runnerProfileJson?.nativeWorkspaceFinalizationOwner ?? mark; return run.status === "succeeded"; }, 30_000);
          await server.kill();
          expect(mark, "the server's mark on the save").toBeTruthy();
          // Killed a moment earlier, the server leaves its own mark. Killed here, it can have taken it off already.
          await t.db.update(heartbeatRuns).set({ runnerProfileJson: plan.killedAt === "mark" ? sql`${profile} || ${JSON.stringify({ nativeWorkspaceFinalizationOwner: mark })}::jsonb`
            : sql`${profile} - 'nativeWorkspaceFinalizationOwner'` }).where(eq(heartbeatRuns.id, runId));
        });
        server = await t.startController(); board = await server.serve();
        await server.recover(); await server.work();
      } else if (restart) {
        await new Promise(resolve => setTimeout(resolve, 3_000)); // test-budget:allow-sleep: Pi has the Stop and the server has its answer before it is killed
        await server.kill();
        expect((await runs()).find(run => run.id === runId)!.status).toBe("running");
        if (backAfter) { // The other server is alone with a run that it does not hold. It must not cancel it: the Runner has ended the turn, and the server that comes back finds it.
          await (await t.startController()).work();
          await waitForCondition("35 s since the press", async () => Date.now() - at > backAfter, backAfter + 5_000);
          expect((await runs()).find(run => run.id === runId)!.status).toBe("running");
        }
        server = await t.startController(); board = await server.serve();
        await server.recover(); await server.work();
      }
      // Nobody else asks this server for anything from here on, and the test runs none of its passes: it has to come to the message by itself.
      await waitForCondition("the message's own run to end", async () => {
        const rows = await runs();
        return rows.at(-1)!.id !== runId && rows.every(run => !["queued", "running", "scheduled_retry"].includes(run.status));
      }, 200_000);
      const rows = await runs(), stopped = rows.find(run => run.id === runId)!;
      const lines = async (name: string) => existsSync(join(t.shared, name)) ? (await readFile(join(t.shared, name), "utf8")).trimEnd().split("\n") : [];
      const written = (await t.db.select().from(heartbeatRunEvents).where(and(eq(heartbeatRunEvents.companyId, t.companyId), eq(heartbeatRunEvents.runId, runId))).orderBy(asc(heartbeatRunEvents.seq)))
        .flatMap(({ payload }) => { const event = (payload as { prpEvent?: { eventType: string; payload: { text?: string } } } | null)?.prpEvent; return event ? [{ type: event.eventType, text: event.payload.text ?? "" }] : []; });
      const text = written.flatMap(event => event.type === "item.delta" ? [event.text] : []).join("");
      const opened = (await lines("opened.jsonl")).map(line => (JSON.parse(line) as { method: string }).method);
      console.info(`RESTART ${JSON.stringify({ case: _name, ms: Date.now() - at, runs: rows.map(run => `${run.status}/${run.errorCode}`), opened, pi: await lines("interrupts"), bytes: text.length })}`);
      const prompts = await lines("prompts.jsonl");
      expect(prompts.filter(prompt => prompt.includes(NEXT_MESSAGE))).toHaveLength(1);
      if (starting) {
        // Nobody can say what became of that turn, so the conversation is a new one. It gets both messages, and it does not wait for a retry that the box refuses.
        expect(stopped).toMatchObject({ status: "failed", resultJson: { interruptionSource: "issue_comment_interrupt", queuedCommentInterruptQueueId: queue.queueId } });
        expect(prompts.at(-1)).toContain("Made-up question two about herons.");
        // Nothing starts that run again, so the request that started it is closed too.
        expect((await t.db.select().from(agentWakeupRequests).where(eq(agentWakeupRequests.id, stopped.wakeupRequestId!)))[0]!.status).toBe("failed");
        expect(Date.now() - at).toBeLessThan(45_000);
        return;
      }
      if ("killedAt" in plan || "killedBefore" in plan) expect(Date.now() - at).toBeLessThan(45_000);
      if ("refusesStop" in plan) { expect(stopped).toMatchObject({ status: "cancelled", errorCode: "operator_interrupted" }); return; }
      // Also a turn that does not end by itself keeps its conversation: the Runner ends it.
      expect(stopped).toMatchObject({ status: "succeeded", errorCode: null });
      expect(await lines("interrupts")).toEqual(["person_stop"]);
      // Of what Pi wrote while no server listened, the Runner can send the whole message instead of its pieces.
      if ("killedBefore" in plan) expect([FIRST, ...BURST, ...LATE].filter(piece => !written.some(event => ["item.delta", "item.completed"].includes(event.type) && event.text.includes(piece)))).toEqual([]);
      else expect(text).toBe([FIRST, ...BURST, ...("stopEndsAfterMs" in plan ? LATE : [])].join(""));
      expect(opened.at(-1)).not.toBe("thread/start");
    } finally { await t.close(); }
  }, 400_000);
});
