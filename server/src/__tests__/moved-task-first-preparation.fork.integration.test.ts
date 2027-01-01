import { afterAll, beforeAll, describe, expect, it, onTestFinished } from "vitest";
import { existsSync, readFileSync, renameSync, rmSync, writeFileSync } from "node:fs";
import path from "node:path";
import { company, ended, expectPreparedUnder, nativeAgent, nativeBinaries, observe, processAgent, runsOf, show, startServer, successor, task, until, WITHOUT_PERIODIC_RECOVERY, type Json, type Server } from "./helpers/moved-task-server.js";
import { lockAgentChange } from "../lib/agent-start-gate.js";

// A run that has never been prepared takes its task's project when its preparation starts, on the real server.
// Each case asserts the behaviour the change must have. Before the change, the cases marked RED fail; N1, N2 and the
// unmoved control pass. Every case prints one `OBS {...}` line with what the server did.

/** An agent's command that works for as long as its file exists, so a test decides when a run ends. */
function busyWhile(server: Server, label: string) {
  const file = path.join(server.agentDir, `${label.replace(/\W/g, "")}-busy`);
  writeFileSync(file, "");
  return { command: `while [ -e '${file}' ]; do sleep 0.1; done`, release: () => rmSync(file, { force: true }) };
}

describe("a moved task's run that was never prepared takes the task's project when its preparation starts", () => {
  let server: Server | null = null;
  const runsOn = (env: Record<string, string>) => {
    beforeAll(async () => { server = await startServer(env); }, 600_000);
    afterAll(async () => { await server?.stop(); server = null; }, 120_000);
  };

  describe("process runs", () => {
    runsOn(WITHOUT_PERIODIC_RECOVERY);

    /** A queued run behind the agent's other run (one run at a time), whose task is moved before its start. */
    async function queuedThenMoved(label: string, moves: Array<string | null>, comment = false) {
      const s = server!;
      const c = await company(s, label, ["A", "B", "C"]);
      const busy = busyWhile(s, label);
      const agent = await processAgent(s, c.id, `${label} agent`, busy.command);
      const holder = (await s.api<Json>("create holder", "POST", `/companies/${c.id}/issues`, { title: `${label} holder`, projectId: c.projects.A,
        assigneeAgentId: agent, status: "todo" })).id as string;
      await until("the holder's run to work", async () => (await runsOf(s, c.id, holder)).find(r => r.status === "running"));
      const t = (await s.api<Json>("create task", "POST", `/companies/${c.id}/issues`, { title: `${label} moved while queued`, projectId: c.projects.A,
        assigneeAgentId: agent, status: "todo" })).id as string;
      const queued = await until("the task's run to queue", async () => (await runsOf(s, c.id, t)).find(r => r.status === "queued"));
      let commentId: string | null = null;
      // What a person writes starts the run although the agent is full. So somebody changes the agent's settings until the task has
      // moved: a start waits for that (agent-start-gate.ts), on this server of its own as well.
      const held = Promise.withResolvers<void>(), moved = Promise.withResolvers<void>();
      onTestFinished(() => moved.resolve());
      const change = !comment ? null : s.db.transaction(async tx => { await lockAgentChange(tx, agent); held.resolve(); await moved.promise; });
      if (comment) {
        await held.promise;
        commentId = (await s.api<Json>("post comment", "POST", `/issues/${t}/comments`, { body: "Also check the April figures." })).id;
        await until("the comment to join the queued run, or to wait", async () => {
          const runs = await runsOf(s, c.id, t);
          return runs.some(r => r.wakeCommentIds.includes(commentId!)) || runs.length > 1 ? runs : null;
        }, 30_000);
      }
      const atMove = await runsOf(s, c.id, t);
      const patches: number[] = [];
      for (const target of moves) {
        await s.api("move task", "PATCH", `/issues/${t}`, { projectId: target === null ? null : c.projects[target] });
        patches.push(200);
      }
      busy.release(); moved.resolve(); await change;
      const run = await ended(s, c.id, t, queued.id);
      const o = await observe(s, label, c, t, { atMove: atMove.map(show(c.name)), moves: moves.map(m => m ?? "none"), commentId: commentId?.slice(0, 8) ?? null });
      return { s, c, t, run, queued, commentId, ...o };
    }

    it("R1 (RED on base): a queued run whose task moves A->B is prepared under B, held on B, no card", async () => {
      const { c, run, holds, cards } = await queuedThenMoved("R1", ["B"]);
      expectPreparedUnder(c, run, holds, c.projects.B!);
      expect(cards).toEqual([]);
    }, 600_000);

    it("R2 (RED on base): a queued run whose task moves A->none is prepared with no project, no card", async () => {
      const { c, run, holds, cards } = await queuedThenMoved("R2", [null]);
      expectPreparedUnder(c, run, holds, null);
      expect(cards).toEqual([]);
    }, 600_000);

    it("R8a (RED on base): a second move before the preparation starts (A->B->C): prepared under the last project", async () => {
      const { c, run, holds, cards } = await queuedThenMoved("R8a", ["B", "C"]);
      expectPreparedUnder(c, run, holds, c.projects.C!);
      expect(cards).toEqual([]);
    }, 600_000);

    it("R9b (RED on base): a comment joins the queued run, then the task moves A->B: one run under B, the comment once", async () => {
      const { c, run, runs, holds, cards, commentId } = await queuedThenMoved("R9b", ["B"], true);
      expectPreparedUnder(c, run, holds, c.projects.B!);
      expect(cards).toEqual([]);
      // The comment is delivered by one run of its own (a retry copies its predecessor's context, so it is not counted).
      const carriers = runs.filter(r => r.wakeCommentIds.includes(commentId!) && !r.retryOf);
      expect(carriers.map(r => ({ status: r.status, stored: c.name(r.stored) }))).toEqual([{ status: "succeeded", stored: "B" }]);
    }, 600_000);

    /** A run that has been handed off (working) in A; its task is moved; then the run's successor (its retry). */
    async function liveThenMoved(label: string, target: string | null, bySelf: boolean) {
      const s = server!;
      const c = await company(s, label, ["A", "B"]);
      const taskFile = path.join(s.agentDir, `${label}-task.txt`);
      const destination = target === null ? "null" : `"${c.projects[target]}"`;
      const busy = busyWhile(s, label);
      // The run moves its own task with its own credential, then keeps working; only the HTTP status is written.
      const script = bySelf
        ? `U="$PAPERCLIP_API_URL"; case "$U" in */api) ;; *) U="$U/api";; esac; TID=$(cat ${taskFile}); ` +
          `if [ ! -e ${taskFile}.moved ]; then : > ${taskFile}.moved; curl -s -o /dev/null -w '%{http_code}' -X PATCH "$U/issues/$TID" ` +
          `-H "Authorization: Bearer $PAPERCLIP_API_KEY" -H "x-paperclip-run-id: $PAPERCLIP_RUN_ID" -H 'content-type: application/json' ` +
          `-d '{"projectId":${destination}}' > ${taskFile}.status; fi; ${busy.command}`
        : busy.command;
      const agent = await processAgent(s, c.id, `${label} agent`, script);
      const t = (await s.api<Json>("create task", "POST", `/companies/${c.id}/issues`, { title: `${label} moved while working`, projectId: c.projects.A,
        status: "todo" })).id as string;
      writeFileSync(taskFile, t);
      await s.api("assign task", "PATCH", `/issues/${t}`, { assigneeAgentId: agent });
      const live = await until("the run to be handed off", async () => (await runsOf(s, c.id, t)).find(r => r.status === "running" && r.handedOff));
      if (!bySelf) await s.api("move task", "PATCH", `/issues/${t}`, { projectId: target === null ? null : c.projects[target] });
      else await until("the run's own move", async () => existsSync(`${taskFile}.status`) && readFileSync(`${taskFile}.status`, "utf8").length > 0);
      busy.release();
      const liveEnd = await ended(s, c.id, t, live.id);
      const next = await successor(s, c.id, t, live.id);
      const o = await observe(s, label, c, t, { selfMoveStatus: bySelf ? readFileSync(`${taskFile}.status`, "utf8") : null });
      return { s, c, t, live: liveEnd, next, ...o };
    }

    it("R4's retry (RED on base): a working run in A whose task moves to none; its retry is prepared with no project", async () => {
      const { c, live, next, holds, cards } = await liveThenMoved("R4retry", null, false);
      expect({ status: live.status, stored: c.name(live.stored) }).toEqual({ status: "succeeded", stored: "A" });
      expectPreparedUnder(c, next, holds, null);
      expect(cards).toEqual([]);
    }, 600_000);

    it("R5's successor (RED on base): another actor moves a working run's task A->B; the live run as base, its successor under B", async () => {
      const { c, live, next, holds, cards } = await liveThenMoved("R5", "B", false);
      expect({ status: live.status, stored: c.name(live.stored) }).toEqual({ status: "succeeded", stored: "A" });
      expectPreparedUnder(c, next, holds, c.projects.B!);
      expect(cards).toEqual([]);
    }, 600_000);

    it("R7's successor (RED on base): the run moves its own task A->B; the live run as base, its successor under B", async () => {
      const { c, live, next, holds, cards } = await liveThenMoved("R7", "B", true);
      expect({ status: live.status, stored: c.name(live.stored) }).toEqual({ status: "succeeded", stored: "A" });
      expectPreparedUnder(c, next, holds, c.projects.B!);
      expect(cards).toEqual([]);
    }, 600_000);

    it("N1 (passes on base): a task with no project, put in C while its run is queued: prepared under C, no card", async () => {
      const s = server!;
      const c = await company(s, "N1", ["C"]);
      const busy = busyWhile(s, "N1");
      const agent = await processAgent(s, c.id, "N1 agent", busy.command);
      const holder = (await s.api<Json>("create holder", "POST", `/companies/${c.id}/issues`, { title: "N1 holder", assigneeAgentId: agent, status: "todo" })).id;
      await until("the holder's run to work", async () => (await runsOf(s, c.id, holder)).find(r => r.status === "running"));
      const t = (await s.api<Json>("create task", "POST", `/companies/${c.id}/issues`, { title: "N1 no project, put in C while queued",
        assigneeAgentId: agent, status: "todo" })).id as string;
      const queued = await until("the task's run to queue", async () => (await runsOf(s, c.id, t)).find(r => r.status === "queued"));
      await s.api("move task", "PATCH", `/issues/${t}`, { projectId: c.projects.C });
      busy.release();
      const run = await ended(s, c.id, t, queued.id);
      const { holds, cards } = await observe(s, "N1", c, t);
      expectPreparedUnder(c, run, holds, c.projects.C!);
      expect(cards).toEqual([]);
    }, 600_000);

    it("N2 (passes on base): a task with no project, put in C while its run works: the run keeps none, its successor under C", async () => {
      const s = server!;
      const c = await company(s, "N2", ["C"]);
      const busy = busyWhile(s, "N2");
      const agent = await processAgent(s, c.id, "N2 agent", busy.command);
      const t = (await s.api<Json>("create task", "POST", `/companies/${c.id}/issues`, { title: "N2 no project, put in C while it works",
        assigneeAgentId: agent, status: "todo" })).id as string;
      const live = await until("the run to be handed off", async () => (await runsOf(s, c.id, t)).find(r => r.status === "running" && r.handedOff));
      await s.api("move task", "PATCH", `/issues/${t}`, { projectId: c.projects.C });
      busy.release();
      const liveEnd = await ended(s, c.id, t, live.id);
      const next = await successor(s, c.id, t, live.id);
      const { holds, cards } = await observe(s, "N2", c, t);
      expectPreparedUnder(c, liveEnd, holds, null);
      expectPreparedUnder(c, next, holds, c.projects.C!);
      expect(cards).toEqual([]);
    }, 600_000);
  });

  describe.skipIf(!nativeBinaries)("native runs", () => {
    runsOn({});

    /** A native Runner run in A whose first turn is open. The turn then ends at the provider's capacity, so the server
     * makes the run's retry, which waits for its due time. `when` is where the move lands: in the turn by another actor
     * ("working"), in the turn by the run itself ("self"), or while the retry waits ("waiting"); "unmoved" is the control. */
    async function nativeRetry(label: string, target: string | null, when: "working" | "waiting" | "self" | "unmoved") {
      const s = server!;
      const c = await company(s, label, ["A", "B"]);
      const projectId = target === null ? null : c.projects[target]!;
      const agent = await nativeAgent(s, c.id, `${label} agent`);
      const logged = s.providerLog().length;
      const since = () => s.providerLog().slice(logged);
      writeFileSync(path.join(s.providerDir, "CAPACITY"), "");
      const t = (await s.api<Json>("create task", "POST", `/companies/${c.id}/issues`, { title: `${label} native`, description: "Read the made-up March report.",
        projectId: c.projects.A, assigneeAgentId: agent, status: "todo" })).id as string;
      await until("the native run's first turn to be open", async () => since().includes("holds its turn"), 240_000);
      const first = await until("the run's own first-turn receipt", async () =>
        (await runsOf(s, c.id, t)).find(r => r.runtimeMode === "native" && r.status === "running" && r.handedOff && r.firstTurnRun === r.id));
      if (when === "working") await s.api("move task", "PATCH", `/issues/${t}`, { projectId });
      if (when === "self") {
        writeFileSync(path.join(s.providerDir, "MOVE.tmp"), JSON.stringify({ taskId: t, projectId }));
        renameSync(path.join(s.providerDir, "MOVE.tmp"), path.join(s.providerDir, "MOVE"));
        await until("the run's own move to be answered", async () => since().includes("self-move "), 60_000);
      }
      const selfMove = since().match(/self-move (.*)/)?.[1] ?? null;
      writeFileSync(path.join(s.providerDir, "RELEASE"), "");
      const waiting = await until("the run's retry to wait", async () =>
        (await runsOf(s, c.id, t)).find(r => r.retryOf === first.id && r.status === "scheduled_retry"));
      if (when === "waiting") await s.api("move task", "PATCH", `/issues/${t}`, { projectId });
      const projectBeforeDue = c.name((await task(s, t)).projectId);
      const next = await ended(s, c.id, t, waiting.id, 300_000);
      const o = await observe(s, label, c, t, { waitingRetry: show(c.name)(waiting), projectBeforeDue, selfMove });
      return { s, c, t, first: o.runs.find(r => r.id === first.id)!, waiting, next, selfMove, projectBeforeDue, ...o };
    }

    /** The case is only a case when the first run passed its first turn in A and its retry waited with A's copy. */
    function expectNativeRetryFromA(r: Awaited<ReturnType<typeof nativeRetry>>, project: string) {
      expect({ status: r.first.status, mode: r.first.runtimeMode, stored: r.c.name(r.first.stored), firstTurnIsItsOwn: r.first.firstTurnRun === r.first.id })
        .toEqual({ status: "failed", mode: "native", stored: "A", firstTurnIsItsOwn: true });
      expect({ stored: r.c.name(r.waiting.stored), receiptNamesPredecessor: r.waiting.firstTurnRun === r.first.id, project: r.projectBeforeDue })
        .toEqual({ stored: "A", receiptNamesPredecessor: true, project });
    }

    it("U, native control (passes on base): the task does not move; the native run's retry is prepared under A", async () => {
      const r = await nativeRetry("Un", "A", "unmoved");
      expectNativeRetryFromA(r, "A");
      expectPreparedUnder(r.c, r.next, r.holds, r.c.projects.A!);
      expect(r.cards).toEqual([]);
    }, 900_000);

    it("R4's retry, native (RED on base): the task moves to none in a native run's first turn; its retry has no project", async () => {
      const r = await nativeRetry("R4n", null, "working");
      expectNativeRetryFromA(r, "none");
      expectPreparedUnder(r.c, r.next, r.holds, null);
      expect(r.cards).toEqual([]);
    }, 900_000);

    it("R11, native (RED on base): a native run's retry waits, the task moves A->B, then the retry is due: prepared under B", async () => {
      const r = await nativeRetry("R11n", "B", "waiting");
      expectNativeRetryFromA(r, "B");
      expectPreparedUnder(r.c, r.next, r.holds, r.c.projects.B!);
      expect(r.cards).toEqual([]);
    }, 900_000);

    it("R7's successor, native (RED on base): a native run moves its own task A->B in its first turn; its retry is prepared under B", async () => {
      const r = await nativeRetry("R7n", "B", "self");
      expect(r.selfMove).toBe("accepted");
      expectNativeRetryFromA(r, "B");
      expectPreparedUnder(r.c, r.next, r.holds, r.c.projects.B!);
      expect(r.cards).toEqual([]);
    }, 900_000);
  });
});

