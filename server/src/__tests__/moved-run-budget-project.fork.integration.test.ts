import { afterAll, beforeAll, describe, expect, it } from "vitest";
import { chmodSync, existsSync, mkdtempSync, readFileSync, rmSync, writeFileSync } from "node:fs";
import os from "node:os";
import path from "node:path";
import { sql } from "drizzle-orm";
import { company, holdsOf, runsOf, startServer, terminal, until, WITHOUT_PERIODIC_RECOVERY, type Json, type Run, type Server } from "./helpers/moved-task-server.js";

// A run is charged, held and checked against the project it is prepared in when its provider work starts, on the real
// server. The agent is a real local Claude agent; only its command line tool is a stand-in, which calls no provider and
// reports a cost of 50 cents. Before the change the cases marked RED fail; the others pass and must stay as they are.
// Every case prints one `OBS {...}` line with what the server did.

const COST_CENTS = 50, HOLD_CENTS = 100, PLENTY = 1_000_000;

/** The stand-in for the `claude` command, first on the server's PATH, where the server looks for it. It works while the
 * file `busy` exists, and is overloaded while `overloaded` does. */
function writeClaude() {
  const dir = mkdtempSync(path.join(os.tmpdir(), "paperclip-moved-budget-claude-"));
  const file = path.join(dir, "claude"), script = path.join(dir, "claude.cjs"), at = (name: string) => JSON.stringify(path.join(dir, name));
  // The server's own NODE_OPTIONS load a fixture that is not for this command.
  writeFileSync(file, `#!/bin/sh\nNODE_OPTIONS= exec "${process.execPath}" "${script}" "$@"\n`);
  writeFileSync(script, `
const { appendFileSync, existsSync } = require("node:fs");
if (process.argv.includes("--version")) { console.log("2.0.0 (Claude Code)"); process.exit(0); }
const say = (event) => console.log(JSON.stringify(event));
process.stdin.resume();
process.stdin.on("end", () => {
  const session_id = require("node:crypto").randomUUID();
  appendFileSync(${at("turns.log")}, process.env.PAPERCLIP_RUN_ID + "\\n");
  say({ type: "system", subtype: "init", session_id, model: "made-up-model" });
  const end = () => {
    if (existsSync(${at("busy")})) return setTimeout(end, 100);
    if (existsSync(${at("overloaded")})) {
      say({ type: "result", subtype: "error", is_error: true, session_id, result: "API Error: 529 overloaded_error", total_cost_usd: 0, usage: {} });
      process.exit(1);
    }
    say({ type: "assistant", session_id, message: { role: "assistant", content: [{ type: "text", text: "Hello. Read the made-up report." }] } });
    say({ type: "result", subtype: "success", is_error: false, session_id, result: "Hello. Read the made-up report.", total_cost_usd: ${COST_CENTS / 100},
      usage: { input_tokens: 10, output_tokens: 5, cache_read_input_tokens: 0 } });
  };
  end();
});
`);
  chmodSync(file, 0o755);
  const flag = (name: string) => (on: boolean) => on ? writeFileSync(path.join(dir, name), "") : rmSync(path.join(dir, name), { force: true });
  const log = path.join(dir, "turns.log");
  return { path: `${dir}${path.delimiter}${process.env.PATH ?? ""}`, remove: () => rmSync(dir, { recursive: true, force: true }), busy: flag("busy"), overloaded: flag("overloaded"),
    turns: (runId: string) => existsSync(log) ? readFileSync(log, "utf8").split("\n").filter(id => id === runId).length : 0 };
}

describe("a moved task's run is charged, held and checked against the project its provider work starts in", () => {
  let s: Server, claude: ReturnType<typeof writeClaude>;
  const runsOn = (env: Record<string, string>) => {
    beforeAll(async () => { claude = writeClaude(); s = await startServer({ ...env, PATH: claude.path }); }, 600_000);
    afterAll(async () => { await s?.stop(); claude?.remove(); }, 120_000);
  };

  type Company = Awaited<ReturnType<typeof company>>;
  const move = (issueId: string, projectId: string | null) => s.api("move task", "PATCH", `/issues/${issueId}`, { projectId });
  const setBudget = (c: Company, projectId: string, amount: number) => s.api<Json>("set project budget", "POST", `/companies/${c.id}/budgets/policies`,
    { scopeType: "project", scopeId: projectId, amount, reservationCents: String(HOLD_CENTS), hardStopEnabled: true });
  const costsOf = async (companyId: string, runId: string) => (await s.db.execute<Json>(sql`select project_id, cost_cents from cost_events where company_id = ${companyId} and heartbeat_run_id = ${runId}`))
    .map(row => ({ project: (row.project_id ?? null) as string | null, cents: Number(row.cost_cents) }));

  /** A company with projects A, B and C, plenty of budget in A and B, and one agent that does one run at a time. */
  async function setUp(label: string) {
    claude.busy(false); claude.overloaded(false);
    const c = await company(s, label, ["A", "B", "C"]);
    for (const name of ["A", "B"]) await setBudget(c, c.projects[name]!, PLENTY);
    const agentId = (await s.api<Json>("create agent", "POST", `/companies/${c.id}/agents`, { name: `${label} agent`, role: "engineer", adapterType: "claude_local", runner: "legacy",
      adapterConfig: { engine: "cli", command: "claude", model: "made-up-model", cwd: s.agentDir, env: { ANTHROPIC_API_KEY: { type: "plain", value: "made-up-fixture-key" } } },
      runtimeConfig: { heartbeat: { enabled: false, wakeOnDemand: true, maxConcurrentRuns: 1 } } })).id as string;
    await until("the agent's setup", async () => (await s.db.execute(sql`select 1 from agents where company_id = ${c.id} and id = ${agentId} and lifecycle_state = 'ready'`)).length);
    const makeTask = async (title: string, projectId: string | null) => (await s.api<Json>("create task", "POST", `/companies/${c.id}/issues`,
      { title: `${label} ${title}`, projectId, assigneeAgentId: agentId, status: "todo" })).id as string;
    const find = async (issueId: string, wanted: (run: Run) => unknown) => (await runsOf(s, c.id, issueId)).find(wanted);
    /** What one run left behind once it has ended and its cost is settled: its state, ledger, hold, cost and turns. */
    const outcome = async (issueId: string, runId: string, heldAfterwards = false) => {
      const run = await until("the run to end", () => find(issueId, r => r.id === runId && terminal.includes(r.status)), 400_000);
      const holds = await until("the run's hold to be settled", async () => {
        const rows = (await holdsOf(s, c.id, [runId])).map(h => `${c.name(h.project)}:${h.state}`);
        return heldAfterwards || !rows.some(row => row.endsWith(":held")) ? { rows } : null;
      });
      const result = { status: run.status, ledger: run.ledger === undefined ? "unprepared" : c.name(run.ledger), holds: holds.rows,
        costs: (await costsOf(c.id, runId)).filter(cost => cost.cents > 0).map(cost => `${c.name(cost.project)}:${cost.cents}`), turns: claude.turns(runId) };
      process.stdout.write(`OBS ${JSON.stringify({ case: label, run: runId.slice(0, 8), ...result, error: run.error })}\n`);
      return result;
    };
    return { c, A: c.projects.A!, B: c.projects.B!, C: c.projects.C!, agentId, makeTask, find, outcome };
  }

  const chargedTo = (project: string) => ({ status: "succeeded", ledger: project, holds: [`${project}:settled`], costs: [`${project}:${COST_CENTS}`], turns: 1 });

  /** A run queued behind the agent's other run, whose task then moves. The run still names the project it was queued in.
   * Paperclip's own budget-cancellation.test.ts lets the project that a waiting wake names win over its task's, and that
   * stays. What these cases show differs for a run: until its provider work starts, its task's project wins. */
  async function queuedThenMoved(label: string, from: "A" | "none", to: "B" | "C" | "none", exhausted?: "A" | "B") {
    const t = await setUp(label);
    claude.busy(true);
    // The other run works in C, which no case pauses.
    const other = await t.makeTask("other", t.C);
    await until("the other run to work", () => t.find(other, r => claude.turns(r.id)));
    const issueId = await t.makeTask("moved while queued", from === "A" ? t.A : null);
    const queued = await until("the task's run to queue", () => t.find(issueId, r => r.status === "queued"));
    expect(t.c.name(queued.stored), "the project the queued run names").toBe(from);
    await move(issueId, to === "none" ? null : t[to]);
    if (exhausted) await exhaust(t.c, t[exhausted]);
    claude.busy(false);
    return t.outcome(issueId, queued.id);
  }

  /** Use a project's budget up: a cost that somebody reports, then a limit below it. The server pauses the project. */
  async function exhaust(c: Company, projectId: string) {
    const [agent] = await s.db.execute<{ id: string }>(sql`select id from agents where company_id = ${c.id} limit 1`);
    await s.api("report a cost", "POST", `/companies/${c.id}/cost-events`, { agentId: agent!.id, projectId, provider: "made-up", model: "made-up-model",
      inputTokens: 1, outputTokens: 1, costCents: 5, occurredAt: new Date().toISOString() });
    await setBudget(c, projectId, 1);
    // The pause ends the project's work a moment later. Wait for that, too, or it could still catch a run that comes afterwards.
    await until("the project's budget pause, and the end of what it cancels", async () => (await s.db.execute(sql`select 1 from projects p
      where p.company_id = ${c.id} and p.id = ${projectId} and p.paused_at is not null and not exists (select 1 from budget_policies b
        where b.company_id = p.company_id and b.scope_id = p.id and b.enforcement_version > b.enforcement_delivered_version)`)).length, 60_000);
  }

  describe("a queued run", () => {
    runsOn(WITHOUT_PERIODIC_RECOVERY);
    it("moved A->B is not stopped by A's used-up budget, and B pays (RED on base)", async () => {
      expect(await queuedThenMoved("Q-A", "A", "B", "A")).toEqual(chargedTo("B"));
    }, 600_000);
    it("moved A->B is cancelled by B's used-up budget before it is prepared (RED on base)", async () => {
      expect(await queuedThenMoved("Q-B", "A", "B", "B")).toEqual({ status: "cancelled", ledger: "unprepared", holds: [], costs: [], turns: 0 });
    }, 600_000);
    it("moved out of A into no project is not stopped by A's used-up budget, and no project pays (RED on base)", async () => {
      expect(await queuedThenMoved("Q-none", "A", "none", "A")).toEqual(chargedTo("none"));
    }, 600_000);
    it("with no project, put in C: C pays", async () => {
      expect(await queuedThenMoved("Q-C", "none", "C")).toEqual(chargedTo("C"));
    }, 600_000);
  });

  /** A run that waits in A's budget admission while its task moves. A person's change of the project, still open in
   * another transaction, is what it waits for. The launch check then sends it back to be prepared again. */
  async function movedInAdmission(label: string, arrange: (t: Awaited<ReturnType<typeof setUp>>) => Promise<unknown> = async () => {}) {
    const t = await setUp(label);
    // A connection with agent guidance refuses a second preparation after a move, whatever the budgets say. That is
    // not what these cases are about, so this company has none.
    await s.db.execute(sql`delete from tool_connections where company_id = ${t.c.id}`);
    await arrange(t);
    let release!: () => void, locked!: () => void;
    const released = new Promise<void>(resolve => { release = resolve; }), hasLock = new Promise<void>(resolve => { locked = resolve; });
    const transaction = s.db.transaction(async tx => {
      await tx.execute(sql`select id from projects where company_id = ${t.c.id} and id = ${t.A} for no key update`);
      locked();
      await released;
    });
    try {
      await hasLock;
      const issueId = await t.makeTask("moved in admission", t.A);
      const run = await until("the run to wait in A's admission", async () => {
        const waits = await s.db.execute(sql`select 1 from pg_stat_activity where wait_event_type = 'Lock' and query like '%"projects"%for share%'`);
        return waits.length ? t.find(issueId, r => r.ledger !== undefined) : null;
      });
      await move(issueId, t.B);
      release();
      await transaction;
      return { ...t, issueId, run };
    } finally { release(); await transaction; }
  }

  describe("a run whose task moves while it waits in budget admission", () => {
    runsOn(WITHOUT_PERIODIC_RECOVERY);
    it("moves its hold: A gives it back without a charge, B holds and pays (RED on base)", async () => {
      const t = await movedInAdmission("D-B");
      expect(await t.outcome(t.issueId, t.run.id)).toEqual(chargedTo("B"));
    }, 600_000);
    it("is refused when B has no room for its hold, and A's hold is gone all the same (RED on base)", async () => {
      const t = await movedInAdmission("D-no-room", ({ c, B }) => setBudget(c, B, HOLD_CENTS - 1));
      expect(await t.outcome(t.issueId, t.run.id)).toEqual({ status: "failed", ledger: "B", holds: ["A:released"], costs: [], turns: 0 });
    }, 600_000);
    it("is cancelled when B is paused by its budget before it is prepared again, and gives A's hold back (RED on base)", async () => {
      const t = await movedInAdmission("D-paused", ({ c, B }) => exhaust(c, B));
      expect(await t.outcome(t.issueId, t.run.id)).toEqual({ status: "cancelled", ledger: "A", holds: ["A:released"], costs: [], turns: 0 });
    }, 600_000);
  });

  /** A run whose provider turn has begun in A when its task moves. */
  async function movedInItsTurn(label: string, thenExhaustA: boolean) {
    const t = await setUp(label);
    claude.busy(true);
    const issueId = await t.makeTask("moved in its turn", t.A);
    const run = await until("the provider's turn", () => t.find(issueId, r => claude.turns(r.id)));
    await move(issueId, t.B);
    if (thenExhaustA) await exhaust(t.c, t.A);
    else claude.busy(false);
    const outcome = await t.outcome(issueId, run.id, thenExhaustA);
    claude.busy(false);
    return outcome;
  }

  describe("a run whose provider work has started in A", () => {
    runsOn(WITHOUT_PERIODIC_RECOVERY);
    it("stays on A when its task moves", async () => {
      expect(await movedInItsTurn("T-moved", false)).toEqual(chargedTo("A"));
    }, 600_000);
    it("is still stopped by A's used-up budget after its task moved", async () => {
      expect(await movedInItsTurn("T-stopped", true)).toMatchObject({ status: "cancelled", ledger: "A" });
    }, 600_000);
  });

  /** The retry that the server makes after the provider was overloaded; its task moves while it waits for its time. */
  async function retryThenMoved(label: string, exhausted: "A" | "B") {
    const t = await setUp(label);
    claude.overloaded(true);
    const issueId = await t.makeTask("moved while its retry waits", t.A);
    const retry = await until("the retry to wait", () => t.find(issueId, r => r.status === "scheduled_retry" && r.retryOf));
    claude.overloaded(false);
    await move(issueId, t.B);
    await exhaust(t.c, t[exhausted]);
    return t.outcome(issueId, retry.id);
  }

  describe("a retry that waits for its time", () => {
    // The periodic work starts a retry when its time has come.
    runsOn({});
    it("moved A->B is not stopped by A's used-up budget, and B pays (RED on base)", async () => {
      expect(await retryThenMoved("R-A", "A")).toEqual(chargedTo("B"));
    }, 900_000);
    it("moved A->B is cancelled by B's used-up budget before it is prepared (RED on base)", async () => {
      expect(await retryThenMoved("R-B", "B")).toEqual({ status: "cancelled", ledger: "unprepared", holds: [], costs: [], turns: 0 });
    }, 900_000);
  });
});
