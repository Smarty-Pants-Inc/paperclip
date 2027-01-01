import { afterAll, beforeAll, describe, expect } from "vitest";
import { existsSync } from "node:fs";
import path from "node:path";
import { eq, sql } from "drizzle-orm";
import { createDb, heartbeatRuns, issueThreadInteractions } from "@paperclipai/db";
import { defaultCapabilityRunnerdBinary } from "../vendor/paperclip-runner/index.js";
import { realProcessIt } from "./helpers/native-restart.js";
import { startServer, terminal, until, type Server } from "./helpers/real-server.fork.js";

// Fork. Another agent cancels a task while the task's run has its accepted result and still saves its workspace. That turn
// ended with "yielded", so it waits for a person; on a cancelled task nobody answers any more. Its answer then stands on
// the task as one comment, the task stays cancelled, and no second run starts. Driven through the real server's HTTP
// routes, with the real runner daemon; only the model is a stand-in. Where the cancel lands is read, not timed: PostgreSQL
// holds the save of the workspace, with the task's row, until the cancel is the first in line for that row.

const ANSWER = "The launch has two stages. The second one needs your yes.";
const SUMMARY = "Two stages, and the second needs a yes.", NOTE = "I've started to read the files.";
const HELD = 24_646;

type Plan = { final?: string; summary?: string; note?: string; card?: string; breaksOffAfter?: string };
let taskNumber = 0;

describe("the waiting answer of a cancelled task, on the real server (fork)", () => {
  let server: Server | null = null, lead = "";
  beforeAll(async () => {
    if (!existsSync(defaultCapabilityRunnerdBinary())) return;
    server = await startServer({ provider: path.join(import.meta.dirname, "helpers/yielding-codex.fork.mjs") });
    const { avery, companyId, db } = server;
    const leadId = (await avery("create agent", "POST", `/api/companies/${companyId}/agents`, { name: "Lead", role: "ceo", adapterType: "process",
      adapterConfig: { command: process.execPath, args: ["-e", ""] }, runtimeConfig: { heartbeat: { enabled: false } } })).id;
    lead = (await avery("create key", "POST", `/api/agents/${leadId}/keys`, { name: "task tool" })).token;
    await db.execute(sql.raw(`create function hold_the_save() returns trigger language plpgsql as $$begin
      perform pg_advisory_xact_lock_shared(${HELD}); return NEW; end $$`));
    await db.execute(sql.raw(`create trigger hold_the_save before insert on workspace_operations for each row
      when (NEW.phase = 'workspace_finalize') execute function hold_the_save()`));
  }, 600_000);
  afterAll(async () => { await server?.stop(); }, 120_000);

  /** One task whose agent does `plan`, and what stands there once its run has ended. */
  async function outcome(plan: Plan, { startedBy = "assignment", cancel = true }: { startedBy?: "assignment" | "comment"; cancel?: boolean } = {}) {
    const { avery, base, companyId, agents, connectionString, db } = server!;
    const description = `Plan the launch. <<${JSON.stringify(plan)}>>`;
    const gate = createDb(connectionString, { maxConnections: 1 });
    try {
      if (cancel) await gate.execute(sql`select pg_advisory_lock(${HELD})`);
      const issueId = (await avery("create task", "POST", `/api/companies/${companyId}/issues`, { title: `Plan launch ${++taskNumber}`,
        description, assigneeAgentId: agents.perTurn, status: startedBy === "comment" ? "backlog" : "todo" })).id as string;
      if (startedBy === "comment") await avery("post comment", "POST", `/api/issues/${issueId}/comments`, { body: "How many stages are there?" });
      const runs = () => db.select().from(heartbeatRuns).where(eq(heartbeatRuns.nativeIssueId, issueId));
      if (cancel) {
        await until("the save to be held", async () => (await db.execute<{ n: number }>(sql`select count(*)::int as n from pg_locks
          where locktype = 'advisory' and objid = ${HELD} and not granted`))[0]!.n > 0);
        expect((await runs()).map(run => [run.status, run.resultJson?.prpRunTerminalState])).toEqual([["running", "succeeded"]]);
        const answer = fetch(`${base}/api/issues/${issueId}/cancel`, { method: "POST",
          headers: { "content-type": "application/json", authorization: `Bearer ${lead}` }, body: JSON.stringify({ force: true, reason: "Duplicate" }) });
        await until("the cancel to wait for the task's row", async () => (await db.execute<{ n: number }>(sql`select count(*)::int as n from pg_stat_activity
          where datname = current_database() and wait_event in ('transactionid', 'tuple') and query like 'SELECT id FROM issues%FOR UPDATE'`))[0]!.n > 0, 30_000, 20);
        await gate.execute(sql`select pg_advisory_unlock(${HELD})`);
        expect((await answer).status).toBe(200);
      }
      await until("the run to end and its answer to be chosen", async () => {
        const rows = await runs();
        return rows.length > 0 && rows.every(run => terminal.includes(run.status) && run.resultJson?.presentationDecision && run.issueCommentStatus);
      });
      const comments = await avery<Array<{ body: string; createdByRunId: string | null; authorAgentId: string | null }>>("list comments", "GET",
        `/api/issues/${issueId}/comments`);
      const observed = {
        task: (await avery("read task", "GET", `/api/issues/${issueId}`)).status as string,
        runs: (await runs()).map(run => run.status),
        said: comments.filter(comment => comment.createdByRunId && comment.authorAgentId === agents.perTurn).map(comment => comment.body).sort(),
        cards: (await db.select().from(issueThreadInteractions).where(eq(issueThreadInteractions.issueId, issueId))).map(card => card.status),
      };
      process.stdout.write(`OBS ${JSON.stringify({ plan, startedBy, cancel, ...observed })}\n`);
      return observed;
    } finally {
      await gate.$client.end();
    }
  }
  const cancelled = { task: "cancelled", runs: ["succeeded"], cards: [] };

  realProcessIt("shows the closing message, whether an assignment or a person's message started the turn", async () => {
    expect(await outcome({ final: ANSWER })).toEqual({ ...cancelled, said: [ANSWER] });
    expect(await outcome({ final: ANSWER }, { startedBy: "comment" })).toEqual({ ...cancelled, said: [ANSWER] });
  }, 600_000);

  realProcessIt("shows an answer that stands only in the summary, also after a short note", async () => {
    expect(await outcome({ summary: SUMMARY })).toEqual({ ...cancelled, said: [SUMMARY] });
    expect(await outcome({ summary: SUMMARY, note: NOTE })).toEqual({ ...cancelled, said: [NOTE, SUMMARY].sort() });
  }, 600_000);

  realProcessIt("shows the accepted answer, not what an attempt wrote before it broke off", async () => {
    expect(await outcome({ summary: SUMMARY, breaksOffAfter: "Only the first stage so far" })).toEqual({ ...cancelled, said: [SUMMARY] });
  }, 600_000);

  realProcessIt("does not repeat an answer that is already there, and starts no run for a comment", async () => {
    expect(await outcome({ final: ANSWER, note: ANSWER })).toEqual({ ...cancelled, said: [ANSWER] });
  }, 600_000);

  realProcessIt("does the same beside the turn's own card on a cancelled task as on a live one", async () => {
    const card = "Which stage first?";
    for (const [startedBy, said] of [["assignment", [ANSWER]], ["comment", []]] as const) {
      expect(await outcome({ final: ANSWER, card }, { startedBy })).toEqual({ ...cancelled, said, cards: ["pending"] });
      expect(await outcome({ final: ANSWER, card }, { startedBy, cancel: false })).toEqual({ task: "in_review", runs: ["succeeded"], said, cards: ["pending"] });
    }
  }, 600_000);
});
