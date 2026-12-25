import { afterAll, beforeAll, describe, expect, it } from "vitest";
import { readFileSync, writeFileSync } from "node:fs";
import path from "node:path";
import { sql } from "drizzle-orm";
import { company, ended, nativeAgent, nativeBinaries, runsOf, startServer, until, type Json, type Server } from "./helpers/moved-task-server.js";

// A message waits while a run made AFTER it works in the same conversation, on the real server with the real runner daemon
// and the repository's Codex fixture. The waiting run, and the message after it, go on in that conversation. The one thing
// written past the server's routes is the waiting run's creation time: no route makes a later-made run go first on demand.
describe.skipIf(!nativeBinaries)("a run that waited behind a later-made one, on the real server", () => {
  let server: Server | null = null;
  beforeAll(async () => {
    server = await startServer();
    // The fixture keeps its threads in a file per process. A conversation that goes on in the next process needs one file;
    // the task that only holds the slot keeps its own.
    const command = path.join(server.providerDir, "codex"), source = readFileSync(command, "utf8"), own = '"/state-" + process.pid + ".json"';
    expect(source).toContain(own);
    writeFileSync(command, source.replace(own, '(held ? "/held.json" : "/state.json")'));
  }, 600_000);
  afterAll(async () => { await server?.stop(); server = null; }, 120_000);

  it.each(["after", "before"] as const)("keeps the conversation when it was made %s the run that ran first", async made => {
    const s = server!, c = await company(s, `saved last ${made}`, ["A"]), agent = await nativeAgent(s, c.id, `Agent ${made}`);
    // One run at a time, so a message can wait.
    await s.api("one slot", "PATCH", `/agents/${agent}`, { runtimeConfig: { heartbeat: { enabled: false, wakeOnDemand: true, maxConcurrentRuns: 1 } } });
    const create = async (title: string) => (await s.api<Json>("create task", "POST", `/companies/${c.id}/issues`, { title, description: "Read the made-up report.",
      projectId: c.projects.A, assigneeAgentId: agent, status: "todo" })).id as string;
    const facts = async (id: string) => (await s.db.execute<Json>(sql`select status, native_session_id as session, runner_profile_json#>>'{sessionCheckpoint,providerSessionId}' as thread,
      runner_profile_json#>>'{sessionContinuity,reason}' as reason, error_code, error from heartbeat_runs where id = ${id}`))[0]!;
    /** A person's message through the route; the run that carries it. */
    const say = async (issueId: string, body: string) => {
      const comment = await s.api<Json>("comment", "POST", `/issues/${issueId}/comments`, { body });
      return (await until("the message's run", async () => (await runsOf(s, c.id, issueId)).find(run => run.wakeCommentIds.includes(comment.id)))).id;
    };
    const issueId = await create("Count the coins");
    const first = await until("the first run", async () => (await runsOf(s, c.id, issueId))[0]);
    await ended(s, c.id, issueId, first.id);
    const ran = await say(issueId, "One: count the green coins.");
    await ended(s, c.id, issueId, ran);

    // Another task holds the agent's slot, so the next message waits.
    writeFileSync(path.join(s.providerDir, "CAPACITY"), "");
    const since = s.providerLog().length;
    const holder = await create("Hold the slot");
    await until("the slot to be held", async () => s.providerLog().slice(since).includes("holds its turn"), 240_000);
    const waiting = await say(issueId, "Two: count the blue coins.");
    expect((await runsOf(s, c.id, issueId)).find(run => run.id === waiting)?.status).toBe("queued");
    if (made === "before") await s.db.execute(sql`update heartbeat_runs set created_at = (select created_at - interval '3 seconds' from heartbeat_runs where id = ${ran})
      where id = ${waiting}`);
    writeFileSync(path.join(s.providerDir, "RELEASE"), "");
    await ended(s, c.id, issueId, waiting);
    const next = await say(issueId, "Three: count the amber coins.");
    await ended(s, c.id, issueId, next);

    const rows = { first: await facts(first.id), ran: await facts(ran), waiting: await facts(waiting), next: await facts(next) };
    const [pointer] = await s.db.execute<Json>(sql`select last_run_id as run, session_params_json->>'sessionId' as session from agent_task_sessions
      where company_id = ${c.id} and task_key = ${issueId}`);
    process.stdout.write(`OBS ${JSON.stringify({ made, holder: holder.slice(0, 8), rows, pointer, log: s.providerLog().slice(since) })}\n`);
    expect(rows.ran.status).toBe("succeeded");
    expect({ status: rows.waiting.status, session: rows.waiting.session, thread: rows.waiting.thread })
      .toEqual({ status: "succeeded", session: rows.ran.session, thread: rows.ran.thread });
    expect({ status: rows.next.status, session: rows.next.session, thread: rows.next.thread })
      .toEqual({ status: "succeeded", session: rows.ran.session, thread: rows.ran.thread });
    expect(pointer).toEqual({ run: next, session: rows.ran.session });
  }, 900_000);
});
