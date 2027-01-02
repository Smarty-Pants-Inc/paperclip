import { afterAll, beforeAll, describe, expect } from "vitest";
import { existsSync, rmSync, writeFileSync } from "node:fs";
import path from "node:path";
import { sql } from "drizzle-orm";
import { defaultCapabilityRunnerdBinary } from "../vendor/paperclip-runner/index.js";
import { fakeCodexAppServer, realProcessIt } from "./helpers/native-restart.js";
import { startServer, terminal, until, type Server } from "./helpers/real-server.fork.js";

// Fork. A Codex agent asks a question while it works, the person answers, and the running turn takes the answer. Then the person
// pauses the task or the agent, which cancels that turn, and resumes. The agent's next turn has the answer, at once. After a Stop
// the answer waits for the person's next message. Driven through the real server's HTTP routes, with the real runner daemon and the
// deterministic Codex fixture, which stands in for the model: what counts is what it was given.

type Kind = "per_turn" | "warm";
const kinds: Kind[] = ["per_turn", "warm"];
const note = "so you may have seen it before";
/** The person's choice as the agent reads it: in the card's own result, or in the sentence a held answer arrives as. */
const hasAnswer = (input: string) => /optionIds[^\]]*mint/.test(input) || input.includes("Which plant?: Mint");
/** From the press of Resume to the turn that has the answer. The agent itself needs about three seconds to be ready again. */
const SOON_MS = 20_000;

// An open task with the same title would be answered instead of a new one, and an agent's name is its own.
let number = 0;

/** A new agent at work on a new task, whose answered question has gone into the running turn. */
async function answerInTheTurn(server: Server, kind: Kind, options: { modelReadsIt?: true } = {}) {
  const { avery, base, companyId, db, given, hire, providerDir } = server;
  const agentId = await hire(`Gardener ${++number}`, kind);
  const reads = path.join(providerDir, "READS");
  if (options.modelReadsIt) writeFileSync(reads, ""); else rmSync(reads, { force: true });
  const holdNextTurn = () => writeFileSync(path.join(providerDir, "HOLD"), "");
  holdNextTurn();
  const before = given().length, inputs = () => given().slice(before);
  const issueId = (await avery("create task", "POST", `/api/companies/${companyId}/issues`, { title: `Plan the made-up garden ${number}`,
    description: "Plan it.", assigneeAgentId: agentId, status: "todo" })).id as string;
  const runs = async () => await db.execute<{ id: string; status: string }>(sql`select id, status from heartbeat_runs
    where issue_id = ${issueId}::uuid or native_issue_id = ${issueId}::uuid order by created_at`);
  await until("the agent's turn", async () => inputs().length === 1);
  const agentKey = async (id: string) => (await avery("create agent key", "POST", `/api/agents/${id}/keys`, { name: "fixture" })).token as string;
  const asAgent = async (key: string, runId: string, url: string, body: unknown) => {
    const answer = await fetch(`${base}${url}`, { method: "POST", body: JSON.stringify(body),
      headers: { "content-type": "application/json", authorization: `Bearer ${key}`, "x-paperclip-run-id": runId } });
    if (!answer.ok) throw new Error(`the agent's call -> ${answer.status}`);
    return await answer.json() as { id: string };
  };
  const card = await asAgent(await agentKey(agentId), (await runs())[0]!.id, `/api/issues/${issueId}/interactions`, { kind: "ask_user_questions",
    continuationPolicy: "wake_assignee", payload: { version: 1, questions: [{ id: "plant", prompt: "Which plant?", selectionMode: "single",
      options: [{ id: "mint", label: "Mint" }, { id: "sage", label: "Sage" }] }] } });
  await avery("answer the card", "POST", `/api/issues/${issueId}/interactions/${card.id}/respond`,
    { answers: [{ questionId: "plant", optionIds: ["mint"] }] });
  /** The person presses Steer on what waits. The server does it by itself when they take longer. */
  const steer = (id: string, arrived: (input: string) => boolean) => until("the running turn to take it", async () => {
    if (inputs().some(given => given.method === "turn/steer" && arrived(given.input))) return true;
    const queue = await avery("read queue", "GET", `/api/issues/${issueId}/queued-comments`);
    if (queue.steeringDisposition !== "available" || !queue.entries.some((entry: { comment: { id: string } }) => entry.comment.id === id)) return false;
    await avery("steer", "POST", `/api/issues/${issueId}/queued-comments/${id}/steer`,
      { queueId: queue.queueId, revision: queue.revision, targetRunId: (await runs()).at(-1)!.id });
    return false;
  }, 30_000);
  await steer(card.id, hasAnswer);
  const delivery = async () => (await db.execute<{ status: string }>(sql`select status from issue_question_response_deliveries
    where interaction_id = ${card.id}::uuid`))[0]!.status;
  // The server has written down that the turn has it (and, where the model says so, that it was read).
  await until("the server to note it", async () => (await delivery()) === (options.modelReadsIt ? "delivered" : "reserved"), 30_000);
  const turnsEnd = () => until("the turn to end", async () => (await runs()).every(run => terminal.includes(run.status)), 60_000);
  const message = (body: string) => avery("write a message", "POST", `/api/issues/${issueId}/comments`, { body });
  return { agentId, agentKey, asAgent, delivery, holdNextTurn, inputs, issueId, message, runs, steer, turnsEnd,
    stop: async () => { await avery("stop", "POST", `/api/heartbeat-runs/${(await runs()).at(-1)!.id}/cancel`, {}); await turnsEnd(); } };
}
type Work = Awaited<ReturnType<typeof answerInTheTurn>>;

const pauseTask = ({ avery }: Server, { issueId }: Work) => avery("pause the task", "POST", `/api/issues/${issueId}/tree-holds`, { mode: "pause" });
/** The page's Resume of a task has a box, "Wake affected agents". It isn't ticked unless the person does it. */
const resumeTask = (wakeAgents: boolean) => async ({ avery, db }: Server, { issueId }: Work) => {
  const [hold] = await db.execute<{ id: string }>(sql`select id from issue_tree_holds where root_issue_id = ${issueId}::uuid and status = 'active'`);
  await avery("resume the task", "POST", `/api/issues/${issueId}/tree-holds/${hold!.id}/release`, { metadata: { wakeAgents } });
};
/** The Pause and the Resume, as the person presses them. */
const pauses = {
  "the task": { pause: pauseTask, resume: resumeTask(false) },
  "the task, with its agents woken,": { pause: pauseTask, resume: resumeTask(true) },
  "the agent": {
    pause: ({ avery }: Server, { agentId }: Work) => avery("pause the agent", "POST", `/api/agents/${agentId}/pause`),
    resume: ({ avery }: Server, { agentId }: Work) => avery("resume the agent", "POST", `/api/agents/${agentId}/resume`),
  },
  "the company": {
    pause: ({ avery, companyId }: Server) => avery("pause the company", "PATCH", `/api/companies/${companyId}`, { status: "paused" }),
    resume: ({ avery, companyId }: Server) => avery("resume the company", "PATCH", `/api/companies/${companyId}`, { status: "active" }),
  },
};

describe("a Pause of a Codex agent's turn keeps the person's answer for the Resume, on the real server (fork)", () => {
  let server: Server | null = null;
  beforeAll(async () => {
    if (existsSync(defaultCapabilityRunnerdBinary()) && existsSync(fakeCodexAppServer)) server = await startServer();
  }, 600_000);
  afterAll(async () => { await server?.stop(); }, 120_000);

  /** Pause, Resume, and the next turn: what the agent is given in it. */
  async function throughAPause(work: Work, paused: keyof typeof pauses) {
    const given = work.inputs().length;
    await pauses[paused].pause(server!, work);
    await work.turnsEnd();
    expect(work.inputs()).toHaveLength(given);
    await pauses[paused].resume(server!, work);
    const next = await until("the next turn", async () => work.inputs()[given], SOON_MS);
    await until("the answer to be delivered", async () => (await work.delivery()) === "delivered", 30_000);
    await work.turnsEnd();
    return next;
  }

  realProcessIt.each([
    ...kinds.flatMap(kind => (["the task", "the agent"] as const).map(paused => ({ kind, paused }))),
    { kind: "per_turn" as const, paused: "the task, with its agents woken," as const },
    { kind: "per_turn" as const, paused: "the company" as const },
  ])("the person pauses and resumes $paused ($kind): the next turn has the answer, and is told that it may have been read", async ({ kind, paused }) => {
    const work = await answerInTheTurn(server!, kind);
    const next = await throughAPause(work, paused);
    expect(next.method).toBe("turn/start");
    expect(hasAnswer(next.input)).toBe(true);
    expect(next.input).toContain(note);
    // Once: nothing else waits to start with it.
    expect(work.inputs().filter(given => hasAnswer(given.input))).toHaveLength(2);
    expect(await work.runs()).toHaveLength(2);
  }, 300_000);

  realProcessIt("the model is known to have read the answer before the task's Pause: it stays part of what the agent knows, without that sentence", async () => {
    const next = await throughAPause(await answerInTheTurn(server!, "per_turn", { modelReadsIt: true }), "the task");
    expect(hasAnswer(next.input)).toBe(true);
    expect(next.input).not.toContain(note);
  }, 300_000);

  realProcessIt.each(kinds.map(kind => ({ kind })))("a Stop stays a Stop ($kind): the answer waits for the person's next message", async ({ kind }) => {
    const work = await answerInTheTurn(server!, kind);
    await work.stop();
    expect(await work.delivery()).toBe("held");
    await new Promise(resolve => setTimeout(resolve, 12_000)); // Longer than the server's next look at its queue.
    expect(work.inputs()).toHaveLength(2);
    expect(await work.delivery()).toBe("held");
    await work.message("Go on, please.");
    const next = await until("the next turn", async () => work.inputs()[2], SOON_MS);
    expect(next.input).toContain("Go on, please.");
    expect(hasAnswer(next.input)).toBe(true);
    expect(next.input).not.toContain(note);
    await work.turnsEnd();
  }, 300_000);

  realProcessIt.each([{ paused: "the task" as const }, { paused: "the agent" as const }])(
    "an answer that a Stop had held goes into another turn with the person's message, and that turn is cut by a Pause of $paused", async ({ paused }) => {
      const { avery, companyId, db, hire } = server!;
      const work = await answerInTheTurn(server!, "per_turn");
      await work.stop();
      // Another agent writes on the task from its own work. That starts a turn, and it doesn't bring the held answer.
      const other = await hire(`Neighbour ${number}`, "per_turn");
      work.holdNextTurn();
      const fence = (await avery("create task", "POST", `/api/companies/${companyId}/issues`, { title: `Paint the made-up fence ${number}`,
        assigneeAgentId: other, status: "todo" })).id as string;
      const all = server!.given, before = all().length;
      await until("the other agent's turn", async () => all().length > before);
      const [otherRun] = await db.execute<{ id: string }>(sql`select id from heartbeat_runs where agent_id = ${other}::uuid and status = 'running'`);
      work.holdNextTurn();
      const started = all().length;
      await work.asAgent(await work.agentKey(other), otherRun!.id, `/api/issues/${work.issueId}/comments`, { body: "Please look at the fence, too.", resume: true });
      await until("the turn for that comment", async () => all().length > started);
      expect(hasAnswer(all()[started]!.input)).toBe(false);
      const said = (await work.message("Use what I answered, please.")).id as string;
      await work.steer(said, input => input.includes("Use what I answered, please."));
      expect(hasAnswer(all().at(-1)!.input)).toBe(true);
      await until("the server to note it", async () => (await work.delivery()) === "reserved", 30_000);
      const next = await throughAPause(work, paused);
      expect(hasAnswer(next.input)).toBe(true);
      expect(next.input).toContain(note);
      await avery("close the other task", "PATCH", `/api/issues/${fence}`, { status: "cancelled" });
    }, 300_000);
});
