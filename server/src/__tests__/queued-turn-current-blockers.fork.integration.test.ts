import { afterAll, beforeAll, describe, expect } from "vitest";
import { chmodSync, existsSync, readFileSync, renameSync, rmSync, writeFileSync } from "node:fs";
import path from "node:path";
import { eq, inArray } from "drizzle-orm";
import { heartbeatRuns, issueRecoveryActions } from "@paperclipai/db";
import { defaultCapabilityRunnerdBinary } from "../vendor/paperclip-runner/index.js";
import { fakeCodexAppServer, realProcessIt } from "./helpers/native-restart.js";
import { startServer, terminal, until, type Server } from "./helpers/real-server.fork.js";

// Fork. A turn that waited in line reads its blockers as they are when it starts, not as they were when its wake was
// queued. Real server, queue and PostgreSQL, the real Runner and the deterministic Codex protocol fixture as the model.
// The agent takes one run at a time: a first task's turn is held open, so the next wake waits in line, and a person then
// finishes or adds blockers through the HTTP routes. The text is read from what the model received.

/** What a turn's text says about holds. `ids` is set where a text names blockers by id only (the short resumed text). */
type Told = { scope: string[]; blockers: string | null; ids: string | null; treeHold: boolean; short: boolean };

function read(input: string): { text: string; told: Told } {
  const envelope = JSON.parse(input);
  if (envelope.schema === "paperclip.native-continuation.v1") {
    const events = JSON.parse(envelope.events);
    return { text: input, told: { scope: events.executionScope ? [events.executionScope] : [], blockers: null,
      ids: events.unresolvedBlockerIssueIds?.join(", ") ?? null, treeHold: false, short: true } };
  }
  const text = String(envelope.task.prompt);
  const lines = text.split("\n");
  const value = (label: string) => lines.find(line => line.startsWith(label))?.slice(label.length) ?? null;
  return { text, told: { scope: lines.filter(line => /^- (dependency-blocked interaction|execution scope):/.test(line))
    .map(line => line.slice(2)), blockers: value("- unresolved blockers: "), ids: value("- unresolved blocker issue ids: "),
    treeHold: lines.includes("- tree-hold interaction: yes"), short: false } };
}

const REPLY_ONLY = ["dependency-blocked interaction: yes",
  "execution scope: respond or triage the human comment; do not treat blocker-dependent deliverable work as unblocked"];
const NOTHING: Told = { scope: [], blockers: null, ids: null, treeHold: false, short: false };

/** The provider command, keeping every turn's input before the fixture reads it. */
function keepTurnInputs(dir: string) {
  const command = path.join(dir, "codex"), inner = path.join(dir, "codex-inner");
  renameSync(command, inner);
  writeFileSync(command, `#!${process.execPath}
const { spawn } = require("node:child_process");
const { appendFileSync } = require("node:fs");
const { createInterface } = require("node:readline");
const child = spawn(${JSON.stringify(inner)}, process.argv.slice(2), { stdio: ["pipe", "inherit", "inherit"] });
createInterface({ input: process.stdin }).on("line", (line) => {
  let frame = null; try { frame = JSON.parse(line); } catch {}
  if (frame && frame.method === "turn/start") appendFileSync(${JSON.stringify(path.join(dir, "turns.log"))},
    JSON.stringify(frame.params.input.map((item) => item.text ?? "").join("")) + "\\n");
  child.stdin.write(line + "\\n");
});
process.stdin.on("end", () => child.stdin.end());
child.on("exit", (code) => process.exit(code ?? 0));
`);
  chmodSync(command, 0o755);
  return () => existsSync(path.join(dir, "turns.log"))
    ? readFileSync(path.join(dir, "turns.log"), "utf8").split("\n").filter(Boolean).map(line => JSON.parse(line) as string) : [];
}

describe("a turn that waited in line is told its blockers as they are at its start (fork)", () => {
  let server: Server;
  let turns: () => string[];
  let agentId: string;
  let number = 0;

  beforeAll(async () => {
    if (!existsSync(defaultCapabilityRunnerdBinary()) || !existsSync(fakeCodexAppServer)) return;
    server = await startServer();
    turns = keepTurnInputs(server.providerDir);
    agentId = server.agents.perTurn;
    await server.avery("one run at a time", "PATCH", `/api/agents/${agentId}`,
      { runtimeConfig: { heartbeat: { wakeOnDemand: true, maxConcurrentRuns: 1 } } });
  }, 600_000);
  afterAll(async () => { await server?.stop(); }, 120_000);

  const create = async (title: string, body: Record<string, unknown> = {}) =>
    await server.avery("create task", "POST", `/api/companies/${server.companyId}/issues`, { title, status: "todo", ...body }) as
      { id: string; identifier: string; title: string };
  /** An open blocker and a blocked task of the agent that waits on it. */
  const blockedTask = async (...blockerTitles: string[]) => {
    const label = `${++number}`;
    const blockers = [];
    for (const title of blockerTitles) blockers.push(await create(`${title} ${label}`));
    const task = await create(`Move the made-up office ${label}`, { status: "blocked", assigneeAgentId: agentId,
      blockedByIssueIds: blockers.map(blocker => blocker.id) });
    return { task, blockers };
  };
  const update = (taskId: string, body: Record<string, unknown>) =>
    server.avery("update task", "PATCH", `/api/issues/${taskId}`, body);
  const comment = (taskId: string, body: string) => server.avery("post comment", "POST", `/api/issues/${taskId}/comments`, { body });
  const runsOf = (taskId: string) =>
    server.avery<Array<{ runId: string; status: string }>>("list task runs", "GET", `/api/issues/${taskId}/runs`);
  const run = async (runId: string) => (await server.db.select().from(heartbeatRuns).where(eq(heartbeatRuns.id, runId)))[0]!;
  const quiet = () => {
    let seen = 0;
    return until("every run to end", async () => {
      const active = await server.db.select({ id: heartbeatRuns.id }).from(heartbeatRuns)
        .where(inArray(heartbeatRuns.status, ["queued", "running"]));
      seen = active.length ? 0 : seen + 1;
      return seen >= 3;
    }, 240_000);
  };
  /** The run's own fields that say how it was let in. */
  const ownFields = async (runId: string) => {
    const context = (await run(runId)).contextSnapshot as Record<string, any>;
    return { dependencyBlockedInteraction: context.dependencyBlockedInteraction,
      unresolvedBlockerIssueIds: context.unresolvedBlockerIssueIds,
      unresolvedBlockerSummaries: context.unresolvedBlockerSummaries?.map((b: any) => `${b.id} ${b.status}`) };
  };

  /**
   * The wake that `wake` makes on the task waits behind another task's held turn while `meanwhile` happens. Returns what
   * the model then received for it, after checking the run's own fields.
   */
  async function waitInLine(taskId: string, marker: string, wake: () => Promise<unknown>, meanwhile: () => Promise<unknown>) {
    const gate = path.join(server.providerDir, "GATE");
    const held = () => server.providerLog().split("waits to end its turn").length;
    const before = held();
    writeFileSync(gate, "");
    let runId: string, saved: Awaited<ReturnType<typeof ownFields>>, offset: number;
    try {
      await create(`Keep the agent busy ${++number}`, { assigneeAgentId: agentId });
      await until("the other task's turn to be held", async () => held() > before);
      const known = new Set((await runsOf(taskId)).map(r => r.runId));
      await wake();
      runId = (await until("the wake's run to wait in line", async () =>
        (await runsOf(taskId)).find(r => !known.has(r.runId) && r.status === "queued"), 120_000, 50)).runId;
      saved = await ownFields(runId);
      await meanwhile();
      expect((await run(runId)).status, "the run is still in line").toBe("queued");
      offset = turns().length;
    } finally {
      rmSync(gate, { force: true });
    }
    await until("the run that waited to end", async () => terminal.includes((await run(runId)).status));
    await quiet();
    const input = turns().slice(offset).find(turn => turn.includes(marker));
    expect(input, "the model received the run's turn").toBeDefined();
    const after = await run(runId);
    expect(after.status).toBe("succeeded");
    const turn = read(input!);
    // The text never changes the run's own fields. Only the wake of the last blocker may clear them, and then all of them.
    const own = await ownFields(runId);
    if (turn.told.scope.length > 0) expect(own).toEqual(saved);
    else expect([saved, { dependencyBlockedInteraction: undefined, unresolvedBlockerIssueIds: undefined,
      unresolvedBlockerSummaries: undefined }]).toContainEqual(own);
    process.stdout.write(`OBS ${marker} ${JSON.stringify({ atQueue: saved, told: turn.told })}\n`);
    return { ...turn, saved, runId };
  }
  const afterComment = (taskId: string, body: string, meanwhile: () => Promise<unknown>) =>
    waitInLine(taskId, body, () => comment(taskId, body), meanwhile);

  realProcessIt("1: the only blocker finishes while the run is in line: no blocker and no reply-only scope", async () => {
    const { task, blockers: [lease] } = await blockedTask("Sign the lease");
    const turn = await afterComment(task.id, "Question one.", () => update(lease!.id, { status: "done" }));
    expect(turn.saved.dependencyBlockedInteraction).toBe(true);
    expect(turn.told).toEqual(NOTHING);
    expect(turn.text).not.toContain(lease!.title);
    expect(turn.text).toContain("Question one.");
  }, 600_000);

  realProcessIt("2: the blocker is still open at the start: reply only, and the blocker named", async () => {
    const { task, blockers: [lease] } = await blockedTask("Sign the lease");
    const turn = await afterComment(task.id, "Question two.", async () => {});
    expect(turn.told).toEqual({ ...NOTHING, scope: REPLY_ONLY, blockers: `${lease!.identifier} ${lease!.title} (todo)` });
  }, 600_000);

  realProcessIt("3: two blockers, one finishes in line: only the open one, with its state of now", async () => {
    const { task, blockers: [lease, van] } = await blockedTask("Sign the lease", "Order the van");
    const turn = await afterComment(task.id, "Question three.", async () => {
      await update(lease!.id, { status: "done" });
      await update(van!.id, { status: "backlog" });
    });
    expect(turn.told).toEqual({ ...NOTHING, scope: REPLY_ONLY, blockers: `${van!.identifier} ${van!.title} (backlog)` });
    expect(turn.text).not.toContain(lease!.title);
  }, 600_000);

  realProcessIt("4: a second blocker is added while the run is in line: both, the new one with title and state", async () => {
    const { task, blockers: [lease] } = await blockedTask("Sign the lease");
    let van!: Awaited<ReturnType<typeof create>>;
    const turn = await afterComment(task.id, "Question four.", async () => {
      van = await create(`Order the van ${number}`);
      await update(task.id, { blockedByIssueIds: [lease!.id, van.id] });
    });
    expect(turn.told).toEqual({ ...NOTHING, scope: REPLY_ONLY,
      blockers: `${van.identifier} ${van.title} (todo); ${lease!.identifier} ${lease!.title} (todo)` });
  }, 600_000);

  realProcessIt("5: in a conversation that goes on, the short text drops the blocker that finished in line", async () => {
    const label = `${++number}`;
    const lease = await create(`Sign the lease ${label}`);
    // The task's first turn ends; the next comment's turn resumes that conversation and gets the short text.
    const task = await create(`Move the made-up office ${label}`, { assigneeAgentId: agentId });
    await until("the first turn", async () => (await runsOf(task.id)).some(r => r.status === "succeeded"));
    await quiet();
    await update(task.id, { status: "blocked", blockedByIssueIds: [lease.id] });
    const turn = await afterComment(task.id, "Question five.", () => update(lease.id, { status: "done" }));
    expect(turn.saved.dependencyBlockedInteraction).toBe(true);
    expect(turn.told).toEqual({ ...NOTHING, short: true });
    expect(turn.text).toContain("Question five.");
  }, 600_000);

  realProcessIt("6: the blocker finishes in line and a pause set meanwhile holds the task: the waiting run never starts", async () => {
    const { task, blockers: [lease] } = await blockedTask("Sign the lease");
    const gate = path.join(server.providerDir, "GATE");
    const held = () => server.providerLog().split("waits to end its turn").length;
    const before = held();
    writeFileSync(gate, "");
    let runId: string, offset: number;
    try {
      await create(`Keep the agent busy ${++number}`, { assigneeAgentId: agentId });
      await until("the other task's turn to be held", async () => held() > before);
      await comment(task.id, "Question six.");
      runId = (await until("the comment's run to wait in line", async () =>
        (await runsOf(task.id)).find(r => r.status === "queued"), 120_000, 50)).runId;
      offset = turns().length;
      await server.avery("pause task", "POST", `/api/issues/${task.id}/tree-holds`, { mode: "pause" });
      await update(lease!.id, { status: "done" });
    } finally {
      rmSync(gate, { force: true });
    }
    await quiet();
    expect((await run(runId)).status).toBe("cancelled");
    expect((await runsOf(task.id)).map(r => r.status)).toEqual(["cancelled"]);
    expect(turns().slice(offset).filter(turn => turn.includes("Question six."))).toEqual([]);
  }, 600_000);

  realProcessIt("6: the blocker finishes in line and a person's question opened meanwhile holds the task", async () => {
    const { task, blockers: [lease] } = await blockedTask("Sign the lease");
    let question!: { id: string };
    await afterComment(task.id, "Question six again.", async () => {
      question = await server.avery("ask a question", "POST", `/api/issues/${task.id}/interactions`, { kind: "ask_user_questions",
        continuationPolicy: "wake_assignee", payload: { version: 1, questions: [{ id: "floor", prompt: "Which floor?",
          selectionMode: "single", options: [{ id: "one", label: "One" }, { id: "two", label: "Two" }] }] } });
      await update(lease!.id, { status: "done" });
    });
    const cards = await server.avery<Array<{ id: string; status: string }>>("list questions", "GET", `/api/issues/${task.id}/interactions`);
    expect(cards.find(card => card.id === question.id)?.status).toBe("pending");
    expect((await server.avery("read task", "GET", `/api/issues/${task.id}`)).status).toBe("in_review");
  }, 600_000);

  /** A blocked task that also waits on a made-up record requirement that its record does not meet. */
  async function heldTask() {
    const { avery, companyId } = server;
    const database = await avery("create database", "POST", `/api/companies/${companyId}/record-databases`,
      { path: `deliveries-${++number}`, name: `Deliveries ${number}` }) as { id: string };
    const record = await avery("create record", "POST", `/api/companies/${companyId}/record-databases/${database.id}/records`,
      { title: "Delivery" }) as { id: string };
    const { requirement } = await avery("create requirement", "POST", `/api/companies/${companyId}/requirements`,
      { key: `approved-${number}`, title: "Approved", kind: "state", ownerDatabaseId: database.id,
        predicate: { kind: "record", recordId: "self", cel: 'title == "Approved"' } }) as { requirement: { id: string } };
    const { requirements: [required] } = await avery("require it of the record", "PUT",
      `/api/companies/${companyId}/records/${record.id}/requirements`, { items: [{ requirementId: requirement.id }] }) as
      { requirements: Array<{ id: string; outcome?: string; cachedOutcome?: string }> };
    const lease = await create(`Sign the lease ${++number}`);
    const { tasks: [made] } = await avery("create held task", "POST", `/api/companies/${companyId}/coordination/tasks`,
      { tasks: [{ title: `Move the made-up office ${number}`, status: "blocked", assigneeAgentId: agentId,
        blockedByIssueIds: [lease.id], blockedByRecordRequirementIds: [required!.id] }] }) as { tasks: Array<{ issueId: string }> };
    await quiet();
    return { taskId: made!.issueId, lease };
  }

  realProcessIt("7: the blocker is done and an unmet record requirement still holds the task: reply only, none named", async () => {
    const { taskId, lease } = await heldTask();
    await update(lease.id, { status: "done" });
    await quiet();
    const turn = await afterComment(taskId, "Question seven.", async () => {});
    expect(turn.saved.dependencyBlockedInteraction).toBe(true);
    expect(turn.told).toEqual({ ...NOTHING, scope: REPLY_ONLY });
    expect(turn.text).not.toContain(lease.title);
  }, 600_000);

  realProcessIt("7: the same when the blocker finishes while the run is in line", async () => {
    const { taskId, lease } = await heldTask();
    const turn = await afterComment(taskId, "Question seven in line.", () => update(lease.id, { status: "done" }));
    expect(turn.told).toEqual({ ...NOTHING, scope: REPLY_ONLY });
    expect(turn.text).not.toContain(lease.title);
  }, 600_000);

  realProcessIt("8: a stall notice drops the blocker that finished and does not name one added in line", async () => {
    const { task, blockers: [lease, van] } = await blockedTask("Sign the lease", "Order the van");
    let movers!: Awaited<ReturnType<typeof create>>;
    // The stall itself is a recovery action that needs a person; only exhausted retries make one, so it is inserted.
    // The server's own sweep then finds it and queues the notice.
    const turn = await waitInLine(task.id, task.title, () => server.db.insert(issueRecoveryActions).values({
      companyId: server.companyId, sourceIssueId: lease!.id, kind: "run_recovery", status: "escalated", ownerType: "board",
      cause: "execution_recovery_budget_exhausted", fingerprint: `made-up-${lease!.id}`, nextAction: "Retry the run" }), async () => {
      await update(van!.id, { status: "done" });
      movers = await create(`Book the movers ${number}`);
      await update(task.id, { blockedByIssueIds: [lease!.id, van!.id, movers.id] });
    });
    expect(((await run(turn.runId)).contextSnapshot as Record<string, unknown>).wakeReason).toBe("issue_blocker_stalled");
    expect(turn.told).toEqual({ ...NOTHING, scope: REPLY_ONLY, blockers: `${lease!.identifier} ${lease!.title} (todo)` });
    expect(turn.text).toContain("## Stalled dependency");
    expect(turn.text).not.toContain(van!.title);
    expect(turn.text).not.toContain(movers.title);
  }, 600_000);
});
