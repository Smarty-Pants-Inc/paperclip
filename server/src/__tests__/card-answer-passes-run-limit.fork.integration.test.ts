import { existsSync, mkdtempSync, readFileSync, renameSync, rmSync, writeFileSync } from "node:fs";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { afterEach, describe, expect, it } from "vitest";
import { startServer, until, type Server } from "./helpers/real-server.fork.js";

// Fork. A person who answers an agent's card waits for that agent. On a full server the answer stood in the line behind the agents' own work,
// for hours. The real server as its own process, full with one run, four extra places (PAPERCLIP_SERVER_CARD_ANSWER_EXTRA_RUNS), real agent
// processes, and people who sign in: everything goes through the HTTP routes. An agent works until the test ends its run, and answers a card when
// the test tells it to.
const AGENT = `const fs = require("node:fs"), dir = process.argv[1], run = process.env.PAPERCLIP_RUN_ID; let told = false;
const look = async () => {
  if (fs.existsSync(dir + "/end-" + run)) process.exit(0);
  if (told || !fs.existsSync(dir + "/tell-" + run)) return;
  told = true;
  const { url, body } = JSON.parse(fs.readFileSync(dir + "/tell-" + run, "utf8"));
  const answer = await fetch(url, { method: "POST", body: JSON.stringify(body), headers: { "content-type": "application/json",
    authorization: "Bearer " + process.env.PAPERCLIP_API_KEY, "x-paperclip-run-id": run } });
  fs.writeFileSync(dir + "/told-" + run, String(answer.status));
};
fs.watch(dir, look); look();`;

describe("a person's card answer on a full server", () => {
  let server: Server, dir: string, made = 0;
  afterEach(async () => { await server?.stop(); if (dir) rmSync(dir, { recursive: true, force: true }); }, 60_000);

  type Run = { runId: string; status: string; startedAt: string | null; finishedAt: string | null; execution?: { cause?: string | null } };
  const runs = (task: string) => server.avery<Run[]>("read runs", "GET", `/api/issues/${task}/runs`);
  const states = async (task: string) => (await runs(task)).map(run => run.status).sort();
  const begun = async (task: string) => (await runs(task)).filter(run => run.startedAt);
  const starts = async (task: string, what: string) => (await until(what, async () => { const now = await begun(task); return now.length === 1 && now; }, 60_000))[0]!;
  const put = (name: string, run: Run, text = "") => { writeFileSync(join(dir, "part"), text); renameSync(join(dir, "part"), join(dir, `${name}-${run.runId}`)); };
  const agent = async (name: string, heartbeat: Record<string, unknown> = {}) => (await server.avery("create agent", "POST", `/api/companies/${server.companyId}/agents`, { name,
    role: "engineer", adapterType: "process", adapterConfig: { command: process.execPath, args: ["-e", AGENT, dir], cwd: dir }, runtimeConfig: { heartbeat } })).id as string;
  // A second task of the same title would be the first one again.
  const task = async (assigneeAgentId: string, status = "todo") => (await server.avery("create task", "POST", `/api/companies/${server.companyId}/issues`,
    { title: `Made-up task ${++made}`, status, assigneeAgentId })).id as string;
  const waits = async (task: string) => until("a run waits", async () => (await states(task)).includes("queued"));
  const card = async (issue: string) => { const { id } = await server.avery("create card", "POST", `/api/issues/${issue}/interactions`, { kind: "ask_user_questions",
    continuationPolicy: "wake_assignee", resolverPolicy: "anyone", payload: { version: 1, questions: [{ id: "q", prompt: "Which one?", selectionMode: "single",
      options: [{ id: "a", label: "A" }, { id: "b", label: "B" }] }] } }); return `/api/issues/${issue}/interactions/${id}/respond`; };
  const answer = { answers: [{ questionId: "q", optionIds: ["a"] }] };
  /** A server with one place, which one agent holds, and Avery with an agent of her own. */
  async function fullServer(extraRuns: string) {
    dir = mkdtempSync(join(tmpdir(), "card-answer-"));
    server = await startServer({ runnerAgents: false, env: { PAPERCLIP_SERVER_MAX_RUNNING_RUNS: "1", PAPERCLIP_SERVER_CARD_ANSWER_EXTRA_RUNS: extraRuns } });
    const busy = await agent("Busy"), worker = await agent("Worker"), own = await agent("Avery's own");
    await server.avery("pick own agent", "PUT", `/api/companies/${server.companyId}/primary-agent/me`, { primaryAgentId: own });
    const filling = await task(busy);
    return { worker, own, filling, holder: await starts(filling, "the server is full") };
  }

  it("leaves a guaranteed place to its agent, whichever comes first, the answer or the guaranteed run", async () => {
    const { worker, filling } = await fullServer("4");
    const first = await agent("Guaranteed", { reservedRuns: 1 }), asked = [await task(worker), await task(worker)], plain = await task(worker);
    for (const one of [...asked, plain]) await waits(one);
    // The place is guaranteed before the answer comes. The answer starts, and then the guaranteed agent gets work.
    await server.avery("answer", "POST", await card(asked[0]!), answer);
    await starts(asked[0]!, "the answer's run starts");
    const guaranteed = [await task(first)];
    await starts(guaranteed[0]!, "the guaranteed run starts beside it");
    // The other way round.
    guaranteed.push(await task(await agent("Guaranteed too", { reservedRuns: 1 })));
    await starts(guaranteed[1]!, "another guaranteed run starts");
    await server.avery("answer", "POST", await card(asked[1]!), answer);
    await starts(asked[1]!, "the second answer's run starts beside it");
    for (const one of [filling, ...asked, ...guaranteed]) expect(await states(one)).toEqual(["running"]);
    expect(await begun(plain)).toEqual([]);
  }, 500_000);

  it("changes nothing at 0: the answer waits for its turn, and its page says why", async () => {
    const { worker, own, filling, holder } = await fullServer("0");
    const older = await task(worker), asked = await task(worker);
    for (const one of [older, asked]) await waits(one);
    await server.avery("answer", "POST", await card(asked), answer);
    // A person's own agent still passes. Its start shows that the server has looked at the line since.
    await starts(await task(own), "the person's own agent starts");
    const [waiting] = await runs(asked);
    expect(waiting).toMatchObject({ status: "queued", startedAt: null, execution: { cause: "server_at_capacity" } });
    expect(await states(filling)).toEqual(["running"]);
    await server.avery("close the first task", "PATCH", `/api/issues/${filling}`, { status: "done" });
    put("end", holder);
    await starts(older, "the run that has waited longest starts");
    expect(await begun(asked)).toEqual([]);
  }, 500_000);

  it("starts the run that waits already, and the answer's own run; the answers of an agent and of a person without an own agent wait", async () => {
    const { worker, own, filling, holder } = await fullServer("4");

    // Each of these tasks has a run in the line already, made for another reason. `fresh` has none.
    const [byAgent, byOther, byPerson, plain] = [await task(worker), await task(worker), await task(worker), await task(worker)];
    const fresh = await task(worker, "backlog");
    for (const one of [byAgent, byOther, byPerson, plain]) await until("a run waits", async () => (await states(one)).includes("queued"));
    const cards = { byAgent: await card(byAgent), byOther: await card(byOther), byPerson: await card(byPerson) };

    // Those whose answers do not count come first, so that they had their chance when the person's run starts.
    put("tell", holder, JSON.stringify({ url: server.base + cards.byAgent, body: answer }));
    await until("the agent has answered", async () => existsSync(join(dir, `told-${holder.runId}`)));
    expect(readFileSync(join(dir, `told-${holder.runId}`), "utf8")).toBe("200");
    await server.blake("answer", "POST", cards.byOther, answer);
    expect(await states(byPerson)).toEqual(["queued"]);
    await server.avery("answer", "POST", cards.byPerson, answer);
    const [took] = await until("the waiting run starts with the person's answer", async () => { const now = await begun(byPerson); return now.length === 1 && now; }, 60_000);
    expect(await states(filling)).toEqual(["running"]);

    // The run that took the answer ends without a word, so the server makes another run for this task. The answer is taken: that one waits.
    put("end", took!);
    await until("the task has a next run", async () => (await runs(byPerson)).length === 2);
    await server.avery("open the task", "PATCH", `/api/issues/${fresh}`, { status: "in_review" });
    await server.avery("answer", "POST", await card(fresh), answer);
    await until("the answer's own run starts", async () => (await begun(fresh)).length === 1, 60_000);
    expect(await states(filling)).toEqual(["running"]);
    expect(await begun(byPerson)).toHaveLength(1);
    for (const one of [byAgent, byOther, plain]) expect(await begun(one)).toEqual([]);

    // The fresh answer holds one extra place. Fill three more with partial reviews;
    // each card is still pending, but has a real decision on the first item.
    const review = async () => {
      const issue = await task(worker);
      await until("a review run waits", async () => (await states(issue)).includes("queued"));
      const path = `/api/issues/${issue}/interactions`;
      const { id } = await server.avery("ask for verdicts", "POST", path, {
        kind: "request_item_verdicts", continuationPolicy: "wake_assignee", resolverPolicy: "anyone",
        payload: { version: 1, prompt: "Review both", items: [{ id: "one", label: "One" }, { id: "two", label: "Two" }] },
      });
      const partial = await server.avery("approve first", "POST", `${path}/${id}/verdicts`, { verdicts: [{ id: "one", verdict: "approve" }] });
      expect(partial.status).toBe("pending");
      return issue;
    };
    const extras = [fresh];
    for (let n = 0; n < 3; n++) {
      const issue = await review();
      await until("another answered task starts", async () => (await states(issue)).includes("running"));
      extras.push(issue);
    }
    const fifth = await review();
    // A primary agent still passes. Its start gives dispatch a positive control at the ceiling.
    const personal = await task(own);
    const [ownRun] = await until("the personal agent starts", async () => { const now = await begun(personal); return now.length === 1 && now; });
    put("tell", ownRun!, JSON.stringify({ url: server.base + await card(plain), body: answer }));
    await until("the personal agent has answered", async () => existsSync(join(dir, `told-${ownRun!.runId}`)));
    expect(readFileSync(join(dir, `told-${ownRun!.runId}`), "utf8")).toBe("200");
    for (const issue of [filling, ...extras]) expect(await states(issue)).toEqual(["running"]);
    // Its page says so too: it waits for the server.
    expect(await runs(fifth)).toMatchObject([{ status: "queued", startedAt: null, execution: { cause: "server_at_capacity" } }]);

    // One of the four ends, and the fifth has its place. The one that fills the server goes on.
    const [gone] = await begun(extras[3]!);
    put("end", gone!);
    const next = await starts(fifth, "the end of an extra run lets the fifth answer start");
    expect(await states(filling)).toEqual(["running"]);
    const ended = (await runs(extras[3]!)).find(run => run.runId === gone!.runId);
    expect(ended?.finishedAt).toBeTruthy();
    expect(Date.parse(next.startedAt!)).toBeGreaterThanOrEqual(Date.parse(ended!.finishedAt!));
    for (const one of [byAgent, byOther, plain]) expect(await begun(one)).toEqual([]);
  }, 400_000);
});
