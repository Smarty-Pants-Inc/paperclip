// test-budget:allow-standalone-db: two real server processes share one database and wait out one real pause.
import { execFileSync, spawn, type ChildProcess } from "node:child_process";
import { randomBytes, randomUUID } from "node:crypto";
import { mkdir, mkdtemp, rm, writeFile } from "node:fs/promises";
import { createServer as createHttpServer, type ServerResponse } from "node:http";
import { createServer as createNetServer, type AddressInfo } from "node:net";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { createInterface } from "node:readline";
import { fileURLToPath } from "node:url";
import { createDb, type Db } from "@paperclipai/db";
import { afterAll, beforeAll, describe, expect, it } from "vitest";
import { heartbeatService } from "../services/heartbeat.js";
import { getEmbeddedPostgresTestSupport, startEmbeddedPostgresTestDatabase } from "./helpers/embedded-postgres.js";

// An agent whose last two runs on a task left nothing visible there rests for two minutes. Another agent's comment in
// that pause must start it once, when the pause ends. Everything here goes over HTTP to two real server processes on
// one database; the agents are real programs, and the pause is the real one. All tasks share the same two minutes.
const serverRoot = fileURLToPath(new URL("../..", import.meta.url));
const support = await getEmbeddedPostgresTestSupport();
const PAUSE_MS = 120_000;
/** Longer than the 30 seconds after which a server looks again for saved wakes. */
const NOTHING_FOLLOWS_MS = 40_000;

type Run = { id: string; status: string; createdAt: string; startedAt: string | null; finishedAt: string | null };
type Task = { id: string; status: string; title: string; assigneeAgentId: string | null };
type Resting = { agent: string; task: string; quietRuns: string[]; pauseEnds: number };

describe.skipIf(!support.supported)("another agent's comment to an agent that rests after two quiet runs", () => {
  let database: Awaited<ReturnType<typeof startEmbeddedPostgresTestDatabase>>;
  let db: Db;
  let home: string;
  let company: string;
  let stopping = false;
  const servers: { child: ChildProcess; origin: string; exited: boolean }[] = [];

  // The commenting agent's program hands its run's own key to the test and works until the test lets it go.
  // Every other agent's program asks here if it has something to say: not in its first two runs, and after that always.
  let lead: { key: string; run: string };
  let releaseLead: ServerResponse | undefined;
  let leadArrived: () => void;
  const leadWorks = new Promise<void>(resolve => { leadArrived = resolve; });
  const runsSeen = new Map<string, number>();
  /** The agents whose next run stays at work until the test lets it go. */
  const kept = new Map<string, { arrived: () => void; letGo?: () => void }>();
  const desk = createHttpServer(async (request, response) => {
    if (request.url === "/lead") {
      let body = "";
      for await (const chunk of request) body += chunk;
      lead = JSON.parse(body);
      releaseLead = response;
      leadArrived();
      return;
    }
    const seen = (runsSeen.get(request.url!) ?? 0) + 1;
    runsSeen.set(request.url!, seen);
    const keep = kept.get(request.url!);
    if (keep && !keep.letGo) {
      keep.letGo = () => response.end("speak");
      keep.arrived();
      return;
    }
    response.end(seen > 2 ? "speak" : "");
  });
  const deskUrl = () => `http://127.0.0.1:${(desk.address() as AddressInfo).port}`;
  const workerProgram = () => `(async () => {
    const { PAPERCLIP_API_URL: api, PAPERCLIP_API_KEY: key, PAPERCLIP_RUN_ID: run, PAPERCLIP_AGENT_ID: agent } = process.env;
    if (await (await fetch(${JSON.stringify(deskUrl())} + "/" + agent)).text() !== "speak") return;
    const headers = { authorization: "Bearer " + key, "x-paperclip-run-id": run, "content-type": "application/json" };
    const { contextSnapshot } = await (await fetch(api + "/api/heartbeat-runs/" + run, { headers })).json();
    const said = await fetch(api + "/api/issues/" + contextSnapshot.issueId + "/comments", { method: "POST", headers, body: JSON.stringify({ body: "Done with that." }) });
    if (!said.ok) throw new Error(await said.text());
  })()`;

  async function startServer(index: number) {
    const reservation = createNetServer();
    await new Promise<void>(resolve => reservation.listen(0, "127.0.0.1", resolve));
    const port = (reservation.address() as AddressInfo).port;
    await new Promise<void>(resolve => reservation.close(() => resolve()));
    const origin = `http://127.0.0.1:${port}`;
    const directory = join(home, `server-${index}`);
    await mkdir(directory);
    const configPath = join(directory, "config.json");
    await writeFile(configPath, JSON.stringify({
      $meta: { version: 1, updatedAt: new Date().toISOString(), source: "onboard" },
      database: { mode: "postgres", connectionString: database.connectionString, backup: { enabled: false, intervalMinutes: 60, dir: join(directory, "backups") } },
      logging: { mode: "file", logDir: join(directory, "logs") },
      server: { deploymentMode: "local_trusted", exposure: "private", bind: "loopback", host: "127.0.0.1", port, serveUi: false },
      auth: { baseUrlMode: "auto", disableSignUp: false },
      storage: { provider: "local_disk", localDisk: { baseDir: join(home, "storage") } },
      secrets: { provider: "local_encrypted", strictMode: false, localEncrypted: { keyFilePath: join(home, "master.key") } },
      telemetry: { enabled: false }, updates: { checkEnabled: false },
    }), { mode: 0o600 });
    const child = spawn(process.execPath, ["--import", join(serverRoot, "node_modules/tsx/dist/loader.mjs"), join(serverRoot, "src/index.ts")], {
      cwd: serverRoot, stdio: ["ignore", "pipe", "pipe"],
      env: {
        PATH: process.env.PATH, TMPDIR: process.env.TMPDIR, HOME: directory, NODE_ENV: "test",
        PAPERCLIP_HOME: directory, PAPERCLIP_CONFIG: configPath, PAPERCLIP_INSTANCE_ID: "rewake-pause",
        DATABASE_URL: database.connectionString, PAPERCLIP_API_URL: origin,
        PAPERCLIP_CROSS_PROCESS_WORK: "true",
        PAPERCLIP_CROSS_PROCESS_DIRECT_DATABASE_ENDPOINTS: new URL(database.connectionString).host,
        PAPERCLIP_AGENT_JWT_SECRET: secrets.jwt, PAPERCLIP_DECISION_SIGNING_SECRET: secrets.decision,
        PAPERCLIP_TOOL_ACTION_SIGNING_SECRET: secrets.toolAction,
        PAPERCLIP_ANNOUNCEMENTS_ENABLED: "false", PAPERCLIP_DB_BACKUP_ENABLED: "false", PAPERCLIP_UI_DEV_MIDDLEWARE: "false",
        PAPERCLIP_MIGRATION_PROMPT: "never", PAPERCLIP_LOG_LEVEL: "info",
      },
    });
    const server = { child, origin, exited: false };
    servers.push(server);
    const output: string[] = [];
    child.once("exit", (code, signal) => {
      server.exited = true;
      if (!stopping) console.error(`Server ${index} exited early (${code ?? signal}):\n${output.slice(-40).join("\n")}`);
    });
    await new Promise<void>((resolve, reject) => {
      const fail = (why: string) => reject(new Error(`${why}:\n${output.slice(-40).join("\n")}`));
      const timer = setTimeout(() => fail("Server not ready by the deadline"), 180_000);
      child.once("exit", () => { clearTimeout(timer); fail("Server exited before it was ready"); });
      for (const stream of [child.stdout!, child.stderr!]) {
        createInterface({ input: stream }).on("line", text => {
          output.push(text.slice(0, 300));
          if (output.length > 200) output.shift();
          if (text.includes("Server startup recovery complete")) { clearTimeout(timer); resolve(); }
        });
      }
    });
  }
  const secrets = { jwt: randomUUID(), decision: `${randomUUID()}${randomUUID()}`, toolAction: randomUUID() };

  async function call(server: number, method: string, path: string, body?: unknown, headers: Record<string, string> = {}): Promise<any> {
    const { origin } = servers[server]!;
    const response = await fetch(`${origin}/api${path}`, { method, headers: { origin, "content-type": "application/json", ...headers },
      body: body === undefined ? undefined : JSON.stringify(body) });
    const reply = await response.json().catch(() => null);
    expect(response.ok, `${method} ${path}: ${response.status} ${JSON.stringify(reply)}`).toBe(true);
    return reply;
  }
  /** A person at the board, on the first server. */
  const person = (method: string, path: string, body?: unknown) => call(0, method, path, body);
  /** The commenting agent, inside its own live run, on the second server. */
  const leadAgent = (method: string, path: string, body?: unknown) =>
    call(1, method, path, body, { authorization: `Bearer ${lead.key}`, "x-paperclip-run-id": lead.run });

  const hire = async (name: string, args: string[]) => (await person("POST", `/companies/${company}/agents`, { name, role: "engineer",
    adapterType: "process", adapterConfig: { command: process.execPath, args } })).id as string;
  const runsOf = async (agent: string, task: string): Promise<(Run & { comments: string[] })[]> => {
    const listed = await person("GET", `/companies/${company}/heartbeat-runs?agentId=${agent}`) as Run[];
    const runs = await Promise.all(listed.map(async run => {
      const context = (await person("GET", `/heartbeat-runs/${run.id}`)).contextSnapshot ?? {};
      return { ...run, task: context.issueId as string, comments: (context.wakeCommentIds ?? []) as string[] };
    }));
    return runs.filter(run => run.task === task).sort((a, b) => a.createdAt.localeCompare(b.createdAt));
  };
  const newRuns = async (resting: Resting) => (await runsOf(resting.agent, resting.task)).filter(run => !resting.quietRuns.includes(run.id));
  const until = (time: number) => new Promise<void>(resolve => setTimeout(resolve, Math.max(0, time - Date.now())));

  /** A new agent does its first task twice without a word: the assignment, and Paperclip's own reminder to comment. */
  async function restAfterTwoQuietRuns(name: string, status = "todo"): Promise<Resting> {
    const agent = await hire(name, ["-e", workerProgram()]);
    const task = (await person("POST", `/companies/${company}/issues`, { title: `Task of ${name}`, status, assigneeAgentId: agent })).id as string;
    let quiet: Run[] = [];
    await expect.poll(async () => { quiet = await runsOf(agent, task); return quiet.map(run => run.status); },
      { timeout: 90_000, interval: 250 }).toEqual(["succeeded", "succeeded"]);
    // The second run lets go of the task a moment after it has ended.
    await expect.poll(async () => (await person("GET", `/issues/${task}`)).executionRunId, { timeout: 30_000, interval: 250 }).toBeNull();
    return { agent, task, quietRuns: quiet.map(run => run.id), pauseEnds: Date.parse(quiet[1]!.finishedAt!) + PAUSE_MS };
  }
  const comment = async (who: typeof person, resting: Resting, body: string, more: object = {}) =>
    (await who("POST", `/issues/${resting.task}/comments`, { body, ...more })).id as string;
  /** The other way to send a comment: in an update of the task, which leaves two entries in the activity log. */
  const commentInUpdate = async (who: typeof person, resting: Resting, body: string, more: object = {}) =>
    (await who("PATCH", `/issues/${resting.task}`, { comment: body, ...more })).comment.id as string;

  beforeAll(async () => {
    database = await startEmbeddedPostgresTestDatabase("rewake-pause-");
    db = createDb(database.connectionString);
    home = await mkdtemp(join(tmpdir(), "rewake-pause-"));
    await writeFile(join(home, "master.key"), randomBytes(32).toString("base64"), { mode: 0o600 });
    await new Promise<void>(resolve => desk.listen(0, "127.0.0.1", resolve));
    await startServer(0);
    await startServer(1);
    company = (await person("POST", "/companies", { name: "Made-up company" })).id;
    const program = `fetch(${JSON.stringify(`${deskUrl()}/lead`)}, { method: "POST",
      body: JSON.stringify({ key: process.env.PAPERCLIP_API_KEY, run: process.env.PAPERCLIP_RUN_ID }) }).then(reply => reply.text())`;
    const leadId = await hire("Lead", ["-e", program]);
    await person("POST", `/companies/${company}/issues`, { title: "Lead the work", status: "todo", assigneeAgentId: leadId });
    await leadWorks;
  }, 480_000);

  afterAll(async () => {
    stopping = true;
    releaseLead?.end("done");
    for (const server of servers) if (!server.exited) {
      server.child.kill("SIGTERM");
      await new Promise<void>(resolve => server.child.once("exit", () => resolve()));
    }
    await new Promise<void>(resolve => { desk.close(() => resolve()); desk.closeAllConnections(); });
    await db?.$client.end({ timeout: 1 });
    await database?.cleanup();
    if (home) {
      // The server can leave read-only files in its home.
      execFileSync("chmod", ["-R", "u+rwX", home]);
      await rm(home, { recursive: true, force: true });
    }
  }, 120_000);

  it("starts the agent once with every comment when the pause ends, and only if the task is still its open task", async () => {
    const wakeWithoutNews = (resting: Resting) => leadAgent("POST", `/agents/${resting.agent}/wakeup`, { source: "automation",
      triggerDetail: "system", reason: "issue_continuation_needed", payload: { issueId: resting.task } });
    // The same from the server itself, as its search for tasks without a run sends it (recovery/assigned-work-sweep.ts).
    // That search leaves a task alone for longer than this pause, so the test makes the call.
    const serverWakesWithoutNews = (resting: Resting) => heartbeatService(db).wakeup(resting.agent, {
      source: "automation", triggerDetail: "system", reason: "issue_continuation_needed",
      payload: { issueId: resting.task, mutation: "assigned_work_invariant" }, requestedByActorType: "system", requestedByActorId: null,
      contextSnapshot: { issueId: resting.task, taskId: resting.task, wakeReason: "issue_continuation_needed", source: "issue.assigned_work_invariant" } });
    // One comment, and then a wake that brings nothing: it neither starts the agent nor takes the comment along early.
    const one = await restAfterTwoQuietRuns("One");
    const oneComment = await comment(leadAgent, one, "The figures you wait for are in the shared folder.");
    await wakeWithoutNews(one);
    // Two comments.
    const two = await restAfterTwoQuietRuns("Two");
    const twoComments = [await comment(leadAgent, two, "First: use the new price list."), await comment(leadAgent, two, "Second: send it to me, not to the customer.")];
    // A comment in an update of the task is one input as well. This is the task's first update since the company has a goal,
    // and the task takes that goal over by the way.
    const updated = await restAfterTwoQuietRuns("Updated");
    await person("POST", `/companies/${company}/goals`, { title: "Sell more bicycles", level: "company", status: "active" });
    const updatedComment = await commentInUpdate(leadAgent, updated, "The figures are ready.");
    await wakeWithoutNews(updated);
    // The same, and then the server's own wake.
    const swept = await restAfterTwoQuietRuns("Swept");
    const sweptComment = await commentInUpdate(leadAgent, swept, "The figures are ready.");
    await serverWakesWithoutNews(swept);
    // An update that only says again that the task is in progress, and then a plain comment.
    const restated = await restAfterTwoQuietRuns("Restated", "in_progress");
    const restatedComments = [await commentInUpdate(leadAgent, restated, "First: use the new price list.", { status: "in_progress" }),
      await comment(leadAgent, restated, "Second: send it to me, not to the customer.")];
    await wakeWithoutNews(restated);
    await serverWakesWithoutNews(restated);
    // An update that changes the task is news, also for a wake that brings nothing itself.
    const changed = await restAfterTwoQuietRuns("Changed");
    const changedComment = await commentInUpdate(leadAgent, changed, "This is what I need now.", { title: "Count the bicycles" });
    await wakeWithoutNews(changed);
    // The task goes to another agent during the pause.
    const moved = await restAfterTwoQuietRuns("Moved");
    await comment(leadAgent, moved, "Please continue with part two.", { resume: true });
    const heir = await hire("Heir", ["-e", workerProgram()]);
    await person("PATCH", `/issues/${moved.task}`, { assigneeAgentId: heir });
    // A person closes the task during the pause. The agent then edits the title and sends the same Done again.
    const closed = await restAfterTwoQuietRuns("Closed");
    await comment(leadAgent, closed, "Please continue with part two.", { resume: true });
    await person("PATCH", `/issues/${closed.task}`, { status: "done" });
    await leadAgent("PATCH", `/issues/${closed.task}`, { title: "A clearer title", status: "done" });
    // A person writes during the pause, after the agent's comment.
    const asked = await restAfterTwoQuietRuns("Asked");
    const askedComments = [await comment(leadAgent, asked, "The figures are ready."), await comment(person, asked, "Please answer me now.")];
    // A person starts the agent without a message, after the agent's comment.
    const pressed = await restAfterTwoQuietRuns("Pressed");
    const pressedComment = await comment(leadAgent, pressed, "The figures are ready.");
    await expect.poll(async () => { await person("POST", `/agents/${pressed.agent}/wakeup`, { source: "on_demand", triggerDetail: "manual",
      payload: { issueId: pressed.task } }); return (await newRuns(pressed)).length; }, { timeout: 30_000, interval: 1_000 }).toBeGreaterThan(0);
    // A person marks a passage in the task's document as a question. That starts a run for the mark alone, which takes no
    // comment along. While it works, the person also writes a comment: it must not join the one that waits for the pause.
    const marked = await restAfterTwoQuietRuns("Marked");
    const markedComments = [await comment(leadAgent, marked, "The figures are ready.")];
    const passage = "Send the figures on Friday.";
    const document = await person("PUT", `/issues/${marked.task}/documents/plan`, { title: "Plan", format: "markdown", body: passage });
    const note = await person("POST", `/issues/${marked.task}/documents/plan/annotations`, {
      baseRevisionId: document.latestRevisionId, baseRevisionNumber: document.latestRevisionNumber, body: "This Friday?",
      selector: { quote: { exact: passage, prefix: "", suffix: "" },
        position: { normalizedStart: 0, normalizedEnd: passage.length, markdownStart: 0, markdownEnd: passage.length } } });
    const works = new Promise<void>(resolve => { kept.set(`/${marked.agent}`, { arrived: resolve }); });
    await person("PUT", `/issues/${marked.task}/documents/plan/annotations/${note.id}/comments/${note.comments[0].id}/reactions/question`);
    await works;
    markedComments.push(await comment(person, marked, "Please answer me now."));
    // The person still sees their own waiting message, and can change it.
    const queue = () => person("GET", `/issues/${marked.task}/queued-comments`);
    const waiting = async () => ((await queue()).entries as { comment: { id: string }; canEdit: boolean }[]).map(entry => [entry.comment.id, entry.canEdit]);
    await expect.poll(waiting, { timeout: 30_000, interval: 250 }).toEqual([[markedComments[1], true]]);
    const { queueId, revision } = await queue();
    await person("PATCH", `/issues/${marked.task}/queued-comments/${markedComments[1]}`, { queueId, revision, body: "Please answer me today." });
    kept.get(`/${marked.agent}`)!.letGo!();
    // A wake that brings nothing new.
    const poked = await restAfterTwoQuietRuns("Poked");
    await wakeWithoutNews(poked);

    // The person does not wait for the pause, and their message brings the agent's comment along.
    const carrying = async (resting: Resting) => (await newRuns(resting)).filter(run => run.comments.length > 0);
    await expect.poll(async () => (await carrying(asked)).map(run => run.status), { timeout: 30_000, interval: 500 }).toEqual(["succeeded"]);

    const all = { one, two, updated, swept, restated, changed, moved, closed, asked, pressed, marked, poked };
    await until(Math.max(...Object.values(all).map(resting => resting.pauseEnds)) + NOTHING_FOLLOWS_MS); // test-budget:allow-sleep: the pause is the subject, and nothing may follow it twice.

    // Only the runs that carry a comment: Paperclip starts more runs of its own once an agent has worked again.
    const started = async (resting: Resting) => (await carrying(resting)).map(run =>
      ({ status: run.status, comments: run.comments, inThePause: Date.parse(run.createdAt) < resting.pauseEnds }));
    expect.soft(await started(one), "one comment starts one run when the pause ends")
      .toEqual([{ status: "succeeded", comments: [oneComment], inThePause: false }]);
    expect.soft(await started(two), "two comments arrive in order in one run")
      .toEqual([{ status: "succeeded", comments: twoComments, inThePause: false }]);
    expect.soft(await started(updated), "a comment in an update starts one run when the pause ends, whatever wake another agent sends")
      .toEqual([{ status: "succeeded", comments: [updatedComment], inThePause: false }]);
    expect.soft(await started(swept), "a comment in an update starts one run when the pause ends, whatever wake the server sends")
      .toEqual([{ status: "succeeded", comments: [sweptComment], inThePause: false }]);
    expect.soft(await started(restated), "an update that changes nothing is no news, and comments sent both ways arrive in order")
      .toEqual([{ status: "succeeded", comments: restatedComments, inThePause: false }]);
    expect.soft(await started(changed), "a real change of the task is news")
      .toEqual([{ status: "succeeded", comments: [changedComment], inThePause: true }]);
    expect.soft(await started(asked), "the person's message starts the agent in the pause and brings the agent's comment along, once")
      .toEqual([{ status: "succeeded", comments: askedComments, inThePause: true }]);
    const first = (await newRuns(pressed))[0]!;
    expect.soft(Date.parse(first.createdAt), "a person's start does not wait for the pause").toBeLessThan(pressed.pauseEnds);
    expect.soft((await started(pressed)).map(run => run.comments), "the agent's comment still arrives once").toEqual([[pressedComment]]);
    expect.soft(await started(marked), "the person's message behind a running turn starts the agent in the pause, the agent's when it ends")
      .toEqual([{ status: "succeeded", comments: [markedComments[1]], inThePause: true },
        { status: "succeeded", comments: [markedComments[0]], inThePause: false }]);
    expect.soft(await newRuns(moved), "the former assignee does not start").toEqual([]);
    expect.soft(await newRuns(closed), "a task that a person closed starts nobody").toEqual([]);
    expect.soft((await person("GET", `/issues/${closed.task}`) as Task).status, "a task that a person closed stays closed").toBe("done");
    expect.soft(await newRuns(poked), "a wake without news starts nobody").toEqual([]);
  }, 600_000);
});
