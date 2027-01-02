import { execFileSync, spawn } from "node:child_process";
import { randomUUID } from "node:crypto";
import { once } from "node:events";
import { closeSync, openSync } from "node:fs";
import { mkdir, mkdtemp, readdir, readFile, writeFile } from "node:fs/promises";
import { createServer as createHttpServer } from "node:http";
import { createServer } from "node:net";
import { tmpdir } from "node:os";
import path from "node:path";
import { expect, test, type APIRequestContext, type Browser } from "@playwright/test";

// User: the signed-in owner of a company with one agent, in that agent's chat.
// What happens: the agent hands out a task, the task is set to done, and the person writes while the agent reports it.
// What the person sees: the report once, each message answered once, nothing left waiting, the same after a reload.
// Writes: per case a company, its agent, its chat and the handed-out task, on a server this file starts.
// Cleanup: the server is stopped, and so are the runners it leaves behind. Its folders stay in the temporary directory.
// Run by its own config (playwright-chat-report-takes-a-message.config.ts); it needs real runnerd and the built UI.
test.skip(!process.env.CHAT_REPORT_JOURNEY, "Run with --config tests/e2e/playwright-chat-report-takes-a-message.config.ts");

type Person = { id: string; body: string; authorAgentId: string | null; authorType: string; createdByRunId: string | null };
type Case = { mode: string; three?: boolean; alone?: boolean };
/** The case being played: what the scripted model asks the journey. */
let current: {
  mode: string; reportTurns: number; working: () => void; go: Promise<void>; heard: Set<string>;
  comments: () => Promise<Person[]>; reopen: () => Promise<object | void>; created: () => Promise<void>; remove: () => Promise<void>;
  /** Settles when the message that should open the report's turn is saved. */
  opening: Promise<void>; openedWith?: string;
};
let server: { origin: string; api: APIRequestContext; session: Awaited<ReturnType<import("@playwright/test").BrowserContext["storageState"]>> };
let stopServer: (() => Promise<void>) | undefined;

const nameOf = (body: string) => /^(ONE|TWO|THREE):/.exec(body)?.[1];

/** The scripted model's questions to this test. */
const journey = createHttpServer(async (request, response) => {
  const url = new URL(request.url!, "http://journey");
  let answer: object = {};
  if (url.pathname === "/opening") {
    const comments = await current.comments();
    const replies = comments.filter(comment => comment.authorAgentId).map(comment => comment.body).join(" ");
    const unanswered = comments.map(comment => comment.authorAgentId ? undefined : nameOf(comment.body))
      .filter(name => name && !replies.includes(`Answer for ${name}.`));
    // A second try of a failed report may not be told about it. The script still plays it as the report when a message
    // is about to join it; with nobody writing, only a turn that is told reports, as a real model would.
    const report = url.searchParams.get("told") === "true" || (current.mode === "fail-two" && current.reportTurns > 0 && !unanswered.length);
    answer = { report, unanswered };
  } else if (url.pathname === "/go") {
    const first = current.reportTurns++ === 0;
    if (first) current.openedWith = url.searchParams.get("opening") ?? "";
    // A report that fails on its own does so before anybody writes.
    if (!(first && current.mode.startsWith("fail-"))) { current.working(); await current.go; }
    answer = { mode: current.mode === "fail-two" ? "two" : current.mode, fail: first && (current.mode === "fail" || current.mode.startsWith("fail-")) };
  } else if (url.pathname === "/comment") {
    const text = url.searchParams.get("text") ?? "";
    const comment = (await current.comments()).filter(c => !c.authorAgentId && text.includes(c.body)).at(-1);
    answer = { id: comment?.id, name: nameOf(comment?.body ?? "") };
  } else if (url.pathname === "/heard") current.heard.add(url.searchParams.get("name") ?? "");
  else if (url.pathname === "/reopen") answer = await current.reopen() ?? {};
  else if (url.pathname === "/second") answer = { wanted: current.mode === "pair" };
  else if (url.pathname === "/created") await current.created();
  else if (url.pathname === "/delete") await current.remove();
  else if (url.pathname === "/resume") await current.opening;
  response.setHeader("content-type", "application/json");
  response.end(JSON.stringify(answer));
});

async function freePort() {
  const socket = createServer().listen(0, "127.0.0.1");
  await once(socket, "listening");
  const address = socket.address();
  socket.close();
  await once(socket, "close");
  if (!address || typeof address === "string") throw new Error("Expected a loopback port");
  return address.port;
}

async function send<T = any>(request: APIRequestContext, method: "get" | "post" | "patch", route: string, data?: object): Promise<T> {
  const response = await request[method](`${server.origin}/api/${route}`, { headers: { Origin: server.origin }, data });
  expect(response.ok(), `${method} ${route}: ${response.status()} ${await response.text()}`).toBe(true);
  return response.json();
}

/** End the runners whose folders are in this server's own folder (they outlive it). */
async function endRunners(home: string) {
  await expect.poll(async () => {
    const left: number[] = [];
    for (const pid of (await readdir("/proc").catch(() => [] as string[])).filter(name => /^\d+$/.test(name))) {
      const command = await readFile(`/proc/${pid}/cmdline`, "utf8").catch(() => "");
      if (!command.includes(`--state-dir\0${home}/`)) continue;
      left.push(Number(pid));
      try { process.kill(Number(pid), "SIGTERM"); } catch { /* it has just ended */ }
    }
    return left;
  }, { message: "this server's runners have ended", timeout: 30_000 }).toEqual([]);
}

async function start(browser: Browser, log: string) {
  journey.listen(0, "127.0.0.1");
  await once(journey, "listening");
  const port = await freePort();
  const origin = `http://127.0.0.1:${port}`;
  const home = await mkdtemp(path.join(tmpdir(), "chat-report-"));
  const config = path.join(home, "config.json");
  const command = path.join(home, "codex");
  const quote = (value: string) => `'${value.replaceAll("'", "'\\''")}'`;
  await mkdir(path.join(home, "codex-home"));
  await mkdir(path.join(home, "tmp"));
  const address = journey.address() as { port: number };
  await writeFile(command, `#!/bin/sh\nCHAT_REPORT_JOURNEY_URL=http://127.0.0.1:${address.port} exec ${quote(process.execPath)} ${
    quote(path.resolve(import.meta.dirname, "fixtures/chat-report-codex.mjs"))} "$@"\n`, { mode: 0o755 });
  // Nothing of a Paperclip that the caller itself runs under reaches this server.
  const inherited = Object.fromEntries(Object.entries(process.env)
    .filter(([key]) => key === "PAPERCLIP_RUNNER_BINARY" || (!key.startsWith("PAPERCLIP_") && key !== "DATABASE_URL")));
  const output = openSync(log, "a");
  const child = spawn(process.execPath, [
    "--import", path.resolve("cli/node_modules/tsx/dist/loader.mjs"),
    "--import", path.resolve("tests/e2e/fixtures/composer-stop-codex-loader.mjs"),
    "tests/e2e/start-e2e-server.ts",
  ], {
    stdio: ["ignore", output, output],
    env: {
      ...inherited, TMPDIR: path.join(home, "tmp"), NODE_ENV: "test", PORT: String(port), PAPERCLIP_HOME: home, PAPERCLIP_CONFIG: config,
      PAPERCLIP_API_URL: origin, PAPERCLIP_BIND: "loopback", PAPERCLIP_DEPLOYMENT_MODE: "authenticated",
      PAPERCLIP_DEPLOYMENT_EXPOSURE: "private", PAPERCLIP_E2E_BUILD_UI: "0", PAPERCLIP_OPEN_ON_LISTEN: "false",
      PAPERCLIP_UI_DEV_MIDDLEWARE: "false", PAPERCLIP_TELEMETRY_DISABLED: "1", DO_NOT_TRACK: "1",
      BETTER_AUTH_SECRET: randomUUID(), PAPERCLIP_AGENT_JWT_SECRET: randomUUID(),
      PAPERCLIP_DECISION_SIGNING_SECRET: randomUUID(), PAPERCLIP_TOOL_ACTION_SIGNING_SECRET: randomUUID(),
      PAPERCLIP_STOP_CODEX_COMMAND: command, CODEX_HOME: path.join(home, "codex-home"), OPENAI_API_KEY: "chat-report-fixture-key",
    },
  });
  closeSync(output);
  const exited = once(child, "exit");
  stopServer = async () => { child.kill("SIGTERM"); await exited; await endRunners(home); journey.close(); };
  await expect.poll(async () => {
    if (child.exitCode !== null) throw new Error(`Server exited: ${child.exitCode}. See ${log}`);
    const response = await fetch(`${origin}/api/health`).catch(() => null);
    return response?.ok && (await response.json()).deploymentMode;
  }, { timeout: 120_000 }).toBe("authenticated");

  const owner = await browser.newContext();
  server = { origin, api: owner.request, session: undefined as never };
  await send(owner.request, "post", "auth/sign-up/email", { name: "Dana Reed", email: `${randomUUID()}@example.test`, password: randomUUID() });
  const invite = execFileSync("pnpm", [
    "--filter", "@paperclipai/db", "exec", "tsx", path.resolve("packages/db/scripts/create-auth-bootstrap-invite.ts"),
    "--config", config, "--base-url", origin,
  ], { encoding: "utf8", env: { ...inherited, PAPERCLIP_HOME: home } }).trim().split("\n").at(-1)!;
  await send(owner.request, "post", `invites/${new URL(invite, origin).pathname.split("/").at(-1)}/accept`, { requestType: "human" });
  await send(owner.request, "patch", "instance/settings/experimental",
    { enableAgentChat: true, enableClassicTaskInterface: false, enableNativeRunner: true });
  server.session = await owner.storageState();
}

test.beforeAll(async ({ browser }, testInfo) => {
  testInfo.setTimeout(240_000);
  await mkdir(testInfo.project.outputDir, { recursive: true });
  await start(browser, path.join(testInfo.project.outputDir, `server-${testInfo.workerIndex}.log`));
});
test.afterAll(async () => { await stopServer?.(); });

const SIZES = { computer: { width: 1280, height: 900 }, phone: { width: 390, height: 844 } };
const CASES: Record<string, Case> = {
  "one text answers both": { mode: "one" },
  "the report, then a text for the message": { mode: "two" },
  "the model forgets the report": { mode: "only" },
  "the report's turn fails": { mode: "fail" },
  "the task is opened again": { mode: "reopen" },
  "the task is opened again after the report's text": { mode: "reopen-two" },
  "two tasks in texts of their own, the second opened again": { mode: "pair" },
  "a message in the opening, one text": { mode: "one", three: true },
  "a message in the opening, two texts": { mode: "two", three: true },
  "a message in the opening, the model forgets the report": { mode: "only", three: true },
  "a message in the opening, one text for both messages and then a note": { mode: "note", three: true },
  "a message in the opening, the task is deleted and the report's text refused": { mode: "deleted", three: true },
  "the message joins the next try of a failed report": { mode: "fail-two" },
  "a failed report with nobody writing is reported by its repeat": { mode: "fail-alone", alone: true },
};

for (const [size, names] of [["computer", Object.keys(CASES)], ["phone", ["one text answers both", "the report, then a text for the message",
  "a message in the opening, one text for both messages and then a note"]]] as const) {
  for (const name of names) {
    test(`${size}: a message sent during a report, ${name}`, async ({ browser }, testInfo) => {
      test.setTimeout(300_000);
      const { mode, three, alone } = CASES[name]!, { api } = server;
      const company = await send(api, "post", "companies", { name: `Chat report ${randomUUID().slice(0, 8)}` });
      const agent = await send(api, "post", `companies/${company.id}/agents`, {
        name: "Planner", role: "engineer", adapterType: "paperclip_runner",
        // A session of its own for each turn: the report's turn opens one, and only then can a message be sent into its opening.
        adapterConfig: { provider: "codex", model: "gpt-5.1-codex-mini", ...(three ? { lifecycleMode: "per_turn" } : {}) },
        runtimeConfig: { heartbeat: { enabled: false, wakeOnDemand: true } },
      });
      const chat = await send(api, "post", `companies/${company.id}/chats/${agent.id}`, {});
      const viewport = SIZES[size];
      const context = await browser.newContext({ viewport, ...(size === "phone" ? { isMobile: true, hasTouch: true } : {}),
        storageState: server.session });
      const page = await context.newPage();
      const comments = async (): Promise<Person[]> => {
        const all = await send<Person[]>(api, "get", `issues/${chat.id}/comments?limit=200&order=asc`);
        return all.filter(comment => comment.authorType !== "system");
      };
      const working = Promise.withResolvers<void>(), go = Promise.withResolvers<void>(), opening = Promise.withResolvers<void>();
      if (!three) opening.resolve();
      let taskId = "";
      const pair = async () => {
        const all = await send<Array<{ id: string; identifier: string; title: string }>>(api, "get", `companies/${company.id}/issues`);
        return ["Count the ledgers", "Count the crates"].map(title => all.find(issue => issue.title === title)!);
      };
      current = { mode, reportTurns: 0, working: () => working.resolve(), go: go.promise, heard: new Set(), comments, opening: opening.promise,
        reopen: async () => {
          const tasks = mode === "pair" ? await pair() : [];
          await send(api, "patch", `issues/${tasks[1]?.id ?? taskId}`, { status: "todo", assigneeAgentId: null });
          return { tasks: tasks.map(task => task.identifier) };
        },
        remove: async () => {
          const response = await api.delete(`${server.origin}/api/issues/${taskId}`, { headers: { Origin: server.origin } });
          expect(response.ok(), `delete: ${response.status()} ${await response.text()}`).toBe(true);
        },
        created: async () => { for (const task of await pair()) await send(api, "patch", `issues/${task.id}`, { status: "done" }); } };
      const replies = async () => (await comments()).filter(comment => comment.authorAgentId);
      const answered = async () => (await replies()).map(reply => reply.body).join(" ");
      const write = async (text: string) => {
        await page.getByRole("textbox", { name: "editable markdown" }).last().fill(text);
        if (size === "phone") await page.getByTestId("task-chat-composer-send").click();
        else await page.getByRole("textbox", { name: "editable markdown" }).last().press("Enter");
        await expect.poll(async () => (await comments()).some(comment => comment.body === text), { message: `${text} is saved` }).toBe(true);
        return (await comments()).find(comment => comment.body === text)!.id;
      };
      const picture = async (label: string) => testInfo.attach(label, { body: await page.screenshot(), contentType: "image/png" });
      try {
        await page.goto(`${server.origin}/${company.issuePrefix}/chats/${agent.id}`);
        await write("ONE: please have the ledgers counted.");
        await expect.poll(answered, { timeout: 90_000 }).toContain("Answer for ONE.");
        await expect.poll(async () => {
          const issues = await send<Array<{ id: string; title: string }>>(api, "get", `companies/${company.id}/issues`);
          return taskId = issues.find(issue => issue.title === "Count the ledgers")?.id ?? "";
        }).not.toBe("");
        if (mode !== "pair") await send(api, "patch", `issues/${taskId}`, { status: "done" });
        if (three) await write("THREE: and the leeks?");
        opening.resolve();
        if (!alone) {
          await working.promise;
          const two = await write("TWO: and the peas?");
          // The report's turn has the message, or the server holds it back from that turn. A queue that doesn't list
          // it yet proves neither.
          await expect.poll(async () => {
            if (current.heard.has("TWO")) return "joined";
            const queue = await send(api, "get", `issues/${chat.id}/queued-comments`);
            const waiting = (queue.entries ?? []).some((entry: { comment: { id: string } }) => entry.comment.id === two);
            return waiting && queue.steeringDisposition === "unsupported" ? "held" : "waiting";
          }).not.toBe("waiting");
          // THREE opened the report's turn, and only TWO came into it later.
          if (three) expect([current.openedWith, [...current.heard]]).toEqual(["THREE", ["TWO"]]);
          await picture("during-the-report");
        }
        go.resolve();

        const expected = ["The ledgers are counted", ...(mode === "pair" ? ["The crates are counted", "has been opened again since."] : []), ...(alone ? [] : ["Answer for TWO."]), ...(three ? ["Answer for THREE."] : [])];
        const history = page.getByTestId("task-chat-history-content");
        // A report whose task was opened again isn't saved, but its turn's text stays on the page beside the message's own
        // answer. There the saved replies are counted instead.
        const reopened = mode.startsWith("reopen") || mode === "deleted";
        const seen = async () => {
          const text = reopened ? await answered() : await history.innerText();
          return expected.map(line => text.split(line).length - 1);
        };
        const once = expected.map((line, index) => reopened && index === 0 ? expect.any(Number) : 1);
        // A report the model forgot, or whose turn failed, comes from the delivery's own repeat, after its lease has run out.
        await expect.poll(seen, { message: "each once", timeout: 150_000 }).toEqual(once);
        await expect.poll(async () => (await send<Array<{ agentId: string; status: string }>>(api, "get", `companies/${company.id}/heartbeat-runs`))
          .filter(run => run.agentId === agent.id && ["queued", "running", "scheduled_retry"].includes(run.status)).length,
        { message: "every turn has ended", timeout: 90_000 }).toBe(0);
        await expect(page.getByTestId("task-chat-queued-messages")).toHaveCount(0);
        await picture("end");
        await page.reload();
        await expect.poll(seen, { message: "the same after a reload" }).toEqual(once);
        await expect(page.getByTestId("task-chat-queued-messages")).toHaveCount(0);
        // A message that joined the report's turn, or opened it, is never started a second time: ONE alone started a turn.
        if (["one", "two", "only", "note"].includes(mode)) {
          const runs = await send<Array<{ agentId: string; invocationSource: string }>>(api, "get", `companies/${company.id}/heartbeat-runs`);
          expect(runs.filter(run => run.agentId === agent.id && run.invocationSource === "on_demand")).toHaveLength(1);
        }
        // One text or two, the turn that reported the task answered the message too.
        if (["one", "two"].includes(mode)) {
          const all = await replies();
          const report = all.find(reply => reply.body.includes("The ledgers are counted"))!;
          expect(all.find(reply => reply.body.includes("Answer for TWO."))!.createdByRunId).toBe(report.createdByRunId);
        }
        // The refused text isn't saved, and the messages get their answer from a later turn.
        if (mode === "deleted") expect(await answered()).not.toContain("The ledgers are counted");
        if (mode === "note") {
          const all = await replies(), notes = all.filter(reply => reply.body === "Those are today's figures.");
          expect(notes.map(note => note.createdByRunId)).toEqual([all.find(reply => reply.body.includes("Answer for TWO."))!.createdByRunId]);
        }
      } finally {
        go.resolve(); opening.resolve();
        await context.close();
      }
    });
  }
}
