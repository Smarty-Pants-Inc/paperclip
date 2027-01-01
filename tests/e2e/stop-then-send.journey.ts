import { execFileSync, spawn } from "node:child_process";
import { randomUUID } from "node:crypto";
import { once } from "node:events";
import { closeSync, openSync } from "node:fs";
import { mkdir, mkdtemp, readdir, readFile, rm, stat, writeFile } from "node:fs/promises";
import { createServer } from "node:net";
import { tmpdir } from "node:os";
import path from "node:path";
import { expect, test, type APIRequestContext, type Browser, type Page, type TestInfo } from "@playwright/test";
import { createLocalAgentJwt } from "../../server/src/agent-auth-jwt";

// The server's key and name for agent tokens, so that a case can speak as the agent from its own reply.
const AGENT_KEY = randomUUID();
const INSTANCE = "stop-then-send";

// User: the signed-in owner of a company with one agent, in that agent's chat.
// Starting state of each case: a new company and agent, no messages.
// Writes: that company, its agent, its chat and messages, and the Stop of its own replies, on a server this file starts.
// Cleanup: the server is stopped, and so are the runners it leaves behind, also when the set-up fails half way.
// Its folders stay in the temporary directory.

type Server = { origin: string; gate: string; session: Awaited<ReturnType<import("@playwright/test").BrowserContext["storageState"]>>;
  api: APIRequestContext };
let server: Server;
/** Set as soon as the server's process exists, before anything of the set-up can fail. */
let stopServer: (() => Promise<void>) | undefined;

async function freePort() {
  const socket = createServer().listen(0, "127.0.0.1");
  await once(socket, "listening");
  const address = socket.address();
  socket.close();
  await once(socket, "close");
  if (!address || typeof address === "string") throw new Error("Expected a loopback port");
  return address.port;
}

async function post(request: APIRequestContext, origin: string, route: string, data: object) {
  const response = await request.post(`${origin}/api/${route}`, { headers: { Origin: origin }, data });
  expect(response.ok(), `POST ${route.split("/")[0]}: ${response.status()}`).toBe(true);
  return response.json();
}

/** The check of a new agent leaves a runner behind that outlives the server. End the ones whose folders are in this
 *  server's own folder, and return only when none is left (Linux; elsewhere there is no /proc and they stay). */
async function endRunners(home: string) {
  await expect.poll(async () => {
    const left: number[] = [];
    for (const pid of (await readdir("/proc").catch(() => [] as string[])).filter(name => /^\d+$/.test(name))) {
      // A process that has ended has no command line any more.
      const command = await readFile(`/proc/${pid}/cmdline`, "utf8").catch(() => "");
      if (!command.includes(`--state-dir\0${home}/`)) continue;
      left.push(Number(pid));
      try { process.kill(Number(pid), "SIGTERM"); } catch { /* it has just ended */ }
    }
    return left;
  }, { message: "this server's runners have ended", timeout: 30_000 }).toEqual([]);
}

async function start(browser: Browser, log: string): Promise<Server> {
  const port = await freePort();
  const origin = `http://127.0.0.1:${port}`;
  const home = await mkdtemp(path.join(tmpdir(), "stop-then-send-"));
  const gate = path.join(home, "gate");
  const config = path.join(home, "config.json");
  const command = path.join(home, "codex");
  const quote = (value: string) => `'${value.replaceAll("'", "'\\''")}'`;
  await mkdir(gate);
  await mkdir(path.join(home, "codex-home"));
  await mkdir(path.join(home, "tmp"));
  await writeFile(command, `#!/bin/sh\nSTOP_SEND_GATE=${quote(gate)} exec ${quote(process.execPath)} ${
    quote(path.resolve(import.meta.dirname, "fixtures/stop-then-send-codex.mjs"))} "$@"\n`, { mode: 0o755 });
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
      PAPERCLIP_UI_DEV_MIDDLEWARE: "false", HEARTBEAT_SCHEDULER_INTERVAL_MS: "10000", BETTER_AUTH_SECRET: randomUUID(),
      PAPERCLIP_AGENT_JWT_SECRET: AGENT_KEY, PAPERCLIP_INSTANCE_ID: INSTANCE, PAPERCLIP_DECISION_SIGNING_SECRET: randomUUID(),
      PAPERCLIP_TOOL_ACTION_SIGNING_SECRET: randomUUID(),
      PAPERCLIP_STOP_CODEX_COMMAND: command, CODEX_HOME: path.join(home, "codex-home"), OPENAI_API_KEY: "stop-then-send-fixture-key",
    },
  });
  closeSync(output);
  const exited = once(child, "exit");
  stopServer = async () => { child.kill("SIGTERM"); await exited; await endRunners(home); };
  await expect.poll(async () => {
    if (child.exitCode !== null) throw new Error(`Server exited: ${child.exitCode}. See ${log}`);
    const response = await fetch(`${origin}/api/health`).catch(() => null);
    return response?.ok && (await response.json()).deploymentMode;
  }, { timeout: 120_000 }).toBe("authenticated");

  const owner = await browser.newContext();
  await post(owner.request, origin, "auth/sign-up/email", { name: "Dana Reed", email: `${randomUUID()}@example.test`, password: randomUUID() });
  const invite = execFileSync("pnpm", [
    "--filter", "@paperclipai/db", "exec", "tsx", path.resolve("packages/db/scripts/create-auth-bootstrap-invite.ts"),
    "--config", config, "--base-url", origin,
  ], { encoding: "utf8", env: { ...inherited, PAPERCLIP_HOME: home } }).trim().split("\n").at(-1)!;
  await post(owner.request, origin, `invites/${new URL(invite, origin).pathname.split("/").at(-1)}/accept`, { requestType: "human" });
  const settings = await owner.request.patch(`${origin}/api/instance/settings/experimental`, {
    headers: { Origin: origin },
    data: { enableAgentChat: true, enableClassicTaskInterface: false, enableNativeRunner: true, enableWorktreeRunExecution: true },
  });
  expect(settings.ok(), `settings: ${settings.status()}`).toBe(true);
  return { origin, gate, session: await owner.storageState(), api: owner.request };
}

test.beforeAll(async ({ browser }, testInfo) => {
  testInfo.setTimeout(240_000);
  await mkdir(testInfo.project.outputDir, { recursive: true });
  server = await start(browser, path.join(testInfo.project.outputDir, `server-${testInfo.workerIndex}.log`));
});
// Runs after a failed set-up too.
test.afterAll(async () => { await stopServer?.(); });

const composer = (page: Page) => {
  const stopping = page.getByRole("button", { name: "Stopping…", exact: true });
  const stop = page.getByRole("button", { name: "Stop", exact: true });
  const send = page.getByTestId("task-chat-composer-send");
  const editor = page.getByTestId("task-chat-composer-input").last().locator('[contenteditable="true"],textarea').first();
  return { stopping, stop, send, editor };
};

type Run = { id: string; agentId: string; status: string; createdAt: string; finishedAt: string | null;
  resultJson: Record<string, Record<string, unknown> | undefined> | null };

async function open(browser: Browser, size: "computer" | "phone", testInfo: TestInfo) {
  const { origin, api } = server;
  const company = await post(api, origin, "companies", { name: `Stop then send ${randomUUID().slice(0, 8)}` });
  const agent = await post(api, origin, `companies/${company.id}/agents`, {
    name: "Planner", role: "engineer", adapterType: "paperclip_runner",
    adapterConfig: { provider: "codex", model: "gpt-5.1-codex-mini" },
    runtimeConfig: { heartbeat: { enabled: false, wakeOnDemand: true } },
  });
  const viewport = size === "phone" ? { width: 390, height: 844 } : { width: 1280, height: 900 };
  const context = await browser.newContext({
    viewport, ...(size === "phone" ? { isMobile: true, hasTouch: true } : {}), storageState: server.session,
    recordVideo: { dir: testInfo.outputPath("film"), size: viewport },
  });
  const page = await context.newPage();
  await page.goto(`${origin}/${company.issuePrefix}/chats/${agent.id}`);
  const runs = async (): Promise<Run[]> => {
    const all = await (await api.get(`${origin}/api/companies/${company.id}/heartbeat-runs`)).json() as Run[];
    return all.filter(run => run.agentId === agent.id).sort((a, b) => a.createdAt.localeCompare(b.createdAt));
  };
  const run = async (id: string): Promise<Run> => (await api.get(`${origin}/api/heartbeat-runs/${id}`)).json();
  const picture = async (name: string) => {
    const file = testInfo.outputPath(`${name}.png`);
    await page.screenshot({ path: file });
    await testInfo.attach(name, { path: file, contentType: "image/png" });
  };
  const sendMessage = async (text: string) => {
    const { editor, send } = composer(page);
    await editor.fill(text);
    if (size === "phone") await send.click();
    else await editor.press("Enter");
  };
  /** A question card in this chat, asked by the agent from its running reply, as it does for real. */
  const askLunch = async (runId: string) => {
    const live = await (await api.get(`${origin}/api/companies/${company.id}/live-runs`)).json() as Array<{ issueId: string }>;
    Object.assign(process.env, { PAPERCLIP_AGENT_JWT_SECRET: AGENT_KEY, PAPERCLIP_INSTANCE_ID: INSTANCE });
    const asked = await fetch(`${origin}/api/issues/${live[0]!.issueId}/interactions`, { method: "POST", headers: {
      "Content-Type": "application/json", "X-Paperclip-Run-Id": runId,
      Authorization: `Bearer ${createLocalAgentJwt(agent.id, company.id, "paperclip_runner", runId)}`,
    }, body: JSON.stringify({ kind: "ask_user_questions", title: "Lunch", continuationPolicy: "wake_assignee",
      payload: { version: 1, questionSet: { schema: "paperclip.question_set.v1", questions: [{
        id: "lunch", prompt: "Which lunch?", required: true, answerMode: "single_select",
        options: [{ id: "soup", label: "Soup" }, { id: "salad", label: "Salad" }],
      }] } } }) });
    expect(asked.ok, `the agent's card: ${asked.status}`).toBe(true);
    return live[0]!.issueId;
  };
  return { page, context, runs, run, picture, sendMessage, askLunch };
}

const replies = async () => (await readFile(path.join(server.gate, "turns.log"), "utf8").catch(() => "")).split("\n").filter(Boolean).length;

for (const size of ["computer", "phone"] as const) {
  test(`${size}: stop a reply, send the next message, stop that reply too`, async ({ browser }, testInfo) => {
    const { page, context, runs, run, picture, sendMessage } = await open(browser, size, testInfo);
    const { stopping, stop, send } = composer(page);
    try {
      const stopped: string[] = [];
      for (const [index, text] of ["Please start the long job.", "Please start the next job."].entries()) {
        const before = await replies();
        await sendMessage(text);
        await expect.poll(replies, { message: "the reply is being written" }).toBe(before + 1);
        await expect(stop, `reply ${index + 1} can be stopped`).toBeEnabled();
        const id = (await runs()).find(candidate => candidate.status === "running")!.id;
        await picture(`${index + 1}a-replying`);
        await stop.click();
        await expect.poll(async () => (await run(id)).status, { message: "the reply has stopped" }).toBe("cancelled");
        await expect(stopping, "the button comes back once the reply has stopped").toHaveCount(0);
        await expect(send).toBeVisible();
        await picture(`${index + 1}b-stopped`);
        stopped.push(id);
      }
      expect(new Set(stopped).size).toBe(2);
    } finally {
      await picture("end").catch(() => undefined);
      await context.close();
      await testInfo.attach("film", { path: await page.video()!.path(), contentType: "video/webm" });
    }
  });

  test(`${size}: stop a reply while a card answer waits, and no Stop button is left behind`, async ({ browser }, testInfo) => {
    const { page, context, runs, run, picture, sendMessage, askLunch } = await open(browser, size, testInfo);
    const { stopping, stop, send } = composer(page);
    try {
      const before = await replies();
      await sendMessage("Please start the long job.");
      await expect.poll(replies, { message: "the reply is being written" }).toBe(before + 1);
      const id = (await runs()).find(candidate => candidate.status === "running")!.id;
      const chat = await askLunch(id);
      const card = page.getByTestId("task-chat-composer-takeover");
      await card.getByText("Soup").click();
      await card.getByRole("button", { name: /submit|send|answer/i }).last().click();
      await expect.poll(async () => (await (await server.api.get(`${server.origin}/api/issues/${chat}/queued-comments`)).json()).entries.length,
        { message: "the answer waits" }).toBe(1);
      await expect(stop).toBeEnabled();
      await stop.click();
      await expect.poll(async () => (await run(id)).status, { message: "the reply has stopped" }).toBe("cancelled");
      // Nothing runs and nothing is on its way: the round button offers to send, not to stop. The answer's own send being
      // open shows that the page has read what waits.
      await expect(stopping, "the button comes back once the reply has stopped").toHaveCount(0);
      await expect(page.getByRole("button", { name: "Send queued messages" })).toBeEnabled();
      await expect(send).toBeVisible();
      await expect(stop, "no Stop button without a reply").toHaveCount(0);
      await picture("stopped-with-answer");
    } finally {
      await picture("end").catch(() => undefined);
      await context.close();
      await testInfo.attach("film", { path: await page.video()!.path(), contentType: "video/webm" });
    }
  });

  test(`${size}: stop during a slow session start reads Stopping until the run has ended`, async ({ browser }, testInfo) => {
    const { page, context, runs, run, picture, sendMessage } = await open(browser, size, testInfo);
    const { stopping, stop, send } = composer(page);
    const flag = (name: string) => path.join(server.gate, name);
    await rm(flag("opening"), { force: true });
    await rm(flag("release"), { force: true });
    await writeFile(flag("hold"), "");
    try {
      await sendMessage("Please start the long job.");
      await expect.poll(() => stat(flag("opening")).then(() => true, () => false), { message: "the session is opening" }).toBe(true);
      const id = (await runs()).find(candidate => candidate.status === "running")!.id;
      // Every name the button shows from the press on, with its time.
      await page.evaluate(() => {
        const seen: Array<[number, string]> = [];
        (window as unknown as { seen: typeof seen }).seen = seen;
        const note = () => {
          const buttons = [...document.querySelectorAll('[data-testid="task-chat-composer-actions"] button')];
          const name = buttons.filter(button => button.getClientRects().length).at(-1)?.getAttribute("aria-label") ?? "none";
          if (seen.at(-1)?.[1] !== name) seen.push([Date.now(), name]);
        };
        new MutationObserver(note).observe(document.body, { subtree: true, childList: true, attributes: true });
        note();
      });
      await stop.click();
      // The server has the Stop, and the session has not yet answered it: the run goes on.
      await expect.poll(async () => (await run(id)).resultJson?.nativeCancellation?.dispatchState).toBe("pending");
      expect((await run(id)).status).toBe("running");
      await expect(stopping).toBeDisabled();
      await picture("1-stopping-while-starting");
      await writeFile(flag("release"), "");
      await expect.poll(async () => (await run(id)).status, { message: "the run has ended" }).toBe("cancelled");
      const ended = Date.parse((await run(id)).finishedAt!);
      await expect(stopping, "the button comes back once the run has ended").toHaveCount(0);
      await expect(send).toBeVisible();
      await picture("2-ended");
      const seen = await page.evaluate(() => (window as unknown as { seen: Array<[number, string]> }).seen);
      const pressed = seen.findIndex(([, name]) => name === "Stopping…");
      expect(pressed, `button names: ${seen.map(([, name]) => name).join(" > ")}`).toBeGreaterThanOrEqual(0);
      expect(seen.slice(pressed).filter(([at, name]) => at < ended && name !== "Stopping…"), "nothing but Stopping… while the run goes on").toEqual([]);
    } finally {
      await rm(flag("hold"), { force: true });
      await writeFile(flag("release"), "");
      await picture("end").catch(() => undefined);
      await context.close();
      await testInfo.attach("film", { path: await page.video()!.path(), contentType: "video/webm" });
    }
  });
}
