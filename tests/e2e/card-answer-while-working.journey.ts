import { execFileSync, spawn } from "node:child_process";
import { randomUUID } from "node:crypto";
import { once } from "node:events";
import { closeSync, existsSync, openSync, readFileSync } from "node:fs";
import { mkdir, mkdtemp, readdir, readFile, rm, writeFile } from "node:fs/promises";
import { createServer } from "node:net";
import { tmpdir } from "node:os";
import path from "node:path";
import { expect, test, type APIRequestContext, type Browser, type Route } from "@playwright/test";

// The fault this holds: the page kept the waiting list's copy of the answer, which is the text for the agent, and drew it
// as a message of the person once it knew a turn had taken the answer. The journey keeps the page's next read of the waiting
// list back to get that order every time.
// User: the signed-in owner of a company with one agent, on the page of a task of that agent.
// Starting state of each case: a new company, agent and task.
// Writes: that company, its agent, task, card, answer and messages, and the Stop of its own turn, on a server this file starts.
// Cleanup: the server is stopped, and so are the runners it leaves behind. Its folders stay in the temporary directory.

type Server = { origin: string; gate: string; api: APIRequestContext;
  session: Awaited<ReturnType<import("@playwright/test").BrowserContext["storageState"]>> };
let server: Server;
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
  expect(response.ok(), `POST ${route}: ${response.status()} ${await response.text()}`).toBe(true);
  return response.json();
}

/** A runner can outlive the server. End the ones whose folders are in this server's own folder (Linux). */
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

async function start(browser: Browser, log: string): Promise<Server> {
  const port = await freePort();
  const origin = `http://127.0.0.1:${port}`;
  const home = await mkdtemp(path.join(tmpdir(), "card-answer-"));
  const gate = path.join(home, "gate");
  const config = path.join(home, "config.json");
  const command = path.join(home, "codex");
  const quote = (value: string) => `'${value.replaceAll("'", "'\\''")}'`;
  await mkdir(gate);
  await mkdir(path.join(home, "codex-home"));
  await mkdir(path.join(home, "tmp"));
  await writeFile(command, `#!/bin/sh\nCARD_ANSWER_GATE=${quote(gate)} exec ${quote(process.execPath)} ${
    quote(path.resolve(import.meta.dirname, "fixtures/card-answer-while-working-codex.mjs"))} "$@"\n`, { mode: 0o755 });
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
      PAPERCLIP_AGENT_JWT_SECRET: randomUUID(), PAPERCLIP_DECISION_SIGNING_SECRET: randomUUID(),
      PAPERCLIP_TOOL_ACTION_SIGNING_SECRET: randomUUID(),
      PAPERCLIP_STOP_CODEX_COMMAND: command, CODEX_HOME: path.join(home, "codex-home"), OPENAI_API_KEY: "card-answer-fixture-key",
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
    data: { enableClassicTaskInterface: false, enableNativeRunner: true, enableWorktreeRunExecution: true },
  });
  expect(settings.ok(), `settings: ${settings.status()}`).toBe(true);
  return { origin, gate, session: await owner.storageState(), api: owner.request };
}

test.beforeAll(async ({ browser }, testInfo) => {
  testInfo.setTimeout(240_000);
  await mkdir(testInfo.project.outputDir, { recursive: true });
  server = await start(browser, path.join(testInfo.project.outputDir, `server-${testInfo.workerIndex}.log`));
});
test.afterAll(async () => { await stopServer?.(); });

type Entry = { kind: "opening" | "sent"; text: string };

for (const size of ["computer", "phone"] as const) {
  test(`${size}: a card answered while the agent works shows as the answer, never as the agent's text`, async ({ browser }, testInfo) => {
    const { origin, api, gate } = server;
    const file = path.join(gate, `session-${size}-${Date.now()}.jsonl`);
    await writeFile(path.join(gate, "current"), file);
    await rm(path.join(gate, "take"), { force: true });
    const session = () => existsSync(file)
      ? readFileSync(file, "utf8").split("\n").filter(Boolean).map(line => JSON.parse(line) as Entry) : [];
    const count = (kind: Entry["kind"]) => session().filter(entry => entry.kind === kind).length;
    const company = await post(api, origin, "companies", { name: `Card answer ${randomUUID().slice(0, 8)}` });
    const agent = await post(api, origin, `companies/${company.id}/agents`, {
      name: "Planner", role: "engineer", adapterType: "paperclip_runner",
      adapterConfig: { provider: "codex", model: "gpt-5.1-codex-mini" },
      runtimeConfig: { heartbeat: { enabled: false, wakeOnDemand: true } },
    });
    const task = await post(api, origin, `companies/${company.id}/issues`, {
      title: "Write a letter", description: "Write one letter to a club.", status: "todo", assigneeAgentId: agent.id,
    });
    const viewport = size === "phone" ? { width: 390, height: 844 } : { width: 1280, height: 900 };
    const context = await browser.newContext({
      viewport, ...(size === "phone" ? { isMobile: true, hasTouch: true } : {}), storageState: server.session,
    });
    const page = await context.newPage();
    const runs = async (): Promise<Array<{ runId: string; status: string }>> =>
      (await api.get(`${origin}/api/issues/${task.id}/runs`)).json();
    const live = async () => (await runs()).filter(run => ["queued", "running"].includes(run.status)).length;
    const picture = async (name: string) => {
      const target = testInfo.outputPath(`${size}-${name}.png`);
      await page.screenshot({ path: target });
      await testInfo.attach(name, { path: target, contentType: "image/png" });
    };
    // The agent's copy of an answer names the card's inner record. A person never reads it.
    const raw = page.getByText("\"interactionId\"");
    const answer = page.getByText("Garden club").last();
    // The page's reads of its waiting messages, while the journey keeps them back.
    let keepBack = false;
    const keptBack: Route[] = [];
    await page.route("**/api/issues/*/queued-comments", route => {
      if (keepBack && route.request().method() === "GET") keptBack.push(route);
      else return route.continue();
    });
    const letGo = async () => { keepBack = false; for (const route of keptBack.splice(0)) await route.continue().catch(() => undefined); };
    try {
      await page.goto(`${origin}/${company.issuePrefix}/issues/${task.identifier}`);
      const choice = page.getByRole("radio", { name: "Garden club", exact: true }).last();
      await expect(choice).toBeVisible({ timeout: 90_000 });
      await expect.poll(live, { timeout: 60_000 }).toBe(0);

      // Work goes on beside the open question. The card holds this page's input box, so this message comes from outside.
      await post(api, origin, `issues/${task.id}/comments`, { body: "Please start with the date." });
      await expect.poll(() => count("opening"), { timeout: 90_000 }).toBe(2);
      await expect(page.getByText("Writing the letter now.").first()).toBeVisible({ timeout: 60_000 });

      const open = page.getByRole("button", { name: /^Answer question: Which club/ });
      if (await open.count()) await open.click();
      await choice.click();
      await page.getByRole("button", { name: "Submit answers", exact: true }).last().click();
      // The answer is on its way into the working turn, and the page lists it as waiting.
      await expect.poll(() => count("sent"), { timeout: 60_000 }).toBe(1);
      const waiting = page.getByText(/your answers to .One club./).first();
      await expect(waiting).toBeVisible();
      await picture("1-answered-while-it-works");

      // The agent's program takes the answer. The page learns that before it reads its waiting messages again.
      keepBack = true;
      await writeFile(path.join(gate, "take"), "");
      await expect(waiting, "the page knows the answer was taken").toHaveCount(0);
      await expect(answer).toBeVisible();
      await picture("2-taken");
      await expect.soft(raw, "the agent's copy of the answer is not drawn").toHaveCount(0);
      await letGo();

      // The person stops the work before the agent has read the answer.
      const working = (await runs()).find(run => run.status === "running")!;
      await page.getByRole("button", { name: "Stop", exact: true }).first().click();
      await expect.poll(async () => (await runs()).find(run => run.runId === working.runId)?.status, { timeout: 60_000 }).toBe("cancelled");
      await expect.poll(live, { timeout: 60_000 }).toBe(0);
      await expect(page.getByText(/Stopped after/).first()).toBeVisible({ timeout: 60_000 });
      await picture("3-stopped");
      await expect.soft(raw).toHaveCount(0);
      // Opened again, the page draws it from what the server holds.
      const read = page.waitForResponse(response => response.url().endsWith("/queued-comments") && response.request().method() === "GET");
      await page.reload();
      await read;
      await expect(page.getByText(/Stopped after/).first()).toBeVisible({ timeout: 60_000 });
      await expect(answer).toBeVisible();
      await picture("4-opened-again");
      await expect.soft(raw).toHaveCount(0);

      const editor = page.getByTestId("task-chat-composer-input").last().locator('[contenteditable="true"],textarea').first();
      await editor.fill("Now add a greeting.");
      await page.getByTestId("task-chat-composer-send").click();
      await expect.poll(() => count("opening"), { timeout: 90_000 }).toBe(3);
      const third = session().filter(entry => entry.kind === "opening")[2]!.text;
      await writeFile(testInfo.outputPath(`${size}-third-opening.txt`), third);
      expect(third).toContain("Now add a greeting.");
      // The answer comes along, as a held answer in words or as the record of the settled card.
      expect(third).toMatch(/garden/i);
      await expect(page.getByText("Now add a greeting.", { exact: true }).first()).toBeVisible();
      await picture("5-the-next-message");
      await expect.soft(raw).toHaveCount(0);
    } finally {
      await letGo();
      await writeFile(path.join(gate, "take"), "");
      await picture("end").catch(() => undefined);
      for (const run of (await runs()).filter(run => ["queued", "running"].includes(run.status)))
        await api.post(`${origin}/api/heartbeat-runs/${run.runId}/cancel`, { headers: { Origin: origin }, data: {} });
      await context.close();
    }
  });
}
