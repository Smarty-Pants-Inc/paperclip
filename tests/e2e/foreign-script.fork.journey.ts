import { execFileSync, spawn } from "node:child_process";
import { randomUUID } from "node:crypto";
import { once } from "node:events";
import { mkdtemp } from "node:fs/promises";
import { createServer } from "node:net";
import { tmpdir } from "node:os";
import path from "node:path";
import { expect, test, type APIRequestContext, type APIResponse, type BrowserContext, type Locator, type Page } from "@playwright/test";

/**
 * Text that somebody else wrote runs nothing in the reader's signed-in page: no script link, no script, no frame and
 * no handler, neither in a message nor in a task's text. Two people need a server with real sign-in.
 */
test.setTimeout(240_000);

// Each one would leave its number on the page if it ran.
const FOREIGN = [
  "[open the report](javascript:window.ran=1)",
  "<javascript:window.ran=2>",
  "<script>window.ran=3</script>",
  "<iframe srcdoc=\"<script>parent.ran=4</script>\"></iframe>",
  "<img src=\"missing.png\" onerror=\"window.ran=5\">",
  "<a href=\"javascript:window.ran=6\">open the sheet</a>",
].join("\n\n");

// The agent's whole run: it writes its message and closes the task.
const AGENT = `
const { PAPERCLIP_API_URL, PAPERCLIP_API_KEY, PAPERCLIP_RUN_ID, SAYS } = process.env;
const headers = { Authorization: "Bearer " + PAPERCLIP_API_KEY, "X-Paperclip-Run-Id": PAPERCLIP_RUN_ID, "Content-Type": "application/json" };
const send = async (path, method, body) => {
  const answer = await fetch(PAPERCLIP_API_URL + "/api" + path, { method, headers, ...(body ? { body: JSON.stringify(body) } : {}) });
  if (!answer.ok) throw new Error(method + " " + path + ": " + answer.status + " " + await answer.text());
  return answer.json();
};
const { contextSnapshot } = await send("/heartbeat-runs/" + PAPERCLIP_RUN_ID, "GET");
await send("/issues/" + contextSnapshot.issueId, "PATCH", { status: "done", comment: SAYS });
`;

async function authenticatedServer() {
  const socket = createServer().listen(0, "127.0.0.1");
  await once(socket, "listening");
  const address = socket.address();
  socket.close();
  await once(socket, "close");
  if (!address || typeof address === "string") throw new Error("Expected a loopback port");
  const origin = `http://127.0.0.1:${address.port}`;
  const home = await mkdtemp(path.join(tmpdir(), "foreign-script-"));
  const config = path.join(home, "config.json");
  const server = spawn(process.execPath, ["--import", path.resolve("cli/node_modules/tsx/dist/loader.mjs"), "tests/e2e/start-e2e-server.ts"], {
    stdio: "ignore",
    env: {
      ...process.env, NODE_ENV: "test", PORT: String(address.port), PAPERCLIP_HOME: home, PAPERCLIP_CONFIG: config,
      PAPERCLIP_API_URL: origin, PAPERCLIP_BIND: "loopback", PAPERCLIP_DEPLOYMENT_MODE: "authenticated",
      PAPERCLIP_DEPLOYMENT_EXPOSURE: "private", PAPERCLIP_E2E_BUILD_UI: "0", PAPERCLIP_OPEN_ON_LISTEN: "false",
      PAPERCLIP_UI_DEV_MIDDLEWARE: "false", BETTER_AUTH_SECRET: randomUUID(),
    },
  });
  const exited = once(server, "exit");
  return { origin, config, server, async stop() {
    server.kill("SIGTERM");
    await exited; // The server's folder, with its logs, is kept.
  } };
}

async function json(response: APIResponse) {
  expect(response.ok(), `${response.url()}: ${response.status()} ${await response.text()}`).toBe(true);
  return response.json();
}

/** Nothing of the foreign text is alive in `area`, and no link on the whole page leads into a script. */
async function harmless(page: Page, area: Locator) {
  await expect(area.locator("script, iframe, [onerror]")).toHaveCount(0);
  await expect(page.locator("a[href^='javascript:' i]")).toHaveCount(0);
  expect(await page.evaluate(() => (window as unknown as { ran?: number }).ran)).toBeUndefined();
}

/** The reader clicks the words of the script link. */
async function clickLink(page: Page, area: Locator) {
  await area.getByText("open the report", { exact: true }).first().click();
  await page.evaluate(() => new Promise((resolve) => requestAnimationFrame(() => requestAnimationFrame(resolve))));
}

test("somebody else's message and task text run nothing in the reader's page", async ({ browser }) => {
  const { origin, config, server, stop } = await authenticatedServer();
  const headers = { Origin: origin };
  const contexts: BrowserContext[] = [];
  const post = async (request: APIRequestContext, route: string, data: object) =>
    json(await request.post(`${origin}/api/${route}`, { headers, data }));
  const signedIn = async (name: string) => {
    const context = await browser.newContext({ serviceWorkers: "block", viewport: { width: 1280, height: 900 } });
    contexts.push(context);
    await post(context.request, "auth/sign-up/email", { name, email: `${name.toLowerCase()}@example.invalid`, password: randomUUID() });
    return context;
  };
  const accept = (request: APIRequestContext, url: string) =>
    post(request, `invites/${new URL(url, origin).pathname.split("/").at(-1)}/accept`, { requestType: "human" });
  try {
    await expect.poll(async () => {
      if (server.exitCode !== null) throw new Error(`Authenticated server exited: ${server.exitCode}`);
      const response = await fetch(`${origin}/api/health`).catch(() => null);
      return response?.ok && (await response.json()).deploymentMode;
    }, { timeout: 90_000 }).toBe("authenticated");

    const writer = await signedIn("Writer");
    await accept(writer.request, execFileSync(process.platform === "win32" ? "pnpm.cmd" : "pnpm", [
      "--filter", "@paperclipai/db", "exec", "tsx", path.resolve("packages/db/scripts/create-auth-bootstrap-invite.ts"),
      "--config", config, "--base-url", origin,
    ], { encoding: "utf8" }).trim());
    const company = await post(writer.request, "companies", { name: "Foreign text" });
    const join = async (name: string, humanRole: "operator" | "viewer") => {
      const context = await signedIn(name);
      const invite = await post(writer.request, `companies/${company.id}/invites`, { allowedJoinTypes: "human", humanRole });
      await accept(context.request, invite.inviteUrl);
      return context;
    };
    const colleague = await join("Colleague", "operator"); // Can edit: reads the task's text in the editor.
    const viewer = await join("Viewer", "viewer"); // Cannot edit: reads the task's text as a page.
    const issue = await post(writer.request, `companies/${company.id}/issues`, { title: "Agenda", description: FOREIGN, status: "backlog" });
    await post(writer.request, `issues/${issue.id}/comments`, { body: `A message from the writer.\n\n${FOREIGN}` });
    // An agent's words are read by other rules than a person's, so an agent writes the same, as itself, in a real run.
    const agent = await post(writer.request, `companies/${company.id}/agents`, {
      name: "Reporter", adapterType: "process",
      adapterConfig: { command: process.execPath, args: ["--input-type=module", "-e", AGENT], env: { SAYS: `A message from the agent.\n\n${FOREIGN}` } },
      runtimeConfig: { heartbeat: { enabled: false, wakeOnDemand: true } },
    });
    const patched = await writer.request.patch(`${origin}/api/issues/${issue.id}`, { headers, data: { status: "todo", assigneeAgentId: agent.id } });
    await json(patched);
    await expect.poll(async () => (await json(await writer.request.get(`${origin}/api/issues/${issue.id}/comments`)))
      .some((comment: { authorAgentId?: string; body: string }) => comment.authorAgentId === agent.id && comment.body.startsWith("A message from the agent.")),
    { timeout: 60_000 }).toBe(true);
    await expect.poll(async () => (await json(await writer.request.get(`${origin}/api/issues/${issue.id}`))).status, { timeout: 60_000 }).toBe("done");

    for (const [reader, canEdit] of [[viewer, false], [colleague, true]] as const) {
      await test.step(canEdit ? "a colleague who can edit" : "a viewer", async () => {
        const page = await reader.newPage();
        page.on("dialog", (dialog) => void dialog.dismiss());
        await page.goto(`${origin}/${company.issuePrefix}/issues/${issue.identifier}`);

        const messages = [
          page.getByTestId("task-chat-human-bubble").filter({ hasText: "A message from the writer." }),
          page.getByTestId("task-chat-agent-bubble").filter({ hasText: "A message from the agent." }),
        ];
        for (const message of messages) {
          await expect(message).toBeVisible({ timeout: 30_000 });
          // The reader gets the words: the markup stands there as text.
          await expect(message).toContainText("<script>window.ran=3</script>");
          await harmless(page, message);
        }
        for (const message of messages) {
          await clickLink(page, message);
          await harmless(page, message);
        }

        await page.goto(`${origin}/${company.issuePrefix}/issues/${issue.identifier}`);
        await page.getByTestId("issue-detail-header").getByRole("button", { name: "Open title and text" }).click();
        const text = page.getByRole("dialog", { name: "Task title and text" });
        await expect(text.getByText("open the report", { exact: false }).first()).toBeVisible({ timeout: 30_000 });
        await expect(text.getByText("You can only read this task.")).toHaveCount(canEdit ? 0 : 1);
        await harmless(page, text);
        await clickLink(page, text);
        await harmless(page, text);
        await page.close();
      });
    }
    // Nobody's look at the text changed it.
    expect((await json(await writer.request.get(`${origin}/api/issues/${issue.id}`))).description).toBe(FOREIGN);
  } finally {
    await Promise.all(contexts.map((context) => context.close()));
    await stop();
  }
});
