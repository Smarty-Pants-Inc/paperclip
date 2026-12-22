import { execFileSync, spawn } from "node:child_process";
import { randomUUID } from "node:crypto";
import { once } from "node:events";
import { mkdtemp } from "node:fs/promises";
import { createServer } from "node:net";
import { tmpdir } from "node:os";
import path from "node:path";
import { expect, test, type APIRequestContext, type BrowserContext } from "@playwright/test";

// Ours. The conversations the product opens for one person (the dashboard, a responsibility's bar, a status update,
// an automation and onboarding) stay private and in no project. Real sign-in needs its own server: the shared one
// trusts every caller as the same person.
test.setTimeout(240_000);

async function authenticatedServer() {
  const socket = createServer().listen(0, "127.0.0.1");
  await once(socket, "listening");
  const address = socket.address();
  socket.close();
  await once(socket, "close");
  if (!address || typeof address === "string") throw new Error("Expected a loopback port");
  const origin = `http://127.0.0.1:${address.port}`;
  const home = await mkdtemp(path.join(tmpdir(), "personal-conversations-"));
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
    await Promise.race([exited, new Promise<void>(resolve => setTimeout(resolve, 5000))]);
    if (server.exitCode === null) server.kill("SIGKILL");
    await exited;
    // The agent runs here; its run logs live under the server's home, so the folder is kept, not removed.
  } };
}

test("the five conversations opened for one person stay private and add no project to anyone's list", async ({ browser }) => {
  const { origin, config, server, stop } = await authenticatedServer();
  const contexts: BrowserContext[] = [];
  const send = async (request: APIRequestContext, method: "POST" | "PATCH", route: string, data: object) => {
    const response = await request.fetch(`${origin}/api/${route}`, { method, headers: { Origin: origin }, data });
    expect(response.ok(), `${method} ${route}: ${response.status()} ${await response.text()}`).toBe(true);
    return response.json();
  };
  const signedIn = async (name: string) => {
    const context = await browser.newContext({ serviceWorkers: "block" });
    contexts.push(context);
    await send(context.request, "POST", "auth/sign-up/email", { name, email: `${randomUUID()}@example.invalid`, password: randomUUID() });
    return context;
  };
  const accept = (request: APIRequestContext, url: string) =>
    send(request, "POST", `invites/${new URL(url, origin).pathname.split("/").at(-1)}/accept`, { requestType: "human" });
  try {
    await expect.poll(async () => {
      if (server.exitCode !== null) throw new Error(`Authenticated server exited: ${server.exitCode}`);
      const response = await fetch(`${origin}/api/health`).catch(() => null);
      return response?.ok && (await response.json()).deploymentMode;
    }, { timeout: 90_000 }).toBe("authenticated");

    const admin = (await signedIn("Company owner")).request;
    const bootstrap = execFileSync(process.platform === "win32" ? "pnpm.cmd" : "pnpm", [
      "--filter", "@paperclipai/db", "exec", "tsx", path.resolve("packages/db/scripts/create-auth-bootstrap-invite.ts"),
      "--config", config, "--base-url", origin,
    ], { encoding: "utf8" }).trim();
    await accept(admin, bootstrap);
    await send(admin, "PATCH", "instance/settings/experimental", { enableResponsibilities: true, enableAgentChat: true });
    const company = await send(admin, "POST", "companies", { name: "Personal conversations" });
    const scope = `companies/${company.id}`;
    const createAgent = (name: string) => send(admin, "POST", `${scope}/agents`, {
      name, adapterType: "process",
      adapterConfig: { command: process.execPath, args: ["-e", ""], graceSec: 1 },
      runtimeConfig: { heartbeat: { enabled: false, wakeOnDemand: true } },
    });
    // The first agent becomes its creator's own; the members work with the second.
    await createAgent("Owner primary");
    const agent = await createAgent("Guide");
    await send(admin, "POST", `${scope}/projects`, { name: "Operations", status: "in_progress" });

    const member = async (name: string) => {
      const context = await signedIn(name);
      const invite = await send(admin, "POST", `${scope}/invites`, { allowedJoinTypes: "human", humanRole: "operator" });
      await accept(context.request, invite.inviteUrl);
      return context;
    };
    const personContext = await member("Person");
    const person = personContext.request;
    const teammate = (await member("Teammate")).request;

    const responsibility = await send(person, "POST", `${scope}/responsibilities`, { title: "Runway stays comfortable", runByAgentId: agent.id });
    const task = await send(person, "POST", `${scope}/issues`, { title: "Send the weekly update", status: "backlog" });

    const read = async (request: APIRequestContext, id: string) => {
      const response = await request.get(`${origin}/api/issues/${id}`);
      return { status: response.status(), body: await response.json() };
    };
    const projectNames = async (request: APIRequestContext) => {
      const response = await request.get(`${origin}/api/${scope}/projects`);
      expect(response.status()).toBe(200);
      return ((await response.json()) as { name: string }[]).map(project => project.name).sort();
    };

    const open: [string, () => Promise<string>][] = [
      ["responsibility_dashboard", async () =>
        (await send(person, "POST", `${scope}/responsibility-dashboard/conversation`, { mode: "create", agentId: agent.id })).conversation.issueId],
      ["responsibility_bar", async () =>
        (await send(person, "POST", `responsibilities/${responsibility.id}/bar-conversation`, { agentId: agent.id })).conversation.issueId],
      ["responsibility_status_update", async () => {
        await send(person, "POST", `responsibilities/${responsibility.id}/status-report/request`, {});
        // The answer does not name the conversation; the person's own task list does.
        const list = await person.get(`${origin}/api/${scope}/issues?originKind=responsibility_status_update&originId=${responsibility.id}`);
        expect(list.status()).toBe(200);
        return (await list.json())[0]?.id;
      }],
      ["automation_conversation", async () =>
        (await send(person, "POST", `issues/${task.id}/automation-conversation`, { agentId: agent.id })).conversation.issueId],
      ["onboarding_chat", async () => (await send(person, "POST", `${scope}/chats/${agent.id}/onboarding`, {})).id],
    ];
    for (const [kind, start] of open) {
      const id = await start();
      expect(id, `${kind} opens a conversation`).toBeTruthy();
      for (const moment of ["opened", "set private again"]) {
        if (moment !== "opened") await send(person, "PATCH", `issues/${id}`, { visibility: "private" });
        const [own, other, projects] = [await read(person, id), await read(teammate, id), await projectNames(person)];
        console.log("personal-conversation", JSON.stringify({
          utc: new Date().toISOString(), kind, moment, person: own.status, teammate: other.status,
          visibility: own.body.visibility, filed: own.body.projectId != null, projects,
        }));
        const at = `${kind}, ${moment}`;
        expect.soft(own.status, `${at}: the person reads it`).toBe(200);
        expect.soft(own.body, at).toMatchObject({ originKind: kind, visibility: "private" });
        expect.soft(own.body.projectId ?? null, `${at}: it is in no project`).toBeNull();
        expect.soft(other.status, `${at}: a teammate does not`).toBe(404);
        expect.soft(projects, `${at}: the person's projects`).toEqual(["Operations"]);
      }
    }

    // What the person sees: their Projects page holds the company's project and nothing made for them.
    const page = await personContext.newPage();
    await page.goto(`${origin}/${company.issuePrefix}/projects`);
    const main = page.getByRole("main");
    await expect(main.getByText("Operations", { exact: true }).first()).toBeVisible({ timeout: 30_000 });
    await expect(main.getByText("My private tasks", { exact: true })).toHaveCount(0);
  } finally {
    for (const context of contexts) await context.close().catch(() => {});
    await stop();
  }
});
