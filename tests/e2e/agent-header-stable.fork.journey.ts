import { spawn } from "node:child_process";
import { randomUUID } from "node:crypto";
import { once } from "node:events";
import { mkdtemp, rm } from "node:fs/promises";
import { createServer } from "node:net";
import { tmpdir } from "node:os";
import path from "node:path";
import { expect, test, type Page } from "@playwright/test";

// The shared local board is always an admin. Use the built UI and the suite's
// server with a private database so a second, non-admin viewer can sign in.
async function authenticatedServer() {
  const socket = createServer().listen(0, "127.0.0.1");
  await once(socket, "listening");
  const address = socket.address();
  socket.close();
  await once(socket, "close");
  if (!address || typeof address === "string") throw new Error("Expected a loopback port");
  const origin = `http://127.0.0.1:${address.port}`;
  const home = await mkdtemp(path.join(tmpdir(), "agent-header-"));
  const server = spawn(process.execPath, [
    "--import", path.resolve("cli/node_modules/tsx/dist/loader.mjs"),
    "--input-type=module", "-e", 'await import("./tests/e2e/start-e2e-server.ts"); process.send("ready");',
  ], {
    stdio: ["ignore", "ignore", "inherit", "ipc"],
    env: {
      ...process.env, NODE_ENV: "test", PORT: String(address.port), PAPERCLIP_HOME: home,
      PAPERCLIP_CONFIG: path.join(home, "config.json"), PAPERCLIP_API_URL: origin,
      PAPERCLIP_BIND: "loopback", PAPERCLIP_DEPLOYMENT_MODE: "authenticated",
      PAPERCLIP_DEPLOYMENT_EXPOSURE: "private", PAPERCLIP_AUTH_DISABLE_SIGN_UP: "false",
      PAPERCLIP_E2E_BUILD_UI: "0", PAPERCLIP_OPEN_ON_LISTEN: "false",
      PAPERCLIP_UI_DEV_MIDDLEWARE: "false", BETTER_AUTH_SECRET: randomUUID(),
    },
  });
  const exited = once(server, "exit");
  return {
    origin,
    ready: Promise.race([once(server, "message"), exited]),
    async stop() {
      server.kill("SIGTERM");
      await exited;
      await rm(home, { recursive: true, force: true });
    },
  };
}

const assignment = "Make this someone's main agent";
const reason = "This Smarty's name is fixed.";
const header = (page: Page) => page.locator("header.agent-character-header");
const person = (page: Page) => page.getByRole("dialog").getByLabel("Person");

async function openOverview(page: Page, url: string) {
  const connected = page.waitForEvent("websocket", ws => new URL(ws.url()).pathname.endsWith("/events/ws"))
    .then(ws => ws.waitForEvent("framereceived"));
  await page.goto(url);
  await expect(page).toHaveURL(`${url}/overview`);
  await connected;
}

// Record transitions, not just the final DOM: the dialog can disappear and
// come back with the same selection before a locator assertion runs.
async function watchHeader(page: Page, agent: { id: string; name: string }, mode: "admin" | "fixed" | "editable") {
  const monitor = await page.evaluateHandle(({ name, mode, reason, assignment }) => {
    const dialog = document.querySelector('[role="dialog"]');
    const select = dialog?.querySelector("select");
    const value = select?.value;
    const url = location.href;
    const changes: string[] = [];
    let frames = 0;
    let previous = "";
    let handle: number;
    const sample = () => {
      const header = document.querySelector("header.agent-character-header");
      const title = header?.querySelector("h1");
      const fixed = title?.title === reason;
      const button = header?.querySelector(`button[aria-label="${assignment}"]`);
      const keptSelection = dialog?.isConnected && dialog.getAttribute("data-state") === "open"
        && select?.isConnected && value && select.value === value;
      const stable = location.href === url && title?.textContent === name && fixed === (mode !== "editable")
        && (mode === "admin" ? button && keptSelection : !button);
      const state = `fixed=${fixed} assign=${!!button} selected=${!!keptSelection} stable=${!!stable}`;
      if (previous !== state) changes.push(`frame ${frames}: ${state}`);
      previous = state;
      frames++;
      handle = requestAnimationFrame(sample);
    };
    sample();
    return () => { cancelAnimationFrame(handle); return { frames, changes }; };
  }, { name: agent.name, mode, reason, assignment });
  const detail = (url: URL) => url.pathname === `/api/agents/${agent.id}`;
  // Give the browser a paint with the real request in flight, even on loopback.
  await page.route(detail, async route => {
    await page.evaluate(() => new Promise<void>(resolve =>
      requestAnimationFrame(() => requestAnimationFrame(() => resolve()))));
    await route.continue();
  });
  const refreshed = page.waitForResponse(async response => detail(new URL(response.url()))
    && response.ok() && (await response.json()).status === "paused");
  return async () => {
    const response = await refreshed;
    await expect(header(page).locator('[role="status"] .sr-only')).toHaveText("Paused");
    const result = await monitor.evaluate(stop => new Promise<ReturnType<typeof stop>>(resolve =>
      requestAnimationFrame(() => resolve(stop()))));
    console.log(mode, response.status(), new URL(response.url()).pathname, "paused", result);
    expect.soft(result.frames).toBeGreaterThan(1);
    expect.soft(result.changes).toEqual([expect.stringContaining("stable=true")]);
  };
}

test("a live refresh keeps a primary name fixed for a member and the admin's assignment open", async ({ browser }, info) => {
  test.setTimeout(180_000);
  const viewer = async (role: string) => {
    const page = await browser.newPage({
      serviceWorkers: "block",
      recordVideo: process.env.FILM_HEADER ? { dir: info.outputPath(role) } : undefined,
    });
    page.on("request", request => {
      const { pathname } = new URL(request.url());
      if (/^\/api\/(agents\/[^/]+|cli-auth\/me)$/.test(pathname)) {
        console.log(role, request.method(), pathname, "on", new URL(page.url()).pathname);
      }
    });
    page.on("websocket", ws => ws.on("framereceived", ({ payload }) => {
      if (!payload.toString().includes('"agent.status"')) return;
      const event = JSON.parse(payload.toString());
      if (event.type === "agent.status") console.log(role, event.type, event.payload.agentId, event.payload.status);
    }));
    return page;
  };
  const admin = await viewer("admin");
  const member = await viewer("member");
  const server = await authenticatedServer();
  const { origin } = server;
  async function post(page: Page, route: string, data: object = {}) {
    const response = await page.request.post(`${origin}/api/${route}`, { headers: { Origin: origin }, data });
    expect(response.ok(), `POST ${route.split("/")[0]}: ${response.status()}`).toBe(true);
    return response.json();
  }
  const signUp = (page: Page, name: string) => post(page, "auth/sign-up/email", {
    name, email: `${randomUUID()}@example.test`, password: randomUUID(),
  });
  const createAgent = (company: { id: string }, name: string, reportsTo?: string) => post(admin, `companies/${company.id}/agents`, {
    name, reportsTo, adapterType: "process", adapterConfig: { command: "true" },
    runtimeConfig: { heartbeat: { enabled: false, wakeOnDemand: false } },
  });
  try {
    expect(await server.ready).toEqual(["ready"]);
    await signUp(admin, "Ari Admin");
    await post(admin, "bootstrap/claim");
    const company = await post(admin, "companies", { name: "Amber Studio" });
    const primary = await createAgent(company, "Garden Guide");
    const spare = await createAgent(company, "Trail Guide", primary.id);
    const invite = await post(admin, `companies/${company.id}/invites`, { allowedJoinTypes: "human", humanRole: "operator" });
    const { user } = await signUp(member, "Morgan Member");
    await post(member, `invites/${invite.token}/accept`, { requestType: "human" });
    const agents = `${origin}/${company.issuePrefix}/agents`;
    const url = `${agents}/${primary.urlKey}`;
    await Promise.all([openOverview(member, url), openOverview(admin, url)]);
    await expect(header(member).locator("h1")).toHaveAttribute("title", reason);
    await admin.getByRole("button", { name: assignment }).click();
    await person(admin).selectOption(user.id);
    await expect(person(admin)).toHaveValue(user.id);

    const checkMember = await watchHeader(member, primary, "fixed");
    const checkAdmin = await watchHeader(admin, primary, "admin");
    await post(admin, `agents/${primary.id}/pause`);
    await Promise.all([checkMember(), checkAdmin()]);

    // A different agent has its own edit policy, including during a live refresh.
    await member.getByRole("link", { name: spare.name }).click();
    await expect(member).toHaveURL(`${agents}/${spare.urlKey}/overview`);
    await expect(header(member).locator("h1")).toHaveText(spare.name);
    const checkSpare = await watchHeader(member, spare, "editable");
    await post(admin, `agents/${spare.id}/pause`);
    await checkSpare();
    await header(member).locator("h1").click();
    await expect(header(member).getByLabel("Agent name")).toHaveValue(spare.name);
    await expect(person(admin)).toHaveValue(user.id);
    console.log("Other agent: editable after pause; original admin selection retained.");

    // The same slug in a different company must not inherit the first dialog.
    const other = await post(admin, "companies", { name: "Blue Studio" });
    const twin = await createAgent(other, primary.name);
    expect(twin.urlKey).toBe(primary.urlKey);
    await openOverview(admin, `${origin}/${other.issuePrefix}/agents/${twin.urlKey}`);
    await expect(admin.getByRole("button", { name: /Open Blue Studio .* switcher/ })).toBeVisible();
    await expect(admin.getByRole("dialog")).toHaveCount(0);
    await admin.getByRole("button", { name: assignment }).click();
    await expect(person(admin)).toHaveValue("");
    await expect(person(admin).locator(`option[value="${user.id}"]`)).toHaveCount(0);
    console.log("Other company, same slug: dialog reset, previous member absent.");
  } finally {
    await Promise.all([admin.close(), member.close()]).finally(() => server.stop());
  }
});
