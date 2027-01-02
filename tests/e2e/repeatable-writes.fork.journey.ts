import { execFileSync, spawn } from "node:child_process";
import { randomUUID } from "node:crypto";
import { once } from "node:events";
import { mkdtemp } from "node:fs/promises";
import { createServer as createHttpServer } from "node:http";
import { createServer, type AddressInfo } from "node:net";
import { tmpdir } from "node:os";
import path from "node:path";
import { expect, test, type APIRequestContext, type Browser } from "@playwright/test";

const TITLE = "Agents may send a failed save again";
const SENTENCE = "When this is on, an agent may repeat a save that failed or got no clear answer, even if the entry then arrives twice.";
const COMPUTER = { viewport: { width: 1440, height: 900 } };
const PHONE = { viewport: { width: 393, height: 852 }, isMobile: true, hasTouch: true };

/** The shared server has no sign-in. This is the same built page and server with its own database and real browser sessions. */
async function authenticatedServer() {
  const socket = createServer().listen(0, "127.0.0.1");
  await once(socket, "listening");
  const address = socket.address();
  socket.close();
  await once(socket, "close");
  if (!address || typeof address === "string") throw new Error("Expected a loopback port");
  const origin = `http://127.0.0.1:${address.port}`;
  const home = await mkdtemp(path.join(tmpdir(), "repeatable-writes-"));
  const config = path.join(home, "config.json");
  const server = spawn(process.execPath, ["--import", path.resolve("cli/node_modules/tsx/dist/loader.mjs"), "tests/e2e/start-e2e-server.ts"], {
    stdio: "ignore",
    env: {
      ...process.env, NODE_ENV: "test", PORT: String(address.port), PAPERCLIP_HOME: home, PAPERCLIP_CONFIG: config,
      PAPERCLIP_API_URL: origin, PAPERCLIP_BIND: "loopback", PAPERCLIP_DEPLOYMENT_MODE: "authenticated",
      PAPERCLIP_DEPLOYMENT_EXPOSURE: "private", PAPERCLIP_E2E_BUILD_UI: "0", PAPERCLIP_OPEN_ON_LISTEN: "false",
      PAPERCLIP_UI_DEV_MIDDLEWARE: "false", BETTER_AUTH_SECRET: randomUUID(), PAPERCLIP_TOOL_ACCESS_ALLOW_PRIVATE_ENDPOINTS: "true",
    },
  });
  const exited = once(server, "exit");
  return { origin, config, server, async stop() {
    server.kill("SIGTERM");
    await exited; // The server's folder, with its logs, is kept.
  } };
}

/** An MCP server on this computer that keeps notes. */
async function notesServer() {
  let nextSetup: Promise<void> | undefined;
  const server = createHttpServer(async (req, res) => {
    let raw = "";
    for await (const chunk of req) raw += chunk;
    const rpc = JSON.parse(raw || "{}") as { id?: unknown; method?: string };
    if (nextSetup) {
      await nextSetup;
      res.writeHead(500).end();
      return;
    }
    if (rpc.id === undefined) { res.writeHead(202).end(); return; }
    const result = rpc.method === "initialize" ? { protocolVersion: "2025-06-18", capabilities: { tools: {} }, serverInfo: { name: "notes", version: "1" } }
      : { tools: [{ name: "save_note", description: "Save a note", inputSchema: { type: "object", properties: {} } }] };
    res.writeHead(200, { "content-type": "application/json" });
    res.end(JSON.stringify({ jsonrpc: "2.0", id: rpc.id, result }));
  }).listen(0, "127.0.0.1");
  await once(server, "listening");
  return { url: `http://127.0.0.1:${(server.address() as AddressInfo).port}/mcp`,
    holdFailedSetup: () => {
      let fail!: () => void;
      nextSetup = new Promise<void>(resolve => { fail = resolve; });
      return fail;
    },
    close: () => { server.closeAllConnections(); server.close(); } };
}

test.setTimeout(180_000);
test.use({ screenshot: "off", video: "off", trace: "off" });

// Ann owns the company and lets agents repeat a failed save on one connection. Ben may only look. Each opens the connection's
// page on a computer and on a phone, first before the connection's actions have been loaded.
test("a person lets agents send a failed save again, and somebody who may only look reads how it stands", async ({ browser }) => {
  const notes = await notesServer(), { origin, config, server, stop } = await authenticatedServer();
  try {
    await expect.poll(async () => {
      if (server.exitCode !== null) throw new Error(`Authenticated server exited: ${server.exitCode}`);
      const response = await fetch(`${origin}/api/health`).catch(() => null);
      return response?.ok && (await response.json()).deploymentMode;
    }, { timeout: 90_000 }).toBe("authenticated");

    async function post(request: APIRequestContext, route: string, data: object) {
      const response = await request.post(`${origin}/api/${route}`, { headers: { Origin: origin }, data });
      expect(response.ok(), `POST ${route.split("/")[0]}: ${response.status()}`).toBe(true);
      return response.json();
    }
    /** One person with a session on a computer and one on a phone. */
    async function person(name: string, from: Browser) {
      const account = { email: `${randomUUID()}@example.invalid`, password: randomUUID() };
      const open = (options: object) => from.newPage({ ...options, serviceWorkers: "block" });
      const computer = await open(COMPUTER), phone = await open(PHONE);
      await post(computer.request, "auth/sign-up/email", { name, ...account });
      await post(phone.request, "auth/sign-in/email", account);
      return { computer, phone };
    }
    const accept = (request: APIRequestContext, url: string) =>
      post(request, `invites/${new URL(url, origin).pathname.split("/").at(-1)}/accept`, { requestType: "human" });

    const ann = await person("Ann", browser), ben = await person("Ben", browser);
    await accept(ann.computer.request, execFileSync(process.platform === "win32" ? "pnpm.cmd" : "pnpm", [
      "--filter", "@paperclipai/db", "exec", "tsx", path.resolve("packages/db/scripts/create-auth-bootstrap-invite.ts"),
      "--config", config, "--base-url", origin,
    ], { encoding: "utf8" }).trim());
    const company = await post(ann.computer.request, "companies", { name: "Repeatable writes" });
    const { inviteUrl } = await post(ann.computer.request, `companies/${company.id}/invites`, { allowedJoinTypes: "human", humanRole: "viewer" });
    await accept(ben.computer.request, inviteUrl);
    const connection = await post(ann.computer.request, `companies/${company.id}/tools/connections`, {
      name: "Team notes", transport: "mcp_remote", authKind: "none", status: "active", enabled: true, config: { url: notes.url },
    });

    /** Opens the page anew and finds the setting, which has to fit the screen. */
    const setting = async (page: typeof ann.computer) => {
      await page.goto(`${origin}/${company.issuePrefix}/apps/${connection.id}/permissions`);
      const region = page.getByRole("region", { name: TITLE });
      await region.scrollIntoViewIfNeeded();
      await expect(region.getByText(SENTENCE)).toBeVisible();
      const box = (await region.boundingBox())!;
      expect(box.x).toBeGreaterThanOrEqual(0);
      expect(box.x + box.width).toBeLessThanOrEqual(page.viewportSize()!.width);
      return { region, toggle: region.getByRole("switch", { name: TITLE }) };
    };
    const reads = async (page: typeof ann.computer, how: "On" | "Off") => {
      const { region, toggle } = await setting(page);
      await expect(region.getByText(how, { exact: true })).toBeVisible();
      await expect(toggle, "Ben can't change it").toHaveCount(0);
    };

    await reads(ben.phone, "Off");
    const { toggle } = await setting(ann.computer);
    await expect(toggle).not.toBeChecked();
    await toggle.click();
    await expect(toggle).toBeChecked();
    await expect(toggle).toBeEnabled();
    const viewer = ben.phone.getByRole("region", { name: TITLE });
    await expect.soft(viewer.getByText("On", { exact: true }), "the open viewer updates").toBeVisible();
    await expect((await setting(ann.computer)).toggle, "also after the page is opened anew").toBeChecked();
    await reads(ben.computer, "On");
    await reads(ben.phone, "On");

    const onPhone = (await setting(ann.phone)).toggle;
    await expect(onPhone).toBeChecked();
    await onPhone.tap();
    await expect(onPhone).not.toBeChecked();
    await expect(onPhone).toBeEnabled();
    await expect.soft(toggle, "the other device updates without reopening").not.toBeChecked();
    await reads(ben.computer, "Off");

    for (const page of [ann.computer, ann.phone]) {
      await page.goto(`${origin}/${company.issuePrefix}/activity`);
      for (const verb of ["marked writes as repeatable on", "took away the repeatable-writes mark of"]) {
        const line = page.getByRole("listitem").filter({ hasText: verb });
        await expect(line).toHaveCount(1);
        await expect(line, "with the person's name").toContainText("Ann");
      }
    }
    // A new setup takes the mark away. Hold the app's response until the other device sees that,
    // then fail the setup. The old connection and its mark come back, without reloading the page.
    const owner = await setting(ann.computer);
    await owner.toggle.click();
    await expect(viewer.getByText("On", { exact: true })).toBeVisible();
    const fail = notes.holdFailedSetup();
    const setup = ann.phone.request.post(`${origin}/api/companies/${company.id}/tools/apps/connect`, {
      headers: { Origin: origin }, data: { link: notes.url, name: "Team notes", authMode: "none", reconnectConnectionId: connection.id },
    });
    try {
      await expect(owner.toggle).not.toBeChecked();
    } finally { fail(); }
    expect((await setup).ok()).toBe(false);
    await expect(owner.toggle).toBeChecked();
    await expect(viewer.getByText("On", { exact: true })).toBeVisible();
  } finally { notes.close(); await stop(); }
});
