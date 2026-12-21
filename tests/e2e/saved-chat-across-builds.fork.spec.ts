import { execFileSync, spawn, type ChildProcess } from "node:child_process";
import { randomUUID } from "node:crypto";
import { once } from "node:events";
import { mkdtemp, readFile, rm, writeFile } from "node:fs/promises";
import { createServer as createHttpServer, request as httpRequest } from "node:http";
import { connect as netConnect, createServer as createNetServer } from "node:net";
import { tmpdir } from "node:os";
import path from "node:path";
import { expect, test, type APIRequestContext, type BrowserContext, type Page } from "@playwright/test";

const BUILD_A = "a".repeat(40);
const BUILD_B = "b".repeat(40);

test.setTimeout(360_000);
test.use({ screenshot: "off", video: "off", trace: "off" });

async function freePort() {
  const socket = createNetServer().listen(0, "127.0.0.1");
  await once(socket, "listening");
  const address = socket.address();
  socket.close();
  await once(socket, "close");
  if (!address || typeof address === "string") throw new Error("Expected a loopback port");
  return address.port;
}

async function switchableProxy() {
  let targetPort = 0;
  const server = createHttpServer((request, response) => {
    if (!targetPort) {
      response.statusCode = 503;
      response.end();
      return;
    }
    const upstream = httpRequest({
      host: "127.0.0.1", port: targetPort, method: request.method, path: request.url, headers: request.headers,
    }, upstreamResponse => {
      response.writeHead(upstreamResponse.statusCode ?? 502, upstreamResponse.headers);
      upstreamResponse.pipe(response);
    });
    upstream.on("error", () => {
      if (!response.headersSent) response.writeHead(502);
      response.end();
    });
    request.pipe(upstream);
  });
  server.on("upgrade", (request, socket, head) => {
    const upstream = netConnect(targetPort, "127.0.0.1", () => {
      const headers = Object.entries(request.headers)
        .flatMap(([key, value]) => Array.isArray(value) ? value.map(item => `${key}: ${item}`) : [`${key}: ${value}`]);
      upstream.write([`${request.method} ${request.url} HTTP/1.1`, ...headers, "", ""].join("\r\n"));
      if (head.length) upstream.write(head);
      socket.pipe(upstream);
      upstream.pipe(socket);
    });
    upstream.on("error", () => socket.destroy());
    socket.on("error", () => upstream.destroy());
  });
  server.listen(0, "127.0.0.1");
  await once(server, "listening");
  const address = server.address();
  if (!address || typeof address === "string") throw new Error("Expected a loopback proxy port");
  return {
    origin: `http://127.0.0.1:${address.port}`,
    setTarget(port: number) { targetPort = port; },
    async stop() {
      server.closeAllConnections();
      server.close();
      await once(server, "close").catch(() => {});
    },
  };
}

async function waitForHealth(origin: string, child: ChildProcess, deadlineMs = 120_000) {
  const deadline = Date.now() + deadlineMs;
  let last = "no response";
  while (Date.now() < deadline) {
    if (child.exitCode !== null) throw new Error(`Server exited early with code ${child.exitCode}`);
    try {
      const response = await fetch(`${origin}/api/health`);
      if (response.ok) {
        const body = await response.json();
        if (body.deploymentMode === "authenticated") return;
        last = `deploymentMode=${body.deploymentMode}`;
      } else {
        last = `HTTP ${response.status}`;
      }
    } catch (error) {
      last = error instanceof Error ? error.message : String(error);
    }
    await new Promise(resolve => setTimeout(resolve, 250));
  }
  throw new Error(`Server did not become healthy: ${last}`);
}

async function stopServer(child: ChildProcess | undefined) {
  if (!child || child.exitCode !== null) return;
  const exited = once(child, "exit");
  child.kill("SIGTERM");
  await Promise.race([exited, new Promise(resolve => setTimeout(resolve, 15_000))]);
  if (child.exitCode === null) child.kill("SIGKILL");
}

function gate() {
  let open!: () => void;
  const pending = new Promise<void>(resolve => { open = resolve; });
  return { open, pending };
}

type SavedRecord = { shapeVersion?: number; [key: string]: unknown };

test("saved chat survives a new stamped build, discards a changed shape, and never shows another user's chat", async ({ browser }) => {
  // Two builds of the same UI source are served on one origin with different
  // page build-commit stamps, the source the app reads for its build id.
  const proxy = await switchableProxy();
  const origin = proxy.origin;
  const portA = await freePort();
  let portB = await freePort();
  while (portB === portA) portB = await freePort();
  proxy.setTarget(portA);
  const home = await mkdtemp(path.join(tmpdir(), "saved-chat-builds-"));
  const configA = path.join(home, "config-a.json");
  const configB = path.join(home, "config-b.json");
  const secret = randomUUID();
  const serverEnv = {
    ...process.env, NODE_ENV: "test", PAPERCLIP_HOME: home, PAPERCLIP_API_URL: origin,
    PAPERCLIP_INSTANCE_ID: "playwright-e2e",
    PAPERCLIP_BIND: "loopback", PAPERCLIP_DEPLOYMENT_MODE: "authenticated",
    PAPERCLIP_DEPLOYMENT_EXPOSURE: "private", PAPERCLIP_E2E_BUILD_UI: "0",
    PAPERCLIP_OPEN_ON_LISTEN: "false", PAPERCLIP_UI_DEV_MIDDLEWARE: "false", BETTER_AUTH_SECRET: secret,
  };
  let serverA: ChildProcess | undefined;
  let serverB: ChildProcess | undefined;
  const contexts: BrowserContext[] = [];
  try {
    serverA = spawn(process.execPath, ["--import", path.resolve("cli/node_modules/tsx/dist/loader.mjs"), path.resolve("tests/e2e/start-e2e-server.ts")], {
      stdio: "ignore",
      env: { ...serverEnv, PORT: String(portA), PAPERCLIP_CONFIG: configA, PAPERCLIP_BUILD_COMMIT: BUILD_A },
    });
    await waitForHealth(`http://127.0.0.1:${portA}`, serverA);
    const config = JSON.parse(await readFile(configA, "utf8"));
    expect(config.database.connectionString).toContain("postgres://");
    const serverAData = path.join(home, "instances", "playwright-e2e", "data");
    await writeFile(configB, JSON.stringify({ ...config, server: { ...config.server, port: portB } }));
    serverB = spawn(process.execPath, ["--import", path.resolve("cli/node_modules/tsx/dist/loader.mjs"), path.resolve("server/src/index.ts")], {
      stdio: "ignore",
      env: {
        ...serverEnv, PORT: String(portB), PAPERCLIP_CONFIG: configB, DATABASE_URL: config.database.connectionString,
        PAPERCLIP_STORAGE_LOCAL_DIR: path.join(serverAData, "storage"),
        PAPERCLIP_SECRETS_MASTER_KEY_FILE: path.join(home, "instances", "playwright-e2e", "secrets", "master.key"),
        PAPERCLIP_BUILD_COMMIT: BUILD_B,
      },
    });
    await waitForHealth(`http://127.0.0.1:${portB}`, serverB);

    async function controlContext() {
      const context = await browser.newContext({ serviceWorkers: "block" });
      contexts.push(context);
      return context;
    }
    const headers = { Origin: origin };
    async function post(request: APIRequestContext, route: string, data: object) {
      const response = await request.post(`${origin}/api/${route}`, { headers, data });
      expect(response.ok(), `POST ${route.split("/")[0]}: ${response.status()}`).toBe(true);
      return response.json();
    }
    async function signUp(request: APIRequestContext, name: string) {
      const email = `${randomUUID()}@example.invalid`;
      await post(request, "auth/sign-up/email", { name, email, password: randomUUID() });
    }

    const ownerContext = await controlContext();
    const ownerPage = await ownerContext.newPage();
    await signUp(ownerPage.request, "Company owner");
    const invite = execFileSync(process.platform === "win32" ? "pnpm.cmd" : "pnpm", [
      "--filter", "@paperclipai/db", "exec", "tsx", path.resolve("packages/db/scripts/create-auth-bootstrap-invite.ts"),
      "--config", configA, "--base-url", origin,
    ], { encoding: "utf8" }).trim();
    const accept = (request: APIRequestContext, url: string) =>
      post(request, `invites/${new URL(url, origin).pathname.split("/").at(-1)}/accept`, { requestType: "human" });
    await accept(ownerPage.request, invite);
    const company = await post(ownerPage.request, "companies", { name: "Saved chat builds" });
    const scope = `companies/${company.id}`;
    const createAgent = (name: string) => post(ownerPage.request, `${scope}/agents`, {
      name, adapterType: "process", adapterConfig: { command: "true" },
      runtimeConfig: { heartbeat: { enabled: false, wakeOnDemand: false } },
    });
    await createAgent("Owner primary");
    const agent = await createAgent("Shared agent");
    const join = await post(ownerPage.request, `${scope}/invites`, { allowedJoinTypes: "human", humanRole: "operator" });

    const memberContext = await controlContext();
    const memberPage = await memberContext.newPage();
    await signUp(memberPage.request, "Chat member");
    await accept(memberPage.request, join.inviteUrl);
    const chat = await post(memberPage.request, `${scope}/chats/${agent.id}`, {});
    await post(memberPage.request, `issues/${chat.id}/comments`, { body: `Earlier made-up message ${randomUUID()}`, clientRequestId: randomUUID() });
    const text = `Newest saved message ${randomUUID()}`;
    await post(memberPage.request, `issues/${chat.id}/comments`, { body: text, clientRequestId: randomUUID() });
    const url = `${origin}/${company.issuePrefix}/chats/${agent.id}`;

    // Build A: open the made-up chat and let the app save its own record.
    const metaA = await (await fetch(origin)).text();
    expect(metaA).toContain(`<meta name="paperclip-build-commit" content="${BUILD_A}" />`);
    await memberPage.goto(url);
    await expect(memberPage.getByText(text, { exact: true }).first()).toBeVisible();
    await memberPage.goto(`${origin}/favicon.svg`);
    const saved = (tab: Page) => tab.evaluate(body => Object.keys(localStorage).some(key =>
      key.startsWith("paperclip:query-cache:v1:") && localStorage.getItem(key)?.includes(body)), text);
    await expect.poll(() => saved(memberPage)).toBe(true);
    const memberStorage = await memberContext.storageState();
    const ownerStorage = await ownerContext.storageState();
    await memberPage.close();
    await memberContext.close();

    const afterPaint = (tab: Page) => tab.evaluate(() =>
      new Promise<void>(resolve => requestAnimationFrame(() => requestAnimationFrame(() => resolve()))));
    const crossDeadline = async (tab: Page, ms: number) => {
      const deadline = await tab.evaluate(delay => Date.now() + delay, ms);
      await tab.clock.fastForward(ms);
      await tab.waitForFunction(end => Date.now() >= end, deadline);
      await afterPaint(tab);
    };
    const holdReads = async (tab: Page) => {
      const rest = gate();
      await tab.route("**/api/**", async route => {
        const pathname = new URL(route.request().url()).pathname;
        if (pathname === "/api/health" || pathname === "/api/auth/get-session") await route.continue();
        else await rest.pending;
      });
      return { release: rest.open };
    };
    const openOnBuildB = async (context: BrowserContext) => {
      const tab = await context.newPage();
      await tab.clock.install();
      const held = await holdReads(tab);
      const health = tab.waitForResponse(response => new URL(response.url()).pathname === "/api/health" && response.ok());
      const session = tab.waitForResponse(response => new URL(response.url()).pathname === "/api/auth/get-session" && response.status() === 200);
      await tab.goto(url, { waitUntil: "commit" });
      await Promise.all([health, session]);
      await expect(tab.locator('meta[name="paperclip-build-commit"]')).toHaveAttribute("content", BUILD_B);
      await expect.poll(() => tab.evaluate(() => {
        const root = document.getElementById("root");
        return Boolean(root?.firstElementChild) && (document.querySelector('[data-testid="task-chat-history-loading"]') !== null
          || document.body.innerText.includes("Loading conversation"));
      })).toBe(true);
      await afterPaint(tab);
      await afterPaint(tab);
      return { tab, held };
    };

    // Build B serves the same UI with another build commit in the page meta.
    proxy.setTarget(portB);
    const metaB = await (await fetch(origin)).text();
    expect(metaB).toContain(`<meta name="paperclip-build-commit" content="${BUILD_B}" />`);

    await test.step("new build restores the newest saved chat message while every chat read is held", async () => {
      const context = await browser.newContext({ storageState: memberStorage, serviceWorkers: "block" });
      contexts.push(context);
      const { tab, held } = await openOnBuildB(context);
      try {
        await crossDeadline(tab, 16_000);
        await expect.soft(tab.getByText(text, { exact: true }).first()).toBeVisible();
      } finally {
        held.release();
        await context.close();
      }
    });

    await test.step("a saved record with a different shapeVersion is discarded", async () => {
      // Change only the saved record's shape version; the build id in the
      // record still names build A, and build B has its own real stamp.
      const tampered = {
        ...memberStorage,
        origins: memberStorage.origins.map(entry => entry.origin !== origin ? entry : {
          ...entry,
          localStorage: entry.localStorage.map(item => {
            if (!item.name.startsWith("paperclip:query-cache:v1:") || !item.value.includes(text)) return item;
            const record = JSON.parse(item.value) as SavedRecord;
            return { ...item, value: JSON.stringify({ ...record, shapeVersion: (record.shapeVersion ?? 1) + 1 }) };
          }),
        }),
      };
      const context = await browser.newContext({ storageState: tampered, serviceWorkers: "block" });
      contexts.push(context);
      const { tab, held } = await openOnBuildB(context);
      try {
        await crossDeadline(tab, 16_000);
        await expect(tab.getByText(text, { exact: true }).first()).not.toBeVisible();
        await expect.poll(() => saved(tab)).toBe(false);
      } finally {
        held.release();
        await context.close();
      }
    });

    await test.step("a different user's saved record is never shown", async () => {
      const context = await browser.newContext({ storageState: memberStorage, serviceWorkers: "block" });
      contexts.push(context);
      await context.clearCookies();
      await context.addCookies(ownerStorage.cookies);
      const { tab, held } = await openOnBuildB(context);
      try {
        await crossDeadline(tab, 16_000);
        await expect(tab.getByText(text, { exact: true }).first()).not.toBeVisible();
        await expect.poll(() => saved(tab)).toBe(false);
      } finally {
        held.release();
        await context.close();
      }
    });
  } finally {
    for (const context of contexts) await context.close().catch(() => {});
    await stopServer(serverB);
    await stopServer(serverA);
    await proxy.stop();
    await rm(home, { recursive: true, force: true });
  }
});
