import { createServer } from "node:http";
import { randomUUID } from "node:crypto";
import { expect, test, type APIRequestContext, type APIResponse, type Page } from "@playwright/test";
import { listenOnFetchAllowedPort } from "./fetch-allowed-port";

// Ours. A person replaces the key of a connected app on the app's page. The new key is tried before it is stored: a wrong one leaves
// everything as it was, and an agent that uses the app meanwhile goes on with the old one, however long the app takes.
test.setTimeout(120_000);

const TOOL = "list_kites";

async function json(response: APIResponse) {
  expect(response.ok(), `${response.status()}: ${await response.text()}`).toBe(true);
  return response.json();
}

/** An app of one tool that knows two made-up keys, notes which one it was called with, and can take its time over the new one. */
async function kites() {
  const keys = { old: randomUUID(), new: randomUUID() };
  const calls: string[] = [];
  let asked = 0, slow: Promise<void> | null = null, listed: (() => Promise<void>) | null = null;
  const server = createServer(async (req, res) => {
    const name = (Object.keys(keys) as Array<keyof typeof keys>).find(key => req.headers.authorization === `Bearer ${keys[key]}`);
    if (!name) return void res.writeHead(403).end();
    if (req.method !== "POST") return void res.writeHead(405).end();
    if (name === "new") asked += 1;
    if (name === "new" && slow) await slow;
    let body = "";
    for await (const chunk of req) body += chunk;
    const { id, method, params } = JSON.parse(body || "{}");
    if (id == null) return void res.writeHead(202).end();
    if (method === "tools/call") calls.push(name);
    if (method === "tools/list" && name === "new") await listed?.();
    const result = method === "initialize" ? { protocolVersion: params.protocolVersion, capabilities: { tools: {} }, serverInfo: { name: "Kites", version: "1" } }
      : method === "tools/call" ? { content: [{ type: "text", text: "two kites" }] }
      : { tools: [{ name: TOOL, title: "List kites", description: "Read-only list of kites.", inputSchema: { type: "object", properties: {} }, annotations: { readOnlyHint: true } }] };
    res.writeHead(200, { "Content-Type": "application/json" }).end(JSON.stringify({ jsonrpc: "2.0", id, result }));
  });
  const port = await listenOnFetchAllowedPort(server);
  return {
    keys, calls, link: `http://127.0.0.1:${port}/mcp`, asked: () => asked, removed: false,
    /** Runs before the app answers the new key with its list of actions. */
    whenListed: (run: () => Promise<void>) => { listed = run; },
    hold: () => { let answer!: () => void; slow = new Promise<void>(resolve => { answer = resolve; }); return () => { slow = null; answer(); }; },
    close: () => new Promise<void>(resolve => { server.closeAllConnections(); server.close(() => resolve()); }),
  };
}

async function connected(request: APIRequestContext, app: Awaited<ReturnType<typeof kites>>) {
  const company = await json(await request.post("/api/companies", { data: { name: `Kites ${Date.now()}` } }));
  const agent = await json(await request.post(`/api/companies/${company.id}/agents`, { data: { name: "Ada", adapterType: "process", adapterConfig: { command: "true" } } }));
  const apps = `/api/companies/${company.id}/tools/apps`;
  const setup = await json(await request.post(`${apps}/connect`, { data: { name: "Kites", link: app.link, authMode: "bearer", credentialValues: { "credentials.authorization": app.keys.old } } }));
  await json(await request.post(`${apps}/${setup.connectionId}/finish`, { data: { access: "all_agents", enabledCatalogEntryIds: setup.catalog.map((entry: { id: string }) => entry.id) } }));
  const connection = async () => (await json(await request.get(`/api/companies/${company.id}/tools/connections`))).connections.find((row: { id: string }) => row.id === setup.connectionId);
  const stored = async () => (await json(await request.get(`/api/companies/${company.id}/secrets`)) as Array<{ key: string; latestVersion: number }>)
    .filter(secret => secret.key.startsWith("tool_app.")).map(secret => secret.latestVersion);
  /** What an agent gets when it calls the app now, and the key the app saw. */
  const agentCalls = async () => {
    app.calls.length = 0;
    const answer = await request.post(`/api/tool-connections/${setup.connectionId}/test-calls`, { data: { agentId: agent.id, toolName: TOOL, parameters: {} } });
    const text = await answer.text();
    return { answered: answer.ok() && text.includes("two kites"), key: app.calls.at(-1) ?? null };
  };
  /** What the Permissions page sends when a person turns every action of the app off. */
  const turnOff = async () => json(await request.post(`${apps}/${setup.connectionId}/finish`, { data: { access: "all_agents", enabledCatalogEntryIds: [] } }));
  /** How many of the app's actions are saved as on, read as the Permissions page reads it. */
  const actionsOn = async () => (await json(await request.get(`/api/tool-connections/${setup.connectionId}/profile-configuration`)) as { profiles: Array<{ entries: unknown[] }> })
    .profiles.flatMap(profile => profile.entries).length;
  return { company, connectionId: setup.connectionId as string, connection, stored, agentCalls, turnOff, actionsOn };
}

async function enterKey(page: Page, prefix: string, connectionId: string, key: string) {
  await page.goto(`/${prefix}/apps/${connectionId}/permissions`);
  await page.getByRole("link", { name: "Change sign-in method" }).first().click();
  // The page opens on the way this app signs in today: a key.
  await expect(page.getByRole("radio", { name: /Key or token/ })).toBeChecked({ timeout: 30_000 });
  await page.getByRole("textbox", { name: "Key or token" }).fill(key);
  await page.getByRole("button", { name: "Check link" }).click();
}

const record = (step: string, seen: unknown) => console.log("connection-key-change", JSON.stringify({ step, seen }));

for (const [device, viewport] of Object.entries({ desktop: { width: 1280, height: 900 }, phone: { width: 390, height: 844 } })) test(`a wrong key leaves a connected app as it was, and an agent goes on using it (${device})`, async ({ page, request }) => {
  await page.setViewportSize(viewport);
  const app = await kites();
  try {
    const f = await connected(request, app);
    expect(await f.agentCalls()).toEqual({ answered: true, key: "old" });
    await enterKey(page, f.company.issuePrefix, f.connectionId, randomUUID());
    await expect(page.getByRole("button", { name: "Check link" })).toBeEnabled({ timeout: 30_000 });
    const { status, enabled } = await f.connection();
    const seen = { status, enabled, versions: await f.stored(), agent: await f.agentCalls() };
    record("wrong key", seen);
    await page.screenshot({ path: test.info().outputPath(`wrong-key-${device}.png`) });
    expect.soft(seen).toEqual({ status: "active", enabled: true, versions: [1], agent: { answered: true, key: "old" } });
    await expect(page.getByText("The app didn't accept this key")).toBeVisible();
    await expect(page.getByText("the old key stays in use", { exact: false })).toBeVisible();
  } finally { await app.close(); }
});

test("a new key replaces the old one, and an agent does not wait while the app takes its time over it", async ({ page, request }) => {
  const app = await kites();
  try {
    const f = await connected(request, app);
    const answer = app.hold();
    try {
      await enterKey(page, f.company.issuePrefix, f.connectionId, app.keys.new);
      await expect.poll(app.asked, { message: "the app has the new key in its hands", timeout: 20_000 }).toBeGreaterThan(0);
      const started = performance.now();
      const { status, enabled } = await f.connection();
      const meanwhile = { status, enabled, versions: await f.stored(), agent: await f.agentCalls() };
      record("while the app takes its time", { ...meanwhile, ms: Math.round(performance.now() - started) });
      expect.soft(meanwhile).toEqual({ status: "active", enabled: true, versions: [1], agent: { answered: true, key: "old" } });
    } finally { answer(); }
    await expect(page.getByRole("button", { name: /Check link|Checking/ })).toHaveCount(0, { timeout: 30_000 });
    const { status, enabled } = await f.connection();
    const after = { status, enabled, versions: await f.stored(), agent: await f.agentCalls() };
    record("after the app accepted it", after);
    await page.screenshot({ path: test.info().outputPath("new-key.png") });
    expect(after).toEqual({ status: "active", enabled: true, versions: [2], agent: { answered: true, key: "new" } });
  } finally { await app.close(); }
});

test("what a person turned off in another tab stays off when the setup ends after a new key", async ({ page, request }) => {
  const app = await kites();
  try {
    const f = await connected(request, app);
    expect(await f.actionsOn()).toBe(1);
    // The setup's last step is on its way; just before it arrives, the other tab saves "off".
    let lastStep: unknown;
    await page.route(url => url.pathname.endsWith(`/tools/apps/${f.connectionId}/finish`), async route => {
      await f.turnOff();
      lastStep = route.request().postDataJSON();
      await route.continue();
    });
    const answered = page.waitForResponse(response => new URL(response.url()).pathname.endsWith(`/tools/apps/${f.connectionId}/finish`), { timeout: 60_000 });
    await enterKey(page, f.company.issuePrefix, f.connectionId, app.keys.new);
    await (await answered).finished();
    expect(lastStep, "the setup's last step was sent").toBeTruthy();
    await expect(page.getByRole("button", { name: /Check link|Checking/ })).toHaveCount(0, { timeout: 30_000 });
    const { status, enabled } = await f.connection();
    const seen = { status, enabled, versions: await f.stored(), actionsOn: await f.actionsOn() };
    record("turned off meanwhile", seen);
    expect(seen).toEqual({ status: "active", enabled: true, versions: [2], actionsOn: 0 });
  } finally { await app.close(); }
});

for (const [device, viewport] of Object.entries({ desktop: { width: 1280, height: 900 }, phone: { width: 390, height: 844 } })) test(`access that somebody removes while the app lists its actions stays removed (${device})`, async ({ page, request }) => {
  await page.setViewportSize(viewport);
  const app = await kites();
  try {
    const f = await connected(request, app);
    const { profiles } = await json(await request.get(`/api/tool-connections/${f.connectionId}/profile-configuration`)) as { profiles: Array<{ id: string }> };
    expect(profiles).toHaveLength(1);
    // The key is stored already, and the app is asked for its actions once more: that is when the other tab removes the access.
    app.whenListed(async () => {
      if ((await f.stored())[0] !== 2 || app.removed) return;
      app.removed = true;
      await json(await request.delete(`/api/tool-profiles/${profiles[0]!.id}`, { data: { force: true } }));
    });
    const answered = page.waitForResponse(response => new URL(response.url()).pathname.endsWith(`/tools/apps/${f.connectionId}/finish`), { timeout: 60_000 });
    await enterKey(page, f.company.issuePrefix, f.connectionId, app.keys.new);
    const lastStep = (await answered).status();
    await expect(page.getByText("The new key is in use.", { exact: false }).first()).toBeVisible();
    await page.screenshot({ path: test.info().outputPath(`access-removed-${device}.png`), animations: "disabled" });
    const { status, enabled } = await f.connection();
    const seen = { removed: app.removed, lastStep, status, enabled, versions: await f.stored(), actionsOn: await f.actionsOn() };
    record("access removed meanwhile", seen);
    expect(seen).toEqual({ removed: true, lastStep: 409, status: "active", enabled: true, versions: [2], actionsOn: 0 });
  } finally { await app.close(); }
});
