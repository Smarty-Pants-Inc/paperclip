import { randomUUID } from "node:crypto";
import fs from "node:fs";
import { createServer } from "node:http";
import { expect, test, type APIResponse, type Locator, type Page } from "@playwright/test";
import { listenOnFetchAllowedPort } from "./fetch-allowed-port";

// A person takes an app's access away: its access rules are archived or deleted. From then on the server refuses an agent
// at work the app, and the app's pages show every action as off and say why. One press gives back that one action.
// The app is a small server of this test; the agent is a process that works until the test lets it go.

async function json(answer: APIResponse | Promise<APIResponse>) {
  const response = await answer;
  expect(response.ok(), `${new URL(response.url()).pathname}: ${response.status()}`).toBe(true);
  return response.status() === 204 ? null : response.json();
}

async function startNotes() {
  const calls: string[] = [];
  const tools = [["note_read", "Read a note", true], ["note_write", "Write a note", false]]
    .map(([name, title, readOnlyHint]) => ({ name, title, annotations: { readOnlyHint }, inputSchema: { type: "object", properties: {} } }));
  const server = createServer(async (req, res) => {
    let raw = "";
    for await (const chunk of req) raw += chunk;
    const message = raw ? JSON.parse(raw) : {};
    if (message.method === "tools/call") calls.push(message.params.name);
    const result = message.method === "initialize" ? { protocolVersion: "2025-06-18", capabilities: { tools: {} }, serverInfo: { name: "notes", version: "1" } }
      : message.method === "tools/list" ? { tools }
      : message.method === "tools/call" ? { content: [{ type: "text", text: "Made-up note." }] } : {};
    res.writeHead(message.id === undefined ? 202 : 200, { "content-type": "application/json" });
    res.end(message.id === undefined ? "" : JSON.stringify({ jsonrpc: "2.0", id: message.id, result }));
  });
  const port = await listenOnFetchAllowedPort(server);
  return { url: `http://127.0.0.1:${port}/mcp`, calls, close: () => { server.closeAllConnections(); server.close(); } };
}

const WORK = `const fs = require("node:fs"), [folder] = process.argv.slice(1);
const watcher = fs.watch(folder, done);
function done() { if (fs.existsSync(folder + "/release")) watcher.close(); }
done();`;
const NOTE = { archived: "Access was taken away here", deleted: "This app has no access rules" };

for (const phone of [false, true]) test.describe(phone ? "phone" : "computer", () => {
  test.use(phone ? { viewport: { width: 390, height: 844 }, isMobile: true, hasTouch: true } : { viewport: { width: 1280, height: 900 } });

  for (const how of ["archived", "deleted"] as const) test(`access rules ${how}: the server refuses the agent, and the pages say so`, async ({ page, request }, info) => {
    fs.mkdirSync(info.outputDir, { recursive: true });
    const notes = await startNotes();
    try {
      const company = await json(request.post("/api/companies", { data: { name: `Notes ${randomUUID().slice(0, 8)}` } }));
      const agent = await json(request.post(`/api/companies/${company.id}/agents`, { data: { name: "Robin", role: "ceo", adapterType: "process",
        adapterConfig: { command: process.execPath, args: ["-e", WORK, info.outputDir] }, runtimeConfig: { heartbeat: { enabled: false, wakeOnDemand: true } } } }));
      await expect.poll(async () => (await json(request.get(`/api/agents/${agent.id}`))).status).toBe("idle");
      const task = await json(request.post(`/api/companies/${company.id}/issues`, { data: { title: "Read the notes", status: "todo", assigneeAgentId: agent.id } }));
      const run = async () => (await json(request.get(`/api/companies/${company.id}/heartbeat-runs`))).find((row: any) => row.status === "running");
      await expect.poll(run).toBeTruthy();
      const runId = (await run()).id;

      const { connectionId, catalog } = await json(request.post(`/api/companies/${company.id}/tools/apps/connect`, { data: { link: notes.url, name: "Notes" } }));
      const id = (name: string) => catalog.find((entry: any) => entry.toolName === name).id as string;
      await json(request.post(`/api/companies/${company.id}/tools/apps/${connectionId}/finish`, {
        data: { enabledCatalogEntryIds: [id("note_read"), id("note_write")], askFirstCatalogEntryIds: [], access: "all_agents" } }));
      const { applicationId } = await json(request.get(`/api/tool-connections/${connectionId}`));
      const rules = async () => (await json(request.get(`/api/tool-connections/${connectionId}/profile-configuration`))).profiles
        .find((profile: any) => profile.profileKey === `app:${connectionId}`);

      const names: Record<string, string> = {};
      // Each call asks for another page: the same change asked for twice in a turn gets the first answer again, without the app.
      let asked = 1;
      /** The agent at work asks for an action, as its own program does. Was it on his list, and did the app hear of it? */
      const asks = async (action: string) => {
        const { token } = await json(request.post("/api/tool-gateway/sessions", { data: { companyId: company.id, agentId: agent.id, runId, issueId: task.id } }));
        const headers = { "x-paperclip-tool-gateway-token": token };
        const listed = await json(request.get("/api/tool-gateway/tools", { headers }));
        const offered = (Array.isArray(listed) ? listed : listed.tools).find((tool: any) => tool.upstreamToolName === action);
        if (offered) names[action] = offered.name;
        const before = notes.calls.length;
        const answer = await request.post("/api/tool-gateway/tools/call", { headers, data: { tool: names[action], parameters: { page: asked++ } } });
        return { offered: Boolean(offered), refused: answer.status() >= 400, heard: notes.calls.slice(before) };
      };
      const gets = (action: string) => ({ offered: true, refused: false, heard: [action] });
      const nothing = { offered: false, refused: true, heard: [] };

      const at = (to: string) => `/${company.issuePrefix}/apps/${to}`;
      const choice = (action: string, name: string): Locator => page.locator(`[data-action-id="${id(action)}"]`).getByRole("radio", { name: new RegExp(`: ${name}$`) });
      const note = (on: Page = page) => on.getByText(NOTE[how]);

      await page.goto(at(`${connectionId}/permissions`));
      for (const action of ["note_read", "note_write"]) {
        await expect(choice(action, "Allowed")).toBeChecked();
        expect(await asks(action)).toEqual(gets(action));
      }
      await expect(note()).toHaveCount(0);

      const { id: rulesId } = await rules();
      if (how === "archived") await json(request.patch(`/api/tool-profiles/${rulesId}`, { data: { status: "archived" } }));
      else await json(request.delete(`/api/tool-profiles/${rulesId}`, { data: { force: true } }));

      for (const action of ["note_read", "note_write"]) expect(await asks(action)).toEqual(nothing);
      await page.reload();
      await expect(note()).toBeVisible();
      for (const action of ["note_read", "note_write"]) await expect(choice(action, "Off")).toBeChecked();
      await page.screenshot({ path: info.outputPath("app.png") });
      await page.goto(at(`plugin/${encodeURIComponent(`application:${applicationId}`)}`));
      await expect(note()).toBeVisible();
      for (const group of ["reads", "writes"]) await expect(page.getByRole("button", { name: `All ${group}: Off` })).toBeVisible();
      await page.screenshot({ path: info.outputPath("plugin.png") });
      await page.goto(at(`${connectionId}/permissions`));
      await choice("note_read", "Allowed").click();
      await expect.poll(async () => (await rules())?.status).toBe("active");
      await expect(note()).toHaveCount(0);
      await expect(choice("note_read", "Allowed")).toBeChecked();
      await expect(choice("note_write", "Off")).toBeChecked();
      expect(await asks("note_read")).toEqual(gets("note_read"));
      expect(await asks("note_write")).toEqual(nothing);
    } finally {
      fs.writeFileSync(info.outputPath("release"), "");
      notes.close();
    }
  });
});
