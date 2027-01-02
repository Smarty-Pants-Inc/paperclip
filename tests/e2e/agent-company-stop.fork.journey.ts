import { randomUUID } from "node:crypto";
import fs from "node:fs";
import { expect, test, type APIResponse, type Page } from "@playwright/test";
import { createZipArchive } from "../../ui/src/lib/zip";

async function json(response: APIResponse) {
  expect(response.ok(), `${new URL(response.url()).pathname}: ${response.status()}`).toBe(true);
  return response.json();
}

// Real process runs: keep both busy until STOP. Later runs can finish immediately.
const work = `
  const fs = require("node:fs");
  const [folder, name] = process.argv.slice(1);
  const watcher = fs.watch(folder, done);
  function done() { if (fs.existsSync(folder + "/release")) watcher.close(); }
  fs.writeFileSync(folder + "/" + name, "working");
  done();
`;

const header = (page: Page) => page.locator("header.agent-character-header");
const manual = "Paused manually. Stays paused when the company resumes.";
const inherited = "Paused with the company.";
const actions = (page: Page) => header(page).getByRole("button", { name: "Open actions for Robin" });

async function press(page: Page, action: "Pause" | "Resume") {
  await actions(page).click();
  await page.getByRole("button", { name: action, exact: true }).click();
}

for (const phone of [false, true]) {
  test.describe(phone ? "phone" : "desktop", () => {
    const device = {
      viewport: phone ? { width: 390, height: 844 } : { width: 1440, height: 900 },
      isMobile: phone,
      hasTouch: phone,
    };
    test.use(device);

    for (const undo of [false, true]) {
      const title = undo ? "undo a manual pause before resuming the company" : "keep a manual pause until the agent is resumed";
      test(title, async ({ page, request, browser }, info) => {
        const company = await json(await request.post("/api/companies", { data: { name: `Stop test ${randomUUID()}` } }));
        fs.mkdirSync(info.outputDir, { recursive: true });
        const read = async (id: string) => json(await request.get(`/api/agents/${id}`));
        const invoke = (id: string) => request.post(`/api/agents/${id}/heartbeat/invoke`);
        const runStatus = async (id: string) => (await json(await request.get(`/api/heartbeat-runs/${id}`))).status;
        async function start(name: string, reportsTo?: string) {
          const agent = await json(await request.post(`/api/companies/${company.id}/agents`, { data: {
            name, role: reportsTo ? "engineer" : "ceo", reportsTo, adapterType: "process",
            adapterConfig: { command: process.execPath, args: ["-e", work, info.outputDir, name] },
            runtimeConfig: { heartbeat: { enabled: false, wakeOnDemand: true } },
          } }));
          await expect.poll(async () => (await read(agent.id)).status).toBe("idle");
          const run = await json(await invoke(agent.id));
          await expect.poll(() => fs.existsSync(info.outputPath(name))).toBe(true);
          expect(await runStatus(run.id)).toBe("running");
          return { ...agent, runId: run.id };
        }
        async function canWork(id: string) {
          await expect.poll(async () => (await read(id)).status).toBe("idle");
          const run = await json(await invoke(id));
          await expect.poll(() => runStatus(run.id)).toBe("succeeded");
        }
        // Keep the detail mounted in an independent browser context throughout company resume.
        const settings = await browser.newPage(device);
        const preferenceUrl = `/api/companies/${company.id}/workspace-preferences/me`;
        const original = await json(await request.get("/api/workspace-preferences/me"));
        try {
          // Classic has the sidebar agent menu. Restore this board preference in the serial lane.
          if (!undo) await json(await request.put(preferenceUrl, { data: { coordinatorWorkspaceEnabled: false } }));
          const robin = await start("Robin");
          const finch = await start("Finch", robin.id);
          await settings.goto(`/${company.issuePrefix}/company/settings`);
          const stop = settings.getByRole("button", { name: "Emergency STOP", exact: true });
          await stop.click();
          await settings.getByRole("button", { name: "Stop everything now" }).click();
          await expect(settings.getByText(/^Company stopped/)).toBeVisible();
          for (const agent of [robin, finch]) {
            await expect.poll(() => runStatus(agent.runId)).toBe("cancelled");
            await expect.poll(async () => (await read(agent.id)).lifecycleState).toBe("paused");
          }
          fs.writeFileSync(info.outputPath("release"), "");
          const overview = `/${company.issuePrefix}/agents/${robin.urlKey}/overview`;
          const statuses: string[] = [];
          page.on("websocket", ws => ws.on("framereceived", ({ payload }) => {
            if (!payload.toString().includes('"agent.status"')) return;
            const event = JSON.parse(payload.toString());
            if (event.type === "agent.status" && event.payload.agentId === robin.id) statuses.push(event.payload.status);
          }));
          const connected = page.waitForEvent("websocket", ws => new URL(ws.url()).pathname.endsWith("/events/ws"))
            .then(ws => ws.waitForEvent("framereceived"));
          await page.goto(overview);
          await connected;
          const originalPage = await page.evaluateHandle(() => document);
          await expect(header(page)).toContainText(inherited);
          await press(page, "Pause");
          await expect(header(page)).toContainText(manual);
          if (undo) {
            await press(page, "Resume");
            await expect(header(page)).toContainText(inherited);
            expect((await read(robin.id)).lifecycleHolds).toEqual(["company_paused"]);
          }
          const note = undo ? inherited : manual;
          await expect(header(page).getByText(note)).toBeVisible();
          await page.screenshot({ path: info.outputPath("before.png") });

          const resume = settings.getByRole("button", { name: "Resume company" });
          await expect(resume).toBeEnabled();
          const menu = page.getByRole("menu");
          if (!undo) {
            if (phone) await page.getByRole("button", { name: /^Open sidebar/ }).click();
            const sidebar = page.locator("aside nav");
            if (!phone) await sidebar.getByRole("link", { name: "Robin" }).hover();
            await sidebar.getByRole("button", { name: "Open actions for Robin" }).click();
            await expect(menu).toContainText(manual);
            await page.screenshot({ path: info.outputPath("menu-before.png") });
          }
          statuses.length = 0;
          await resume.click();
          await expect(stop).toBeVisible();
          await expect.poll(async () => (await read(robin.id)).lifecycleHolds).toEqual(undo ? [] : ["manual"]);
          await expect.poll(async () => (await read(finch.id)).status).toBe("idle");
          await expect.soft(header(page)).not.toContainText(/with the company|when the company resumes/);
          if (!undo) {
            await expect.soft(menu).not.toContainText(manual);
            await expect(menu.getByRole("menuitem", { name: "Resume agent" })).toBeEnabled();
            await page.screenshot({ path: info.outputPath("menu-after.png") });
            await page.keyboard.press("Escape");
            if (phone) {
              // Tap the exposed part of the backdrop, not its center under the drawer.
              await page.getByRole("button", { name: "Close sidebar" }).tap({ position: { x: device.viewport.width - 16, y: 80 } });
            }
          }
          await expect(actions(page)).toBeEnabled();
          expect(await originalPage.evaluate(original => original === document)).toBe(true);
          await page.screenshot({ path: info.outputPath("after.png") });
          await canWork(finch.id);
          if (!undo) {
            // An unrelated refresh can hide a missing notification.
            expect.soft(statuses).toContain("paused");
            expect((await read(robin.id)).status).toBe("paused");
            expect((await invoke(robin.id)).status()).toBe(409);
            await press(page, "Resume");
          }
          await canWork(robin.id);
          await actions(page).click();
          await expect(page.getByRole("button", { name: "Pause", exact: true })).toBeEnabled();
          await page.screenshot({ path: info.outputPath("final.png") });
        } finally {
          fs.writeFileSync(info.outputPath("release"), "");
          await settings.close();
          if (!undo) await json(await request.put(preferenceUrl, {
            data: { coordinatorWorkspaceEnabled: original.coordinatorWorkspaceEnabled },
          }));
        }
      });
    }
  });
}

// Whatever stops the company, no page offers a resume or tells a person to resume,
// also a page that was open before. No agent here is ever started.
for (const phone of [false, true]) {
  test.describe(phone ? "company stopped, phone" : "company stopped, desktop", () => {
    const device = {
      viewport: phone ? { width: 390, height: 844 } : { width: 1440, height: 900 },
      isMobile: phone,
      hasTouch: phone,
    };
    test.use(device);
    test("pages open through a stop by the budget offer no resume, and offer it again after the start", async ({ page, request }, info) => {
      test.setTimeout(180_000);
      const experimental = await json(await request.get("/api/instance/settings/experimental"));
      const company = await json(await request.post("/api/companies", { data: { name: `Budget stop ${randomUUID()}` } }));
      const base = `/api/companies/${company.id}`;
      try {
        await json(await request.patch("/api/instance/settings/experimental", { data: { enableSummaries: true, enableBuiltInAgents: true } }));
        const hire = async (name: string) => json(await request.post(`${base}/agents`, { data: {
          name, role: "engineer", adapterType: "process", adapterConfig: { command: "/usr/bin/false" },
          runtimeConfig: { heartbeat: { enabled: false, wakeOnDemand: false } },
        } }));
        const robin = await hire("Robin");
        const finch = await hire("Finch");
        const project = await json(await request.post(`${base}/projects`, { data: { name: "Reports" } }));
        const summarizer = await json(await request.post(`${base}/built-in-agents/summarizer/provision`, { data: {
          adapterType: "process", adapterConfig: { command: "/usr/bin/false" },
        } }));
        await json(await request.post(`/api/agents/${robin.id}/pause`));
        await json(await request.post(`/api/agents/${summarizer.agentId}/pause`));
        await json(await request.post(`${base}/cost-events`, { data: {
          agentId: robin.id, provider: "anthropic", model: "made-up", costCents: 500,
          inputTokens: 1, outputTokens: 1, occurredAt: new Date().toISOString(),
        } }));
        const holds = async (id: string) => (await json(await request.get(`/api/agents/${id}`))).lifecycleHolds;
        const companyNow = async () => (await json(await request.get(base))).status;

        // Every page is open before the stop, and none is loaded anew.
        const open = async (path: string) => {
          const opened = await page.context().newPage();
          const connected = opened.waitForEvent("websocket", ws => new URL(ws.url()).pathname.endsWith("/events/ws"))
            .then(ws => ws.waitForEvent("framereceived"));
          await opened.goto(`/${company.issuePrefix}/${path}`);
          await connected;
          return opened;
        };
        const dashboard = await open("dashboard");
        const reports = await open(`projects/${project.id}`);
        const agentPage = await open(`agents/${robin.id}/overview`);
        const resume = (on: Page) => on.getByRole("button", { name: "Resume agent", exact: true });
        const summary = reports.getByRole("note").filter({ hasText: "Summarizer is paused" });
        const allPaused = dashboard.getByRole("note").filter({ hasText: "All agents in this organization are paused" });
        await expect(resume(summary)).toBeVisible();
        await expect(header(agentPage)).toBeVisible();
        await expect(header(agentPage)).not.toContainText(manual);

        // What the Budgets page sends: a limit below what is already spent.
        await json(await request.post(`${base}/budgets/policies`, { data: { scopeType: "company", scopeId: company.id, amount: 100 } }));
        await expect.poll(companyNow).toBe("paused");
        await expect.poll(() => holds(robin.id)).toEqual(["manual", "company_paused"]);

        await reports.bringToFront();
        await expect(summary).toBeVisible();
        await expect(resume(summary)).toHaveCount(0);
        await reports.screenshot({ path: info.outputPath("budget-summary-stopped.png") });
        await dashboard.bringToFront();
        await expect(allPaused).toBeVisible();
        await expect(dashboard.getByText("Resume at least one agent")).toHaveCount(0);
        await dashboard.screenshot({ path: info.outputPath("budget-dashboard-stopped.png") });
        // "Resume" stays on the agent's page: the sentence has to say what holds.
        await agentPage.bringToFront();
        await expect(header(agentPage)).toContainText(manual);
        await agentPage.screenshot({ path: info.outputPath("budget-agent-stopped.png") });
        expect(await holds(robin.id)).toEqual(["manual", "company_paused"]);

        const overview = await json(await request.get(`${base}/budgets/overview`));
        const incident = overview.activeIncidents.find((item: { scopeType: string; thresholdType: string }) =>
          item.scopeType === "company" && item.thresholdType === "hard");
        await json(await request.post(`${base}/budget-incidents/${incident.id}/resolve`, {
          data: { action: "raise_budget_and_resume", amount: 100_000 },
        }));
        await expect.poll(() => holds(robin.id)).toEqual(["manual"]);
        await expect.poll(() => holds(finch.id)).toEqual([]);

        await reports.bringToFront();
        await expect(resume(summary)).toBeVisible();
        await dashboard.bringToFront();
        await expect(allPaused).toHaveCount(0);
        await agentPage.bringToFront();
        await expect(header(agentPage)).not.toContainText(manual);
      } finally {
        await request.patch("/api/instance/settings/experimental", { data: {
          enableSummaries: experimental.enableSummaries, enableBuiltInAgents: experimental.enableBuiltInAgents,
        } });
        await request.patch(base, { data: { status: "archived" }, timeout: 5_000 }).catch(() => {});
      }
    });

    test("imports, the dashboard, the activity list and a new task say nothing about resuming while stopped", async ({ page, request }, info) => {
      test.setTimeout(180_000);
      const experimental = await json(await request.get("/api/instance/settings/experimental"));
      const source = await json(await request.post("/api/companies", { data: { name: `Import source ${randomUUID()}` } }));
      const company = await json(await request.post("/api/companies", { data: { name: `Import while stopped ${randomUUID()}` } }));
      const base = `/api/companies/${company.id}`;
      try {
        await json(await request.patch("/api/instance/settings/experimental", { data: { enableConferenceRoomChat: true } }));
        await json(await request.post(`/api/companies/${source.id}/agents`, { data: {
          name: "Wren", role: "engineer", adapterType: "process", adapterConfig: { command: "/usr/bin/false" },
          runtimeConfig: { heartbeat: { enabled: false, wakeOnDemand: false } },
        } }));
        const exported = await json(await request.post(`/api/companies/${source.id}/export`, {
          data: { include: { company: true, agents: true } },
        }));
        fs.mkdirSync(info.outputDir, { recursive: true });
        const zip = info.outputPath("package.zip");
        fs.writeFileSync(zip, createZipArchive(exported.files, exported.rootPath));
        await json(await request.post(`${base}/emergency-stop`, { data: { reason: "a test" } }));

        await page.goto(`/${company.issuePrefix}/company/import`);
        await page.getByRole("button", { name: /zip|local/i }).first().click();
        await page.locator('input[type="file"]').setInputFiles(zip);
        await page.locator("select").filter({ has: page.locator('option[value="existing"]') }).selectOption("existing");
        await page.getByRole("button", { name: "Preview import" }).click();
        await page.getByRole("button", { name: /^Import \d+ files?$/ }).click();
        await expect(page.getByRole("heading", { name: "Import complete" })).toBeVisible({ timeout: 60_000 });
        const imported = page.locator("label").filter({ hasText: "Wren" }).getByRole("checkbox");
        const activate = page.getByRole("button", { name: /^Activate selected/ });
        await expect(imported).toBeDisabled();
        await expect(imported).not.toBeChecked();
        await expect(activate).toHaveText("Activate selected (0)");
        await expect(activate).toBeDisabled();
        await expect(page.getByText("offer the same resume actions")).toHaveCount(0);
        await activate.scrollIntoViewIfNeeded();
        await page.screenshot({ path: info.outputPath("import-stopped.png") });

        const dashboard = await page.context().newPage();
        await dashboard.goto(`/${company.issuePrefix}/dashboard`);
        const banner = dashboard.getByRole("note").filter({ hasText: "imported agent" });
        await expect(banner).toContainText("arrive paused as a safety default.");
        await expect(banner).not.toContainText("Resume");
        await dashboard.screenshot({ path: info.outputPath("dashboard-stopped.png") });

        const room = await page.context().newPage();
        await room.goto(`/${company.issuePrefix}/board-chat`);
        if (phone) await room.getByRole("button", { name: "Open agent feed" }).click();
        // The list says it only when it has nothing to show, and nothing here is done.
        await room.getByRole("button", { name: "filter by" }).filter({ visible: true }).click();
        await room.getByRole("menuitemradio", { name: "Done" }).click();
        await expect(room.getByText("All agents are paused.", { exact: true }).filter({ visible: true })).toBeVisible();
        await room.screenshot({ path: info.outputPath("activity-stopped.png") });

        const wren = (await json(await request.get(`${base}/agents`))).find((agent: { name: string }) => agent.name === "Wren");
        const newTask = await page.context().newPage();
        const hint = newTask.getByTestId("new-issue-paused-assignee-note");
        const openNewTask = async () => {
          await newTask.goto(`/${company.issuePrefix}/agents/${wren.id}`);
          await header(newTask).getByRole("button", { name: "New task" }).click();
          await expect(hint).toContainText("until it is resumed");
        };
        await openNewTask();
        await expect(hint).not.toContainText("You can resume it");
        await newTask.screenshot({ path: info.outputPath("new-task-stopped.png") });

        await json(await request.post(`${base}/emergency-resume`, { data: { reason: "a test" } }));
        // The two pages that stayed open offer it again.
        await page.bringToFront();
        await expect(imported).toBeEnabled();
        await expect(imported).toBeChecked();
        await expect(activate).toHaveText("Activate selected (1)");
        await dashboard.bringToFront();
        await expect(banner).toContainText("Resume them so assigned tasks can start.");
        await expect(banner.getByRole("button", { name: "Resume all" })).toBeEnabled();
        await openNewTask();
        await expect(hint).toContainText("You can resume it from the task page after creating the task.");
      } finally {
        await request.patch("/api/instance/settings/experimental", {
          data: { enableConferenceRoomChat: experimental.enableConferenceRoomChat },
        });
        for (const id of [company.id, source.id]) {
          await request.patch(`/api/companies/${id}`, { data: { status: "archived" }, timeout: 5_000 }).catch(() => {});
        }
      }
    });
  });
}
