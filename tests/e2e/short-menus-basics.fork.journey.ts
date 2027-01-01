import { randomUUID } from "node:crypto";
import path from "node:path";
import { expect, test, type APIRequestContext, type Locator, type Page } from "@playwright/test";
import { claimServer, firstPerson, restartableApp } from "./short-menus-server";

// Throwaway authenticated server, one signed-in person, a fresh company per
// journey. Never record request bodies, cookies or webhook setup material.
const person = { email: firstPerson.email, password: firstPerson.password };
function api(request: APIRequestContext, origin: string) {
  return async (route: string, method = "GET", data?: object) => {
    const response = await request.fetch(`${origin}/api/${route}`, { headers: { Origin: origin }, method, data });
    expect(response.ok(), `${method} ${route}: ${response.status()}`).toBe(true);
    return response.json();
  };
}

test.beforeAll(async ({ request, baseURL }) => {
  const call = api(request, baseURL!);
  await claimServer(request, baseURL!);
  await call("instance/settings/experimental", "PATCH", { enableAgentChat: true, enableClassicTaskInterface: false });
});

async function setup(page: Page, origin: string) {
  const call = api(page.request, origin);
  await call("auth/sign-in/email", "POST", person);
  const company = await call("companies", "POST", { name: `Menu studio ${randomUUID()}` });
  const scope = `companies/${company.id}`;
  await call(`${scope}/workspace-preferences/me`, "PUT", { coordinatorWorkspaceEnabled: true });
  const agent = await call(`${scope}/agents`, "POST", {
    name: "Alex", adapterType: "process",
    adapterConfig: { command: process.execPath, args: [path.resolve("tests/e2e/fixtures/agent-chat.mjs")], graceSec: 1 },
    runtimeConfig: { heartbeat: { enabled: false, wakeOnDemand: true } },
  });
  const routine = await call(`${scope}/routines`, "POST", { title: "Weekly update", assigneeAgentId: agent.id });
  const root = `${origin}/${company.issuePrefix}`;
  const settings = `${root}/company/settings/instance`;
  return { call, root, scope, agent, routine, settings, edit: `${root}/routines/${routine.id}?edit=1` };
}

const classic = (page: Page) => page.getByRole("switch", { name: "Enable classic workspace", exact: true });
const legacy = (page: Page) => page.getByRole("switch", { name: "Legacy UI", exact: true });
const editor = (page: Page) => page.getByRole("dialog", { name: "Edit routine" });
const add = (page: Page) => editor(page).getByRole("button", { name: "Add webhook" });
const shell = (page: Page) => page.locator(".paperclip-app-shell");

async function chooseLook(page: Page, settings: string, useClassic: boolean) {
  await page.goto(`${settings}/experimental`);
  await expect(legacy(page)).toBeChecked();
  await expect(classic(page)).toBeEnabled();
  if ((await classic(page).isChecked()) !== useClassic) await classic(page).click();
  await expect(classic(page)).toBeChecked({ checked: useClassic });
  await Promise.all([page.waitForEvent("domcontentloaded"), legacy(page).click()]);
  await expect(legacy(page)).not.toBeChecked();
  await expect(page.locator("html")).toHaveAttribute("data-ui-refresh", "");
}

type Data = Awaited<ReturnType<typeof setup>>;
type App = Awaited<ReturnType<typeof restartableApp>>;

// Warm the saved session and health from a real visit. For the late case only,
// hold the browser's next request (not its response) through the restart.
async function restartWithDrafts(page: Page, data: Data, late: boolean, app: App) {
  const profile = await page.context().newPage();
  const pages = [page, profile];
  const paths = [data.edit, `${data.settings}/profile`];
  const inputs = [editor(page).getByLabel("Title", { exact: true }), profile.getByLabel("Display name")];
  const drafts = ["Weekly update with changes", `Jo ${late ? "Dale" : "Grove"}`];
  let release!: () => void;
  const barrier = new Promise<void>((resolve) => { release = resolve; });
  const loads = [0, 0];
  for (const [i, tab] of pages.entries()) {
    if (late) {
      await tab.goto(paths[i]);
      await expect(inputs[i]).toBeVisible();
      await tab.goto(`${new URL(paths[i]).origin}/favicon.svg`); // pagehide flushes the cache
      await tab.route("**/api/health", async route => { await barrier; await route.continue(); });
    }
    const health = late ? tab.waitForRequest("**/api/health") : tab.waitForResponse("**/api/health");
    const session = tab.waitForResponse(r => r.url().includes("/api/auth/get-session") && r.ok());
    tab.on("request", r => { if (r.isNavigationRequest() && r.frame() === tab.mainFrame()) loads[i]++; });
    await tab.goto(paths[i], { waitUntil: "domcontentloaded" });
    await Promise.all([health, session]);
    await expect(inputs[i]).toBeVisible();
    if (late) await expect(shell(tab)).toHaveClass(/coordinator-workspace/);
    else await expect(shell(tab)).not.toHaveClass(/coordinator-workspace/);
    await inputs[i].fill(drafts[i]);
    await expect(inputs[i]).toHaveValue(drafts[i]);
  }
  await expect(add(page)).toBeVisible();
  for (const [i, field] of inputs.entries()) await expect(field).toHaveValue(drafts[i]);
  console.log(`Before restart: ${late ? "first health held" : "Classic workspace"}, Edit and profile drafts present`, loads);
  await test.step("Restart the same origin and save both drafts", async () => {
    const replies = pages.map(tab => tab.waitForResponse(async r => r.url().endsWith("/api/health") && r.ok()
      && (await r.json().catch(() => null))?.hiddenSettings?.includes("navigation.advanced"), { timeout: 60_000 }));
    try { await app.start(true); } finally { release(); }
    await Promise.all(replies);
    // Give both pages the new answer, including a render after its delivery.
    for (const tab of pages) {
      await tab.bringToFront();
      await tab.evaluate(() => new Promise<void>(done => requestAnimationFrame(() => requestAnimationFrame(() => done()))));
    }
    const kept = await Promise.all(inputs.map(async (field, i) => (await field.isVisible()) && (await field.inputValue()) === drafts[i]));
    console.log("After hidden health: kept [Edit, profile]", kept, "document requests", loads);
    expect({ kept, loads }).toEqual({ kept: [true, true], loads: [1, 1] });
    await expect(add(page)).toBeVisible();
    await editor(page).getByRole("button", { name: "Save changes" }).click();
    await expect(editor(page)).toHaveCount(0);
    await expect.poll(async () => (await data.call(`routines/${data.routine.id}`)).title).toBe(drafts[0]);
    await profile.getByRole("button", { name: "Save profile" }).click();
    await expect.poll(async () => (await data.call("auth/profile")).name).toBe(drafts[1]);
    console.log("Both saved and read back; document requests", loads);
    expect(loads).toEqual([1, 1]);
    await profile.close();
  });
}

async function checkNextLoad(page: Page, data: Data, app: App) {
  let requests = 0;
  page.on("request", r => { if (r.isNavigationRequest() && r.frame() === page.mainFrame()) requests++; });
  await watchPaints(page);
  await page.goto(`${data.settings}/experimental`);
  await expect(page.getByText("Combined Inbox + Task List", { exact: true })).toBeVisible();
  await expect(shell(page)).toHaveClass(/coordinator-workspace/);
  await expect(classic(page)).toHaveCount(0);
  await expect(legacy(page)).toHaveCount(0);
  await expectShortPaints(page);
  expect(requests).toBe(1);
  expect((await data.call("workspace-preferences/me")).coordinatorWorkspaceEnabled).toBe(false);
  expect(await page.evaluate(() => localStorage.getItem("paperclip.legacy-ui"))).toBe("false");
  console.log("One document; standard look and shell throughout; no cards; both choices still saved");
  await app.start(false);
  await page.reload();
  await expect(legacy(page)).not.toBeChecked();
  await expect(classic(page)).toBeChecked();
  await expect(page.locator("html")).toHaveAttribute("data-ui-refresh", "");
  await expect(shell(page)).not.toHaveClass(/coordinator-workspace/);
  expect(requests).toBe(2);
  console.log("First load after removal: both cards, newer look and Classic workspace restored");
}

// Start before the inline script; watch every animation frame from first paint.
async function watchPaints(page: Page) {
  await page.addInitScript(() => {
    const flashes = new Set<string>();
    Object.assign(window, { menuFlashes: flashes });
    function frame() {
      if (document.documentElement?.hasAttribute("data-ui-refresh")) flashes.add("new look");
      if (document.querySelector(".paperclip-app-shell:not(.coordinator-workspace)")) flashes.add("classic shell");
      if (document.querySelector("#experimental-legacy-ui,#classic-workspace-title")) flashes.add("card");
      if (document.querySelector("button .lucide-thumbs-up,button .lucide-thumbs-down")) flashes.add("thumbs");
      if ([...document.querySelectorAll('[role="dialog"] button')].some(b => b.textContent?.trim() === "Add webhook")) {
        flashes.add("Add webhook");
      }
      requestAnimationFrame(frame);
    }
    requestAnimationFrame(frame);
  });
}

async function expectShortPaints(page: Page) {
  const flashes = await page.evaluate(async () => {
    await new Promise<void>(done => requestAnimationFrame(() => done()));
    return Array.from((window as Window & { menuFlashes?: Set<string> }).menuFlashes!);
  });
  expect(flashes).toEqual([]);
}

async function writeAnswers(data: Data) {
  const { call, scope, agent } = data;
  const chat = await call(`${scope}/chats/${agent.id}`, "POST", {});
  // The existing process fixture writes an answer, hands off a real task and
  // writes the output as the agent. A human-written document has no thumbs.
  const command = { action: "handoff", name: "Newsletter", plan: "Send an update." };
  await call(`issues/${chat.id}/comments`, "POST", {
    body: `fixture:${Buffer.from(JSON.stringify(command)).toString("base64url")}`, clientRequestId: randomUUID(),
  });
  const task = async () => (await call(`${scope}/issues`)).find((row: { title: string }) => row.title === "Execution 1");
  await expect.poll(async () => (await task())?.status, { timeout: 60_000 }).toBe("done");
  const issue = await task();
  const doc = await call(`issues/${issue.id}/documents/output`);
  expect(doc.updatedByAgentId).toBe(agent.id);
  return issue;
}

async function thumbs(parent: Locator, visible: boolean) {
  for (const name of ["Helpful", "Needs work"]) {
    const button = parent.getByRole("button", { name, exact: true });
    if (visible) await expect(button.first()).toBeVisible();
    else await expect(button).toHaveCount(0);
  }
}

async function checkAnswers(page: Page, data: Data, issue: { id: string; identifier: string }, phone: boolean, visible: boolean) {
  const { root, agent } = data;
  for (const [route, answer] of [[`chats/${agent.id}`, "Handed off:"], [`issues/${issue.identifier}`, "Execution finished with its initial plan."]]) {
    await page.goto(`${root}/${route}?from=inbox&fromHref=%2Finbox%2Fmine`);
    const thread = page.getByTestId("task-chat-scroller").last();
    await expect(thread.getByText(answer, { exact: false }).first()).toBeVisible({ timeout: 30_000 });
    await expect(thread.getByRole("button", { name: "Copy message", exact: true }).last()).toBeVisible();
    await expect(thread.locator("time[datetime]").last()).toBeVisible();
    await thumbs(thread, visible);
    if (!visible) await expectShortPaints(page);
    console.log(route.split("/")[0], { thumbs: visible, copy: true, time: true });
  }
  if (phone) {
    await page.getByRole("button", { name: "More actions", exact: true }).click();
    await page.getByRole("button", { name: "Properties", exact: true }).click();
  } else {
    await page.getByRole("button", { name: "Show properties", exact: true }).click();
  }
  const doc = page.locator("#document-output");
  const artifacts = page.getByRole("option", { name: "Artifacts", exact: true });
  // A return visit restores the active Artifacts tab rather than the launcher.
  await expect(artifacts.or(doc)).toBeVisible();
  if (await artifacts.isVisible()) await artifacts.click();
  await expect(doc.getByText(/Execution received plan:/).first()).toBeVisible();
  await expect(doc.getByTitle("Copy document")).toBeVisible();
  // The header truncates this link down to zero pixels on narrow panels.
  await expect(doc.getByRole("link", { name: /^updated / })).toHaveText(/^updated .+/);
  await thumbs(doc, visible);
  if (!visible) await expectShortPaints(page);
  console.log("Agent document", { thumbs: visible, copy: true, time: true });
}

async function checkWebhook(page: Page, data: Data) {
  const path = `routines/${data.routine.id}`;
  await data.call(`${path}/triggers`, "POST", { kind: "webhook", label: "Newsletter", signingMode: "app_webhook" });
  await page.goto(data.edit);
  const edit = editor(page);
  const configure = edit.getByRole("button", { name: "Configure Webhook · Newsletter" });
  await expect(configure).toBeVisible();
  await expect(add(page)).toHaveCount(0);
  await expectShortPaints(page);
  // Keep the webhook URL out of the recording.
  await page.addStyleTag({ content: '[role="dialog"] code { visibility: hidden }' });
  await configure.click();
  const webhook = page.getByRole("dialog", { name: "Webhook · Newsletter" });
  await webhook.getByRole("button", { name: "Pause", exact: true }).click();
  await expect(webhook.getByRole("button", { name: "Resume" })).toBeVisible();
  const saved = async () => (await data.call(path)).triggers.filter((t: { kind: string }) => t.kind === "webhook");
  expect((await saved())[0].enabled).toBe(false);
  await webhook.getByRole("button", { name: "Remove", exact: true }).click();
  await expect(edit.getByRole("button", { name: "Undo" })).toBeVisible();
  await expect(configure).toHaveCount(0);
  await expect(add(page)).toHaveCount(0);
  expect((await saved()).length).toBe(0);
  console.log("Add hidden; API creation, configure, pause, remove and readback succeeded");
}

// A run can already count as succeeded a moment before its answer is there to read.
async function replyOf(call: Data["call"], issueId: string, agentId: string): Promise<{ id: string; body: string }> {
  let reply: { id: string; body: string } | undefined;
  await expect.poll(async () => {
    reply = (await call(`issues/${issueId}/comments`)).find((c: { authorAgentId: string }) => c.authorAgentId === agentId);
    return Boolean(reply);
  }, { message: "The agent's answer is there", timeout: 30_000 }).toBe(true);
  return reply!;
}

// The Conference Room shows the open standing task with this title. The same
// process fixture answers there; sending from the page itself needs a server
// without sign-in.
async function writeRoomAnswer(data: Data): Promise<{ id: string; body: string }> {
  const { call, scope, agent } = data;
  await call("instance/settings/experimental", "PATCH", { enableConferenceRoomChat: true });
  const room = await call(`${scope}/issues`, "POST", {
    title: "Conference Room Operations", status: "todo", assigneeAgentId: agent.id, initialPlan: "Say hello to the room.",
  });
  // Let the run end by itself: taking the task off the agent earlier cancels it.
  const runs = async () => (await call(`issues/${room.id}/runs`)).map((run: { status: string }) => run.status);
  await expect.poll(runs, { timeout: 60_000 }).toEqual(["succeeded"]);
  await call(`issues/${room.id}`, "PATCH", { status: "todo", assigneeAgentId: null });
  return replyOf(call, room.id, agent.id);
}

async function checkRoom(page: Page, root: string, answer: { id: string; body: string }, visible: boolean) {
  // On a phone the message list has no height today, with or without the short
  // menus: there this checks what is in the page, not what a person can see.
  await page.goto(`${root}/board-chat`);
  await expect(page.getByText(answer.body, { exact: true })).toBeVisible({ timeout: 30_000 });
  // The time links to the answer; the buttons stand beside it.
  const time = page.locator(`a[href="#comment-${answer.id}"]`);
  const row = time.locator("..");
  await expect(time).toBeVisible();
  await expect(row.getByRole("button", { name: "Copy message", exact: true })).toBeVisible();
  await thumbs(row, visible);
  if (!visible) await expectShortPaints(page);
  console.log("Conference Room", { thumbs: visible, copy: true, time: true });
}

async function checkReplaceKey(page: Page, data: Data) {
  const path = `routines/${data.routine.id}`;
  const made = await data.call(`${path}/triggers`, "POST", { kind: "webhook", label: "Newsletter", signingMode: "app_webhook" });
  await page.goto(data.edit);
  const configure = editor(page).getByRole("button", { name: "Configure Webhook · Newsletter" });
  await expect(configure).toBeVisible();
  await expect(add(page)).toHaveCount(0);
  // Keep the webhook URL and its new key out of the recording.
  await page.addStyleTag({ content: '[role="dialog"] code { visibility: hidden }' });
  await configure.click();
  const webhook = page.getByRole("dialog", { name: "Webhook · Newsletter" });
  await webhook.getByRole("button", { name: "Replace key", exact: true }).click();
  // Off until the change is saved; before that the window ignores Done.
  const copyKey = webhook.getByRole("button", { name: "Copy Secret key", exact: true });
  await expect(copyKey).toBeEnabled();
  // Compare here and hand on only yes or no: a failed check prints its values.
  const shown = await webhook.locator("code").last().textContent();
  expect(Boolean(shown) && shown !== made.secretMaterial.webhookSecret, "a new key is shown").toBe(true);
  await webhook.getByRole("button", { name: "Done", exact: true }).click();
  await configure.click();
  await expect(webhook.getByText("The secret key is hidden.", { exact: true })).toBeVisible();
  await expect(copyKey).toHaveCount(0);
  const saved = (await data.call(path)).triggers.find((t: { id: string }) => t.id === made.trigger.id);
  expect(Date.parse(saved.lastRotatedAt)).toBeGreaterThan(Date.parse(made.trigger.lastRotatedAt));
  expect(saved.enabled).toBe(true);
  console.log("Add hidden; saved webhook has a new key, shown once");
}

test("the chat brief follows short menus without overwriting Classic workspace", async ({ request }) => {
  // Redirect only the external Codex package. The server, command resolver and runnerd are real.
  const app = await restartableApp({
    NODE_OPTIONS: `--import=${path.resolve("tests/restart-chaos/provider-shim/codex-resolve-hook.mjs")}`,
    RESTART_CHAOS_CODEX_PACKAGE_JSON: path.resolve("tests/e2e/fixtures/workspace-brief/package.json"),
    CODEX_HOME: path.join(process.env.PAPERCLIP_HOME!, "workspace-brief-codex"),
    OPENAI_API_KEY: "workspace-brief-fixture",
  });
  const call = api(request, app.origin);
  try {
    await app.start(false);
    await call("auth/sign-in/email", "POST", person);
    await call("instance/settings/experimental", "PATCH", { enableNativeRunner: true });
    const company = await call("companies", "POST", { name: "Workspace studio" });
    const scope = `companies/${company.id}`;
    await call(`${scope}/workspace-preferences/me`, "PUT", { coordinatorWorkspaceEnabled: false });
    const briefs: string[] = [];
    // Each turn starts a new chat: no resumed session or earlier reply can supply its instructions.
    for (const hidden of [false, "navigation.advanced", false] as const) {
      if (briefs.length) await app.start(hidden);
      expect((await call("workspace-preferences/me")).coordinatorWorkspaceEnabled).toBe(false);
      const agent = await call(`${scope}/agents`, "POST", {
        name: `Alex ${briefs.length + 1}`, role: "engineer", adapterType: "paperclip_runner",
        adapterConfig: { provider: "codex", model: "gpt-5.1-codex-mini" },
        runtimeConfig: { heartbeat: { enabled: false, wakeOnDemand: true } },
      });
      const chat = await call(`${scope}/chats/${agent.id}`, "POST", {});
      await call(`issues/${chat.id}/comments`, "POST", { body: "Check the brief.", clientRequestId: randomUUID() });
      const runs = async () => (await call(`issues/${chat.id}/runs`)).map((run: { status: string }) => run.status);
      await expect.poll(runs, { timeout: 60_000 }).toEqual(["succeeded"]);
      const reply = await replyOf(call, chat.id, agent.id);
      briefs.push(reply.body);
      console.log("Hidden:", hidden || "none", "Saved: Classic. Model received:", reply.body);
    }
    expect(briefs).toEqual([
      "chat=true review=false proposals=false",
      "chat=true review=true proposals=true",
      "chat=true review=false proposals=false",
    ]);
  } finally { await app.close(); }
});

for (const phone of [false, true]) test.describe(phone ? "phone" : "computer", () => {
  test.use({ viewport: phone ? { width: 390, height: 844 } : { width: 1440, height: 960 }, isMobile: phone, hasTouch: phone });
  for (const late of [false, true]) {
    test(`${late ? "late first health" : "Classic workspace"}: Edit and profile survive restart`, async ({ page }) => {
      const app = await restartableApp();
      try {
        await app.start(false);
        const data = await setup(page, app.origin);
        await chooseLook(page, data.settings, !late);
        await restartWithDrafts(page, data, late, app);
        if (!late) await checkNextLoad(page, data, app);
      } finally { await app.close(); }
    });
  }

  test("answers, saved feedback and webhook editing with and without short menus", async ({ page, baseURL }) => {
    const app = await restartableApp();
    try {
      await app.start(false);
      const data = await setup(page, app.origin);
      await data.call("instance/settings/general", "PATCH", { feedbackDataSharingPreference: "prompt" });
      const issue = await writeAnswers(data);
      await checkAnswers(page, data, issue, phone, true);
      await page.locator("#document-output").getByRole("button", { name: "Helpful" }).click();
      await page.getByRole("button", { name: "Don't allow", exact: true }).click();
      const votes = () => data.call(`issues/${issue.id}/feedback-votes`);
      await expect.poll(votes).toMatchObject([{ targetType: "issue_document_revision", vote: "up" }]);
      const saved = await votes();
      await page.goto(data.edit);
      await expect(add(page)).toBeVisible();
      // Same database and account, on the config's ordinary short-menu server.
      const hidden = {
        ...data, root: data.root.replace(app.origin, baseURL!), edit: data.edit.replace(app.origin, baseURL!),
        call: api(page.request, baseURL!),
      };
      await watchPaints(page);
      await checkAnswers(page, hidden, issue, phone, false);
      expect(await votes()).toEqual(saved);
      await checkWebhook(page, hidden);
      await page.goto(data.edit);
      await expect(add(page)).toBeVisible();
      await checkAnswers(page, data, issue, phone, true);
      expect(await votes()).toEqual(saved);
    } finally { await app.close(); }
  });

  test("Conference Room answers with and without short menus", async ({ page, baseURL }) => {
    const app = await restartableApp();
    try {
      await app.start(false);
      const data = await setup(page, app.origin);
      const answer = await writeRoomAnswer(data);
      await checkRoom(page, data.root, answer, true);
      await watchPaints(page);
      await checkRoom(page, data.root.replace(app.origin, baseURL!), answer, false);
      await checkRoom(page, data.root, answer, true);
      await data.call("instance/settings/experimental", "PATCH", { enableConferenceRoomChat: false });
    } finally { await app.close(); }
  });

  test("navigation.advanced alone: no cards and no thumbs, Add webhook stays", async ({ page }) => {
    const app = await restartableApp();
    try {
      await app.start("navigation.advanced");
      const data = await setup(page, app.origin);
      const issue = await writeAnswers(data);
      const answer = await writeRoomAnswer(data);
      await watchPaints(page);
      await page.goto(`${data.settings}/experimental`);
      await expect(page.getByText("Combined Inbox + Task List", { exact: true })).toBeVisible();
      await expect(classic(page)).toHaveCount(0);
      await expect(legacy(page)).toHaveCount(0);
      await expectShortPaints(page);
      await checkAnswers(page, data, issue, phone, false);
      await checkRoom(page, data.root, answer, false);
      await page.goto(data.edit);
      await add(page).click();
      const webhook = page.getByRole("dialog", { name: "Add webhook", exact: true });
      await expect(webhook.getByRole("button", { name: "Create webhook", exact: true })).toBeVisible();
      console.log("Only navigation.advanced hidden: no cards, Add webhook opens its window");
      await data.call("instance/settings/experimental", "PATCH", { enableConferenceRoomChat: false });
    } finally { await app.close(); }
  });

  test("Replace key of a saved webhook with both settings hidden", async ({ page, baseURL }) => {
    await checkReplaceKey(page, await setup(page, baseURL!));
  });
});
