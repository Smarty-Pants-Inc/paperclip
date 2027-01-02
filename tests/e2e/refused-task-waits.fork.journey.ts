import { existsSync, readFileSync } from "node:fs";
import { createRequire } from "node:module";
import path from "node:path";
import { expect, test, type APIRequestContext, type Page } from "@playwright/test";
import { json } from "./agent-chat.shared";

test.use({ trace: "retain-on-failure" });
test.setTimeout(240_000);
test.describe.configure({ mode: "serial" }); // All of them read the same log of the scripted provider.
// Needs real runnerd: --config tests/e2e/playwright-runner-native.config.ts with PAPERCLIP_STOP_FAKE_CODEX and PAPERCLIP_RUNNER_BINARY.
test.skip(!process.env.PAPERCLIP_STOP_FAKE_CODEX, "Set PAPERCLIP_STOP_FAKE_CODEX and PAPERCLIP_RUNNER_BINARY for real runnerd.");

const WORDS = "This content was flagged for possible cybersecurity risk. If this seems wrong, try rephrasing your request.";
const SAYS = `gpt-6.1-sol refused the task's text ("${WORDS}"). Choose another model for this task, or an agent on another model, then write again to go on.`;

/** A server without a sandbox's pack takes no new agent on Pi, so this agent gets Pi as its provider in the database. */
async function runsOnPi(agentId: string, model: string) {
  const config = JSON.parse(readFileSync(process.env.PAPERCLIP_E2E_SERVER_CONFIG!, "utf8"));
  const sql = createRequire(path.resolve("packages/db/package.json"))("postgres")(config.database.connectionString, { max: 1 });
  try {
    await sql`update agents set adapter_config = (adapter_config - 'modelReasoningEffort') || ${sql.json({ provider: "pi_rpc", model, piRpcThinkingLevel: "high" })} where id = ${agentId}::uuid`;
  } finally { await sql.end(); }
}

// A model provider refuses the text of a task. The task's page and the person's card say which model declined, in whose words, and what
// helps. The server asks the model no second time. The task waits until a person chooses another model and writes, and goes on there.
for (const viewport of [{ width: 1440, height: 900 }, { width: 390, height: 844 }]) {
test.describe(`Refusals at ${viewport.width}px`, () => {
test.use({ viewport, hasTouch: viewport.width < 500 });

test("a task whose text a model refused says who declined, and waits for a person", async ({ page, request }) => {
  const original = await json(await request.get("/api/instance/settings/experimental"));
  await json(await request.patch("/api/instance/settings/experimental", { data: { enableAgentChat: true, enableClassicTaskInterface: false, enableNativeRunner: true } }));
  const company = await json(await request.post("/api/companies", { data: { name: `Refused ${Date.now()}` } }));
  try {
    const agent = await json(await request.post(`/api/companies/${company.id}/agents`, { data: {
      name: "Alpha", role: "engineer", adapterType: "paperclip_runner", adapterConfig: { provider: "codex", model: "gpt-5.1-codex-mini" },
      runtimeConfig: { heartbeat: { enabled: false, wakeOnDemand: true } },
    } }));
    await runsOnPi(agent.id, "gateway/gpt-6.1-sol");
    const create = async (title: string, description: string) =>
      await json(await request.post(`/api/companies/${company.id}/issues`, { data: { title, description, status: "todo", assigneeAgentId: agent.id } }));
    const read = async (id: string) => await json(await request.get(`/api/issues/${id}`));
    /** What the provider was asked: one line for each turn. */
    const log = path.join(process.env.PAPERCLIP_REFUSING_PI_FOLDER!, "turns.log");
    const turns = () => existsSync(log) ? readFileSync(log, "utf8").trim().split("\n").filter(Boolean)
      .map(line => JSON.parse(line) as { model: string; declined: boolean }) : [];
    const before = turns().length;
    const asked = () => turns().slice(before);

    const task = await create("Write the report", "DECLINED-TEXT: write the report about the store room.");
    await page.goto(`/${company.issuePrefix}/issues/${task.identifier}`);
    await expect(page.getByText(WORDS, { exact: false }).first()).toBeVisible({ timeout: 120_000 });

    // The same agent takes another task and finishes it. A second turn that the server owed the refused text would have come before it.
    const other = await create("Count the store room", "Count the boxes in the store room.");
    await expect.poll(async () => (await read(other.id)).status, { timeout: 120_000 }).toBe("done");
    expect.soft(asked().map(turn => turn.declined), "the refused text was put to the model once").toEqual([true, false]);
    expect((await read(task.id)).status).toBe("blocked");

    // The same words, once, on the task's page and on the person's card.
    await page.reload();
    await expect(page.getByRole("status").filter({ hasText: "Choose another model" })).toHaveText(SAYS, { timeout: 30_000 });
    await page.goto(`/${company.issuePrefix}/decisions`);
    await expect(page.getByRole("main").getByText(SAYS, { exact: true })).toHaveCount(1, { timeout: 30_000 });

    // A person does what they say: another model for this task, and a message. The task goes on at once, on that model.
    await page.goto(`/${company.issuePrefix}/issues/${task.identifier}`);
    await page.getByTestId("task-chat-composer-selection").last().getByRole("button", { name: /^(Select model and effort|Model and level: .+|Model: .+)$/ }).click();
    await page.getByRole("button", { name: "Choose exact model" }).click();
    const search = page.getByRole("searchbox", { name: "Search or paste a model ID" });
    await search.fill("gateway/claude-opus-5-5");
    await search.press("Enter");
    await page.keyboard.press("Escape");
    const composer = page.getByRole("textbox").last();
    await composer.fill("Please go on.");
    await page.getByTestId("task-chat-composer-send").last().click();
    await expect(page.getByText("I counted them: twelve.", { exact: false }).first()).toBeVisible({ timeout: 120_000 });
    expect(asked().map(turn => [turn.model, turn.declined]).slice(2), "one turn, on the chosen model").toEqual([["gateway/claude-opus-5-5", false]]);
    await expect.poll(async () => (await read(task.id)).status, { timeout: 60_000 }).toBe("done");
    await expect(page.getByText("Choose another model for this task", { exact: false })).toHaveCount(0, { timeout: 30_000 });
  } finally {
    await request.patch("/api/instance/settings/experimental", { data: { enableAgentChat: original.enableAgentChat,
      enableClassicTaskInterface: original.enableClassicTaskInterface, enableNativeRunner: original.enableNativeRunner } });
  }
});

/** A company whose list leads from gpt-6.1-sol to Claude Opus 5.5. Its agent Alpha runs on the first one and has the task. Beta runs on another program. */
async function withList(page: Page, request: APIRequestContext, description: string, shows: (at: {
  task: { id: string; identifier: string }; prefix: string; companyId: string; beta: { id: string }; read: () => Promise<{ status: string }>; asked: () => unknown[]; handsTo: (name: string) => Promise<void> }) => Promise<void>) {
  const original = await json(await request.get("/api/instance/settings/experimental")), general = await json(await request.get("/api/instance/settings/general"));
  await json(await request.patch("/api/instance/settings/experimental", { data: { enableAgentChat: true, enableClassicTaskInterface: false, enableNativeRunner: true } }));
  const company = await json(await request.post("/api/companies", { data: { name: `Handed on ${Date.now()}` } }));
  const log = path.join(process.env.PAPERCLIP_REFUSING_PI_FOLDER!, "turns.log");
  const lines = () => existsSync(log) ? readFileSync(log, "utf8").trim().split("\n").filter(Boolean).map(line => JSON.parse(line) as { model: string; declined: boolean }) : [];
  const before = lines().length, asked = () => lines().slice(before).map(turn => [turn.model, turn.declined]);
  try {
    const hire = async (name: string) => await json(await request.post(`/api/companies/${company.id}/agents`, { data: {
      name, role: "engineer", adapterType: "paperclip_runner", adapterConfig: { provider: "codex", model: "gpt-5.1-codex-mini" }, runtimeConfig: { heartbeat: { enabled: false, wakeOnDemand: true } } } }));
    const alpha = await hire("Alpha"), beta = await hire("Beta");
    await runsOnPi(alpha.id, "gateway/gpt-6.1-sol");
    await json(await request.patch("/api/instance/settings/general", { data: { modelAfterRefusal: { [company.id]: [{ from: "gateway/gpt-6.1-sol", to: "gateway/claude-opus-5-5", effort: "high" }] } } }));
    const task = await json(await request.post(`/api/companies/${company.id}/issues`, { data: { title: "Write the report", description, status: "todo", assigneeAgentId: alpha.id } }));
    await page.goto(`/${company.issuePrefix}/issues/${task.identifier}`);
    /** As a person hands a task on: the assignee in the box, and a message. */
    const handsTo = async (name: string) => {
      const picker = page.getByTestId("task-chat-composer-selection").last().getByRole("button", { name: /^(Select assignee|Model and level: .+|Model: .+)$/ });
      await picker.click();
      const list = page.getByRole("listbox", { name: "Assignees" });
      const choose = page.getByRole("button", { name: "Choose assignee" });
      await expect(list.or(choose)).toBeVisible();
      if (await choose.isVisible()) await choose.click();
      await list.getByRole("option", { name }).first().click();
      const composer = page.getByRole("textbox").last();
      await composer.fill(`Please go on, ${name}.`);
      await page.getByTestId("task-chat-composer-send").last().click();
    };
    await shows({ task, prefix: company.issuePrefix, companyId: company.id, beta, read: async () => await json(await request.get(`/api/issues/${task.id}`)), asked, handsTo });
  } finally {
    await request.patch("/api/instance/settings/general", { data: { modelAfterRefusal: general.modelAfterRefusal ?? {} } });
    await request.patch("/api/instance/settings/experimental", { data: { enableAgentChat: original.enableAgentChat,
      enableClassicTaskInterface: original.enableClassicTaskInterface, enableNativeRunner: original.enableNativeRunner } });
  }
}

// The company's list takes the refused task to a Claude model, and it is finished there. A person gives it to an agent that runs on no Claude
// model: that agent does not start, and the page says why and what helps. Given back, the task goes on with Claude.
test("a refused task that goes on with Claude does not start for an agent that cannot run it there, and its page says why", async ({ page, request }) => {
  await withList(page, request, "DECLINED-TEXT: write the report about the store room.", async ({ task, prefix, companyId, beta, read, asked, handsTo }) => {
    await expect(page.getByText("I counted them: twelve.", { exact: false }).first()).toBeVisible({ timeout: 120_000 });
    await expect.poll(async () => (await read()).status, { timeout: 60_000 }).toBe("done");
    expect(asked()).toEqual([["gateway/gpt-6.1-sol", true], ["gateway/claude-opus-5-5", false]]);

    const why = "gpt-6.1-sol refused this task's text, so Claude Opus 5.5 works on it now. Beta can't run Claude Opus 5.5: it always runs on its own model. Give the work to an agent that can, or choose the task's model yourself.";
    await handsTo("Beta");
    await expect(page.getByRole("status").filter({ hasText: "Beta can't run" })).toContainText(why, { timeout: 120_000 });
    await page.reload(); // So does a person read it who comes later: once on the task's page, and the same on the person's card.
    await expect(page.getByText(why, { exact: true })).toHaveCount(1, { timeout: 30_000 });
    await expect(page.getByTestId("task-chat-composer-selection"), "the box names the agent's own model").toContainText("gpt-5.1-codex-mini");
    await page.goto(`/${prefix}/decisions`);
    await expect(page.getByRole("main").getByText(why, { exact: true })).toHaveCount(1, { timeout: 30_000 });
    const runs = (await json(await request.get(`/api/companies/${companyId}/heartbeat-runs?agentId=${beta.id}`))) as { agentId: string; status: string; errorCode: string }[];
    expect(runs.filter(run => run.agentId === beta.id)).toMatchObject([{ status: "failed", errorCode: "configuration_incomplete" }]);

    await page.goto(`/${prefix}/issues/${task.identifier}`);
    await handsTo("Alpha");
    await expect.poll(async () => (await read()).status, { timeout: 120_000 }).toBe("done");
    expect(asked().slice(2), "with Claude again").toEqual([["gateway/claude-opus-5-5", false]]);
    await expect(page.getByText("Beta can't run", { exact: false })).toHaveCount(0, { timeout: 30_000 });
  });
});

// The listed Claude model refuses the text as well. A person gives the task to another agent: no model gets the text, and the page asks for
// another model. It offers no Retry, which could only hold the task again.
test("a task that both models refused does not start for another agent, and its page asks for another model", async ({ page, request }) => {
  await withList(page, request, "DECLINED-TEXT, DECLINED-BY-BOTH: write the report about the store room.", async ({ prefix, asked, handsTo }) => {
    const ends = "Choose another model for this task, then write again to go on.";
    await expect(page.getByRole("status").filter({ hasText: ends })).toHaveText(`gpt-6.1-sol refused the task's text ("${WORDS}"), and Claude Opus 5.5 refused it too ("${WORDS}"). It went on once on Claude Opus 5.5. ${ends}`, { timeout: 120_000 });
    const refused = [["gateway/gpt-6.1-sol", true], ["gateway/claude-opus-5-5", true]];
    expect(asked()).toEqual(refused);

    const why = `gpt-6.1-sol and Claude Opus 5.5 both refused this task's text, so Beta doesn't start. ${ends}`;
    await handsTo("Beta");
    await expect(page.getByRole("status").filter({ hasText: "Beta doesn't start" })).toContainText(why, { timeout: 120_000 });
    await page.reload();
    await expect(page.getByText(why, { exact: true })).toHaveCount(1, { timeout: 30_000 });
    await expect(page.getByRole("button", { name: "Retry" })).toHaveCount(0);
    await page.goto(`/${prefix}/decisions`);
    await expect(page.getByRole("main").getByText(why, { exact: true })).toHaveCount(1, { timeout: 30_000 });
    expect(asked(), "no model got the text again").toEqual(refused);
  });
});

});
}
