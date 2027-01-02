import { randomUUID } from "node:crypto";
import fs from "node:fs";
import { createRequire } from "node:module";
import path from "node:path";
import { expect, test, type APIRequestContext, type Page } from "@playwright/test";
import { json } from "./agent-chat.shared";

test.setTimeout(180_000);

const WORDS = "Retry may start a new conversation: after a failed reply this agent can't go on in the old one. "
  + "Your messages stay here. In a new conversation the agent gets the first and latest messages again, but not everything it did before.";

/** A task whose last try failed, in a conversation that was saved. Only this history is written here: the server decides and says the rest. */
async function failedTry(page: Page, request: APIRequestContext, status: "blocked" | "todo", scenario?: "computer" | "rejected" | "access" | "policy" | "handed on") {
  const company = await json(await request.post("/api/companies", { data: { name: `Retry words ${randomUUID()}` } }));
  const agent = await json(await request.post(`/api/companies/${company.id}/agents`, { data: {
    name: "Alpha", role: "engineer", adapterType: "paperclip_runner", adapterConfig: { provider: "codex", model: "gpt-5.1-codex-mini" },
    runtimeConfig: { heartbeat: { enabled: false, wakeOnDemand: true } },
  } }));
  const task = await json(await request.post(`/api/companies/${company.id}/issues`, { data: { title: "Check the figures", status: "backlog" } }));
  const parent = scenario === "computer" ? await json(await request.post(`/api/companies/${company.id}/issues`, { data: {
    title: "Review the totals", status: "todo",
  } })) : null;
  const config = JSON.parse(fs.readFileSync(process.env.PAPERCLIP_E2E_SERVER_CONFIG!, "utf8"));
  const sql = createRequire(path.resolve("packages/db/package.json"))("postgres")(config.database.connectionString, { max: 1 });
  const run = randomUUID(), session = randomUUID(), context = { issueId: task.id, taskId: task.id, wakeReason: "issue_commented" };
  try {
    await sql`insert into heartbeat_runs (id, company_id, agent_id, scope_kind, issue_id, native_issue_id, native_session_id, driver_kind, runtime_mode,
        responsible_user_id, invocation_source, trigger_detail, status, error, error_code, context_snapshot, started_at, finished_at)
      values (${run}, ${company.id}, ${agent.id}, 'issue', ${task.id}, ${task.id}, ${session}, 'codex_app_server', 'native', 'local-board', 'automation',
        'system', 'failed', 'Native session failed', 'adapter_failed', ${sql.json(context)}, now() - interval '2 minutes', now() - interval '1 minute')`;
    for (const [seq, [type, message]] of [["turn.started", null], ["turn.failed", null], ["lifecycle", "Bounded retry exhausted after 1 scheduled attempts"]].entries())
      await sql`insert into heartbeat_run_events (company_id, run_id, agent_id, seq, event_type, message)
        values (${company.id}, ${run}, ${agent.id}, ${seq + 1}, ${type!}, ${message!})`;
    await sql`insert into agent_task_sessions (company_id, agent_id, adapter_type, task_key, session_params_json, last_run_id)
      values (${company.id}, ${agent.id}, 'paperclip_runner', ${task.id}, ${sql.json({ sessionId: session })}, ${run})`;
    // This server has no AI account to check the agent with. On a server in use the agent is ready.
    await sql`update agents set status = 'idle', lifecycle_state = 'ready', lifecycle_holds = '[]', lifecycle_error = null, lifecycle_operation = null
      where company_id = ${company.id} and id = ${agent.id}`;
    await sql`update issues set assignee_agent_id = ${agent.id}, status = ${status} where company_id = ${company.id} and id = ${task.id}`;
    if (parent) {
      await sql`update issues set parent_id = ${parent.id} where company_id = ${company.id} and id = ${task.id}`;
      const setupWait = { missing: "computer", since: new Date(Date.now() - 3600000).toISOString(),
        personMessage: true, stoppedAt: new Date().toISOString() };
      await sql`insert into issue_recovery_actions (company_id, source_issue_id, kind, status, owner_type, cause, fingerprint, evidence, next_action)
        values (${company.id}, ${task.id}, 'active_run_watchdog', 'active', 'board', 'lease_acquire_failed', ${run},
          ${sql.json({ runId: run, setupWait })}, 'Retry when a computer is available.')`;
    }
    if (scenario === "access") {
      await sql`update heartbeat_runs set error_code = 'setup_failed', error = 'Project is outside this low-trust boundary.'
        where company_id = ${company.id} and id = ${run}`;
    }
    if (scenario === "policy") {
      const result = { finalizationReasonCode: "provider_policy_refusal", providerFailure: {
        schema: "paperclip.provider-failure.v1", provider: "pi_rpc", phase: "turn", category: "invalid_request",
        providerCode: "provider_policy_refusal", retryability: "requires_action", message: "Provider declined this request.",
      } };
      await sql`update heartbeat_runs set driver_kind = 'pi_rpc', result_json = ${sql.json(result)}
        where company_id = ${company.id} and id = ${run}`;
    }
    // Somebody gave the task to another agent, and its try failed, too. Alpha's own last run is still the old one.
    if (scenario === "handed on") {
      const other = await json(await request.post(`/api/companies/${company.id}/agents`, { data: {
        name: "Beta", role: "engineer", adapterType: "paperclip_runner", adapterConfig: { provider: "codex", model: "gpt-5.1-codex-mini" },
        runtimeConfig: { heartbeat: { enabled: false, wakeOnDemand: true } },
      } }));
      await sql`insert into heartbeat_runs (id, company_id, agent_id, scope_kind, issue_id, native_issue_id, driver_kind, runtime_mode, responsible_user_id,
          invocation_source, trigger_detail, status, error, error_code, context_snapshot, created_at, started_at, finished_at)
        values (${randomUUID()}, ${company.id}, ${other.id}, 'issue', ${task.id}, ${task.id}, 'codex_app_server', 'native', 'local-board', 'assignment',
          'system', 'failed', 'Native session failed', 'adapter_failed', ${sql.json(context)}, now() + interval '1 second', now() - interval '30 seconds', now())`;
      await sql`update agents set status = 'idle', lifecycle_state = 'ready', lifecycle_holds = '[]', lifecycle_error = null, lifecycle_operation = null
        where company_id = ${company.id} and id = ${other.id}`;
      await sql`update issues set assignee_agent_id = ${other.id} where company_id = ${company.id} and id = ${task.id}`;
    }
    if (scenario === "rejected") {
      const profile = { nativeExecutionInput: { provider: { model: "gpt-5.1-codex-mini" } } };
      await sql`update heartbeat_runs set error_code = 'native_provider_model_rejected', runner_profile_json = ${sql.json(profile)}
        where company_id = ${company.id} and id = ${run}`;
    }
  } finally {
    await sql.end();
  }
  /** What the page sent to start work. */
  const presses: string[] = [];
  page.on("request", sent => { if (sent.method() === "POST" && /\/(retry|wakeup)$/.test(new URL(sent.url()).pathname)) presses.push(sent.url()); });
  const submit = async (press: () => Promise<void>) => {
    const [response] = await Promise.all([
      page.waitForResponse(res => res.request().method() === "POST" && /\/issues\/[^/]+\/retry$/.test(new URL(res.url()).pathname)),
      press(),
    ]);
    expect(response.ok(), "the task route accepted the press").toBe(true);
    expect(presses).toHaveLength(1);
  };
  return { submit, taskId: task.id as string, companyId: company.id, parentPage: `/${company.issuePrefix}/issues/${parent?.identifier}`, root: `/${company.issuePrefix}`, taskPage: `/${company.issuePrefix}/issues/${task.identifier}`, runPage: `/${company.issuePrefix}/agents/${agent.id}/runs/${run}`,
    atTask: new RegExp(`/issues/(${task.identifier}|${task.id})`), presses };
}

for (const viewport of [{ width: 1280, height: 900 }, { width: 390, height: 844 }]) {
test.describe(`Retry at ${viewport.width}px`, () => {
test.use({ viewport });
test("the task and inbox show the warning before a press", async ({ page, request }, info) => {
  const { root, taskPage, atTask, presses, submit } = await failedTry(page, request, "blocked");
  const line = page.getByTestId("retry-conversation"), retry = page.getByTestId("task-execution-retry");
  await page.goto(taskPage);
  await expect(retry).toBeVisible({ timeout: 30_000 });
  await expect(line).toHaveText(WORDS);
  await expect(page.getByText("Press Retry to continue")).toHaveCount(0);
  await page.screenshot({ path: info.outputPath("task.png") });
  {
    await page.goto(`${root}/inbox/all`);
    await page.getByRole("button", { name: "Retry", exact: true }).first().click();
    await expect(page).toHaveURL(atTask, { timeout: 30_000 });
    await expect(line).toHaveText(WORDS, { timeout: 30_000 });
    await expect(page.getByText("Not retried yet")).toBeVisible();
  }
  expect(presses, "nothing has started yet").toEqual([]);
  await submit(() => retry.click());
});

test("the run checks permission first, warns and can be cancelled without starting work", async ({ page, request }, info) => {
  const { runPage, presses, submit } = await failedTry(page, request, "blocked");
  await page.goto(runPage);
  const retry = page.getByRole("button", { name: "Retry", exact: true }).first();
  await expect(retry).toBeVisible({ timeout: 30_000 });
  await page.screenshot({ path: info.outputPath("run.png") });
  for (const proceed of [false, true]) {
    const [check, ask] = await Promise.all([
      page.waitForResponse(r => new URL(r.url()).pathname.endsWith("/check-run-retry"), { timeout: 20_000 }),
      page.waitForEvent("dialog", { timeout: 25_000 }),
      retry.click(),
    ]);
    expect(check.ok()).toBeTruthy();
    expect(ask.message()).toContain(WORDS);
    expect(presses).toEqual([]);
    if (proceed) await submit(() => ask.accept());
    else await ask.dismiss();
  }
  expect(presses).toHaveLength(1);
});

test("a stopped computer wait shows the warning", async ({ page, request }, info) => {
  const { taskPage } = await failedTry(page, request, "blocked", "computer");
  await page.goto(taskPage);
  const wait = page.getByTestId("task-no-computer");
  await expect(wait.getByRole("button", { name: "Retry" })).toBeEnabled({ timeout: 30_000 });
  await expect(wait.getByTestId("retry-conversation")).toHaveText(WORDS);
  await page.screenshot({ path: info.outputPath("wait.png") });
});

// Start with a fresh browser context after selecting the classic workspace. The
// default task chat does not have child controls, and caches the preference.
test("a parent warns on its stalled child before Retry", async ({ page, request }, info) => {
  const { companyId, parentPage, presses } = await failedTry(page, request, "blocked", "computer");
  const preferences = `/api/companies/${companyId}/workspace-preferences/me`;
  const settings = "/api/instance/settings/experimental";
  const { coordinatorWorkspaceEnabled } = await json(await request.get("/api/workspace-preferences/me"));
  const { enableClassicTaskInterface } = await json(await request.get(settings));
  try {
    expect((await json(await request.put(preferences, { data: { coordinatorWorkspaceEnabled: false } }))).coordinatorWorkspaceEnabled).toBe(false);
    expect((await json(await request.patch(settings, { data: { enableClassicTaskInterface: true } }))).enableClassicTaskInterface).toBe(true);
    await page.goto(parentPage);
    const child = page.getByTestId("stalled-dependency-row");
    await expect(child.getByRole("button", { name: /^Retry / })).toBeEnabled({ timeout: 30_000 });
    await expect(child.getByTestId("retry-conversation")).toHaveText(WORDS);
    await child.evaluate(row => row.scrollIntoView({ block: "center", behavior: "instant" }));
    await expect(child.getByTestId("retry-conversation")).toBeInViewport();
    await page.screenshot({ path: info.outputPath("parent.png") });
    expect(presses).toEqual([]);
  } finally {
    await json(await request.patch(settings, { data: { enableClassicTaskInterface } }));
    await json(await request.put(preferences, { data: { coordinatorWorkspaceEnabled } }));
    expect((await json(await request.get(settings))).enableClassicTaskInterface).toBe(enableClassicTaskInterface);
    expect((await json(await request.get("/api/workspace-preferences/me"))).coordinatorWorkspaceEnabled).toBe(coordinatorWorkspaceEnabled);
  }
});

test("when the task suppresses Retry, the run still explains a policy refusal", async ({ page, request }) => {
  const { runPage, presses } = await failedTry(page, request, "blocked", "policy");
  await page.goto(runPage);
  const retry = page.getByRole("button", { name: "Retry", exact: true }).first();
  await expect(retry).toBeVisible({ timeout: 30_000 });
  const [dialog] = await Promise.all([page.waitForEvent("dialog", { timeout: 20_000 }), retry.click()]);
  const warning = dialog.message();
  await dialog.dismiss();
  expect(presses).toEqual([]);
  expect(warning).toContain("Retry may start a new conversation: the AI provider refused the last message");
});

test("a rejected model that is still selected stops Retry on the run", async ({ page, request }, info) => {
  const { runPage, presses } = await failedTry(page, request, "blocked", "rejected");
  await page.goto(runPage);
  await page.getByRole("button", { name: "Retry", exact: true }).first().click({ timeout: 30_000 });
  await expect(page.getByText(/and it is still selected/).first()).toBeVisible();
  expect(presses).toEqual([]);
  await page.screenshot({ path: info.outputPath("model.png") });
});

// When the server stays silent is shown where it decides (retry-conversation and retry-after-changed-settings). Here it's told to.
test("when no reset is indicated, the run still checks access and uses the task press", async ({ page, request }) => {
  const { runPage, submit } = await failedTry(page, request, "blocked");
  await page.route(url => /\/api\/issues\/[^/]+$/.test(url.pathname), async route => {
    if (route.request().method() !== "GET") return route.fallback();
    const response = await route.fetch(), task = await response.json();
    if (task.interruption) delete task.interruption.retryConversation;
    await route.fulfill({ response, json: task });
  });
  const prompts: string[] = [];
  page.on("dialog", async dialog => { prompts.push(dialog.message()); await dialog.dismiss(); });
  await page.goto(runPage);
  const [checked] = await Promise.all([
    page.waitForResponse(r => new URL(r.url()).pathname.endsWith("/check-run-retry"), { timeout: 35_000 }),
    submit(() => page.getByRole("button", { name: "Retry", exact: true }).first().click({ timeout: 30_000 })),
  ]);
  expect(checked.ok()).toBe(true);
  expect(prompts).toEqual([]);
});

test("the project-access remedy warns when access is ready", async ({ page, request }, info) => {
  const { taskPage } = await failedTry(page, request, "blocked", "access");
  await page.goto(taskPage);
  await expect(page.getByRole("button", { name: "Retry task" })).toBeVisible({ timeout: 30_000 });
  await expect(page.getByTestId("retry-conversation")).toHaveText(WORDS);
  await page.screenshot({ path: info.outputPath("access.png") });
});

// Nobody owns this run, so its card stands with everyone's.
test("a card for a failed run says it at the first press, and the second one retries", async ({ page, request }, info) => {
  const { root, presses, submit } = await failedTry(page, request, "todo");
  await page.goto(`${root}/decisions?view=all`);
  const retry = page.getByRole("button", { name: /^Retry( run)?$/ }).first();
  await retry.click({ timeout: 30_000 });
  await expect(page.getByText(`${WORDS} Press Retry again to go on.`)).toBeVisible({ timeout: 30_000 });
  await page.screenshot({ path: info.outputPath("card.png") });
  expect(presses, "nothing has started yet").toEqual([]);
  await submit(() => retry.click());
});

// The page knows that nothing can start there. It says so and sends nothing: what it knows could change on the way.
test("when the task has gone on to another agent, one press in a list brings the reason", async ({ page, request }, info) => {
  const { root, presses } = await failedTry(page, request, "todo", "handed on");
  const reason = page.getByText("This attempt was already replaced, so Retry did not start new work.").first();
  await page.goto(`${root}/inbox/all`);
  const row = page.locator("div.group").filter({ hasText: "Alpha" }).filter({ has: page.getByRole("button", { name: "Retry", exact: true }) });
  await row.getByRole("button", { name: "Retry", exact: true }).filter({ visible: true }).click({ timeout: 30_000 });
  await expect(reason).toBeVisible();
  await expect(page).toHaveURL(/\/(inbox\/all|issues\?view=everything)$/);
  await page.screenshot({ path: info.outputPath("row.png") });
  await page.goto(`${root}/decisions?view=all`);
  await page.getByRole("button", { name: /^Retry( run)?$/ }).first().click({ timeout: 30_000 });
  await expect(reason).toBeVisible();
  await expect(page.getByText("Retry may start a new conversation")).toHaveCount(0);
  await page.screenshot({ path: info.outputPath("card.png") });
  expect(presses, "nothing was sent").toEqual([]);
});

test("a card for a held task names the hold, and a hold that ends meanwhile starts nothing", async ({ page, request }, info) => {
  const { root, taskId, presses, submit } = await failedTry(page, request, "todo");
  const { hold } = await json(await request.post(`/api/issues/${taskId}/tree-holds`, { data: { mode: "pause", reason: "Wait for the new figures" } }));
  // The page has read the hold. Somebody releases it before the page goes on.
  let pressed = false, released = false;
  await page.route(url => url.pathname === `/api/issues/${taskId}`, async route => {
    if (route.request().method() !== "GET") return route.fallback();
    const response = await route.fetch(), task = await response.json();
    if (pressed && !released && task.interruption?.retryRefusal) {
      released = true;
      await json(await request.post(`/api/issues/${taskId}/tree-holds/${hold.id}/release`, { data: { reason: "The figures are there", metadata: { wakeAgents: false } } }));
    }
    await route.fulfill({ response, json: task });
  });
  await page.goto(`${root}/decisions?view=all`);
  const retry = page.getByRole("button", { name: /^Retry( run)?$/ }).first();
  await expect(retry).toBeVisible({ timeout: 30_000 });
  pressed = true;
  await retry.click();
  await expect(page.getByText(/^Retry is unavailable\. This task is on hold/).first()).toBeVisible();
  expect(released).toBe(true);
  expect(presses, "nothing was sent").toEqual([]);
  await page.screenshot({ path: info.outputPath("held.png") });
  // The next press is an ordinary one: first the warning, then the Retry.
  await retry.click();
  await expect(page.getByText(`${WORDS} Press Retry again to go on.`)).toBeVisible();
  expect(presses, "nothing has started yet").toEqual([]);
  await submit(() => retry.click());
});
});
}
