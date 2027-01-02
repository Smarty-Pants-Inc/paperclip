import { randomUUID } from "node:crypto";
import fs from "node:fs";
import { createRequire } from "node:module";
import path from "node:path";
import { expect, test, type APIRequestContext, type APIResponse, type Page } from "@playwright/test";

// What a person reads while an agent waits: for a place on a model, for its next try, for its next turn, or for a check it
// has booked. The server, the database, the Runner and the pages are real; only the model is a script.
// Three waits would take minutes or a limit of the real provider to come about. Their beginning is written into the
// throwaway database, and the server reads it and tells the page.

const SIZES = { computer: { width: 1280, height: 900 }, phone: { width: 390, height: 844 } };
const CONTINUES = "The agent will continue.";
const CHECK = "You can write any time";

async function json<T = any>(answer: APIResponse | Promise<APIResponse>): Promise<T> {
  const response = await answer;
  expect(response.ok(), `${new URL(response.url()).pathname}: ${response.status()}`).toBe(true);
  return response.json();
}

async function database<T>(use: (sql: any) => Promise<T>): Promise<T> {
  const { database: { connectionString } } = JSON.parse(fs.readFileSync(process.env.PAPERCLIP_E2E_SERVER_CONFIG!, "utf8"));
  const sql = createRequire(path.resolve("packages/db/package.json"))("postgres")(connectionString, { max: 1 });
  try { return await use(sql); } finally { await sql.end(); }
}

async function printShop(request: APIRequestContext) {
  await json(request.patch("/api/instance/settings/experimental", { data: { enableAgentChat: true, enableClassicTaskInterface: false, enableNativeRunner: true } }));
  const company = await json(request.post("/api/companies", { data: { name: `Print shop ${randomUUID().slice(0, 8)}` } }));
  const root = `/api/companies/${company.id}`;
  const hire = async (name: string, more: object) => {
    const made = await json(request.post(`${root}/agents`, { data: { name, ...more } }));
    await expect.poll(async () => (await json(request.get(`/api/agents/${made.id}`))).status, { message: `${name} is ready`, timeout: 60_000 }).toBe("idle");
    const { token } = await json(request.post(`/api/agents/${made.id}/keys`, { data: { name: "task tool" } }));
    return { id: made.id as string, headers: { authorization: `Bearer ${token}` } };
  };
  return {
    id: company.id as string,
    at: (to: string) => `/${company.issuePrefix}/${to}`,
    /** An agent in the real Runner. Its model works on until it is stopped. */
    agent: (name: string) => hire(name, { adapterType: "paperclip_runner", adapterConfig: { provider: "codex", model: "gpt-5.1-codex-mini" },
      runtimeConfig: { heartbeat: { enabled: false, wakeOnDemand: true, maxConcurrentRuns: 1 } } }),
    /** An agent that nobody can start: what is written into the database about it stays as it is. */
    quietAgent: (name: string) => hire(name, { adapterType: "process", adapterConfig: { command: "/usr/bin/true" },
      runtimeConfig: { heartbeat: { enabled: false, wakeOnDemand: false } } }),
    task: (data: object, headers?: Record<string, string>) => json(request.post(`${root}/issues`, { headers, data: { status: "todo", ...data } })),
    project: (name: string) => json(request.post(`${root}/projects`, { data: { name } })),
    runs: async (who: { id: string }): Promise<Array<{ id: string; status: string }>> =>
      (await json(request.get(`${root}/heartbeat-runs`))).filter((run: any) => run.agentId === who.id),
  };
}

test("a task that waits for a place on a model says so wherever the person sees it", async ({ page, request }, info) => {
  const shop = await printShop(request);
  const limit = (gpt: number | null) => json(request.patch("/api/instance/settings/general", { data: { runSlotsByModel: { gpt } } }));
  // One agent is named like the model. Only agents' own requests wait for a place; what a person asks for starts at once.
  const robin = await shop.agent("Robin"), gpt = await shop.agent("GPT"), wren = await shop.agent("Wren");
  const statuses = async (who: { id: string }) => (await shop.runs(who)).map(run => run.status);
  try {
    await shop.task({ title: "Print the leaflets", assigneeAgentId: gpt.id }, robin.headers);
    await expect.poll(() => statuses(gpt), { timeout: 60_000 }).toEqual(["running"]);
    await limit(1);
    const project = await shop.project("Spring");
    const hand = async (title: string, to: { id: string }) => {
      const task = await shop.task({ title, projectId: project.id });
      const [working] = (await shop.runs(gpt)).filter(run => run.status === "running");
      await json(request.patch(`/api/issues/${task.id}`, { headers: { ...gpt.headers, "x-paperclip-run-id": working!.id }, data: { assigneeAgentId: to.id } }));
      return task;
    };
    const folding = await hand("Fold the leaflets", wren);
    await expect.poll(() => statuses(wren)).toEqual(["queued"]);
    const poster = await hand("Print the poster", gpt);
    await expect.poll(() => statuses(gpt)).toEqual(expect.arrayContaining(["running", "queued"]));

    const WAITS = "Waiting for a free place on GPT";
    const row = (title: string) => page.getByRole("main").locator("a, [role=listitem], li, [data-slot]").filter({ hasText: title }).filter({ hasText: WAITS }).first();
    for (const [size, viewport] of Object.entries(SIZES)) await test.step(size, async () => {
      await page.setViewportSize(viewport);
      await page.goto(shop.at(`issues/${folding.identifier}`));
      await expect(page.getByTestId("issue-header-waiting")).toContainText(WAITS);
      await page.screenshot({ path: info.outputPath(`task-${size}.png`) });
      for (const to of ["inbox/mine", `projects/${project.urlKey}/issues`]) {
        await page.goto(shop.at(to));
        await expect(row("Fold the leaflets")).toBeVisible();
        // The other task waits for its agent, who has the name of the model.
        await expect(page.getByText("Print the poster").first()).toBeVisible();
        await expect(page.getByText(WAITS)).toHaveCount(1);
        await page.screenshot({ path: info.outputPath(`${to.split("/")[0]}-${size}.png`) });
      }
    });
    await page.setViewportSize(SIZES.computer);
    await page.getByRole("button", { name: "Board view" }).click();
    await expect(page.getByText(WAITS)).toHaveCount(1);
    await expect(page.getByText("Live", { exact: true })).toHaveCount(0);
    await page.screenshot({ path: info.outputPath("board.png") });
    await page.goto(shop.at(`issues/${poster.identifier}`));
    await expect(page.getByText("Waiting for GPT").first()).toBeVisible();
    await expect(page.getByText(WAITS)).toHaveCount(0);

    await page.goto(shop.at(`projects/${project.urlKey}/issues`));
    await expect(page.getByText(WAITS)).toHaveCount(1);
    await limit(null);
    await expect.poll(() => statuses(wren), { message: "a free place starts it", timeout: 60_000 }).toEqual(["running"]);
    await expect(page.getByText(WAITS)).toHaveCount(0);
  } finally { await limit(null); }
});

test("a reply that broke off says that it goes on, and when", async ({ page, request }, info) => {
  const shop = await printShop(request);
  const robin = await shop.agent("Robin");
  await page.clock.install();
  await page.goto(shop.at(`chats/${robin.id}`));
  await page.getByTestId("task-chat-composer-input").last().locator('[contenteditable="true"],textarea').first().fill("Is there paper left?");
  await page.getByTestId("task-chat-composer-send").click();
  await expect(page.getByText("Working on it.")).toBeVisible({ timeout: 60_000 });
  const [run] = await shop.runs(robin);
  const line = page.getByTestId("task-chat-status-line");
  /** The server's own record of a reply that broke off and is tried again. */
  const nextTry = async (seconds: number) => {
    const at = await database(async sql => (await sql`update native_run_finalizations set phase = 'retryable_failure',
      next_attempt_at = now() + ${seconds} * interval '1 second' where run_id = ${run!.id} returning next_attempt_at`)[0].next_attempt_at as Date);
    await page.reload();
    return page.evaluate(time => new Date(time).toLocaleTimeString([], { hour: "numeric", minute: "2-digit" }), at.toISOString());
  };
  for (const [size, viewport] of Object.entries(SIZES)) await test.step(size, async () => {
    await page.setViewportSize(viewport);
    const hour = await nextTry(10 * 60);
    await expect(line).toContainText(`${CONTINUES} Next try at ${hour}.`);
    await expect(line).not.toContainText(/Starting|Getting ready|Writing/);
    await page.screenshot({ path: info.outputPath(`next-try-${size}.png`) });
    await nextTry(50);
    await expect(line).toContainText(CONTINUES);
    await expect(line).not.toContainText("Next try at");
  });
  // The page stays open, and the time comes.
  await page.clock.fastForward(60_000);
  await expect(line).toBeVisible();
  await expect(line).not.toContainText(CONTINUES);
});

/** A turn that has ended, and the next one that the server has planned for it. */
async function planNext(companyId: string, agentId: string, taskId: string, reason: string, ended: "succeeded" | "failed") {
  const before = randomUUID(), next = randomUUID();
  await database(async sql => {
    const context = sql.json({ issueId: taskId, retryOfRunId: before });
    const [{ id: wake }] = await sql`insert into agent_wakeup_requests (company_id, agent_id, run_id, source, trigger_detail, reason, requested_by_actor_type, payload)
      values (${companyId}, ${agentId}, ${next}, 'automation', 'system', ${reason}, 'system', ${context}) returning id`;
    await sql`insert into heartbeat_runs (id, company_id, agent_id, scope_kind, issue_id, responsible_user_id, invocation_source, trigger_detail, status,
        context_snapshot, created_at, started_at, finished_at, error_code, retry_of_run_id, scheduled_retry_at, scheduled_retry_attempt, scheduled_retry_reason, wakeup_request_id)
      values (${before}, ${companyId}, ${agentId}, 'issue', ${taskId}, 'local-board', 'assignment', 'system', ${ended},
        ${sql.json({ issueId: taskId })}, now() - interval '60 seconds', now() - interval '50 seconds', now(), ${ended === "failed" ? "adapter_failed" : null}, null, null, 0, null, null),
      (${next}, ${companyId}, ${agentId}, 'issue', ${taskId}, 'local-board', 'automation', 'system', 'scheduled_retry',
        ${context}, now(), null, null, null, ${before}, now() + interval '1 hour', 1, ${reason}, ${wake})`;
    await sql`update issues set assignee_agent_id = ${agentId}, status = 'in_progress', execution_run_id = ${next} where id = ${taskId}`;
  });
}

for (const [size, viewport] of Object.entries(SIZES)) test.describe(size, () => {
  test.use({ viewport });
  const strip = (page: Page) => page.getByTestId("issue-monitor-composer-strip");

  test("a planned next turn is one calm line, a failure keeps its clock", async ({ page, request }, info) => {
    const shop = await printShop(request);
    const robin = await shop.quietAgent("Robin");
    const open = async (reason: string, ended: "succeeded" | "failed") => {
      const task = await shop.task({ title: `After ${reason}`, status: "backlog" });
      await planNext(shop.id, robin.id, task.id, reason, ended);
      await page.goto(shop.at(`issues/${task.identifier}`));
      return task;
    };
    const main = page.getByRole("main");
    await open("pi_tool_call_limit_reached", "succeeded");
    await expect(main.getByText(CONTINUES)).toHaveCount(1);
    await expect(main).not.toContainText(/Retry scheduled|Trying again at|Attempt 1|Resumes in/);
    await expect(main.getByRole("button", { name: "Check now" })).toHaveCount(0);
    await page.screenshot({ path: info.outputPath("continues.png") });
    // A pause takes the promise back.
    const actions = page.getByRole("button", { name: "More task actions", exact: true });
    await actions.focus();
    await actions.press("Enter");
    await page.getByRole("button", { name: "Pause work", exact: true }).click();
    await expect(page.getByTestId("paused-composer-takeover")).toBeVisible();
    await expect(main.getByText(CONTINUES)).toHaveCount(0);

    await open("transient_failure", "failed");
    await expect(main).toContainText("Trying again at");
    await expect(strip(page)).toContainText("Attempt 1");
    await expect(strip(page).getByRole("button", { name: "Check now" })).toBeEnabled();
    await expect(main.getByText(CONTINUES)).toHaveCount(0);
  });

  test("a booked check stays out of a conversation, but not when it needs somebody", async ({ page, request }, info) => {
    const shop = await printShop(request);
    const robin = await shop.quietAgent("Robin");
    const talk = async (title: string, monitor?: object) => {
      const task = await shop.task({ title, status: "backlog", assigneeAgentId: robin.id });
      await database(sql => sql`update issues set status = 'in_progress' where id = ${task.id}`);
      if (monitor) {
        await json(request.patch(`/api/issues/${task.id}`, { data: { executionPolicy: { monitor: {
          nextCheckAt: new Date(Date.now() + 3 * 3_600_000).toISOString(), scheduledBy: "board", ...monitor } } } }));
      }
      await json(request.post(`/api/issues/${task.id}/comments`, { data: { body: "How is it going?" } }));
      return task;
    };
    const open = async (task: { identifier: string }) => {
      await page.goto(shop.at(`issues/${task.identifier}`));
      await expect(page.getByText("How is it going?")).toBeVisible();
    };
    const plain = await talk("An ordinary check", {});
    await open(plain);
    await expect(strip(page)).toContainText(CHECK);
    // From here on it's the agent's own booking.
    const byAgent = (task: { id: string }) => database(sql => sql`update issues set monitor_scheduled_by = 'assignee',
      execution_policy = jsonb_set(execution_policy, '{monitor,scheduledBy}', '"assignee"') where id = ${task.id}`);
    await byAgent(plain);
    await open(plain);
    await expect(strip(page)).toHaveCount(0);
    await expect(page.getByText(CHECK)).toHaveCount(0);
    await page.screenshot({ path: info.outputPath("talking.png") });

    const quota = await talk("A provider's limit", { serviceName: "AI provider quota" });
    await byAgent(quota);
    await open(quota);
    await expect(strip(page)).toContainText("AI provider quota");

    await database(sql => sql`update issues set status = 'blocked' where id = ${plain.id}`);
    await open(plain);
    await expect(strip(page)).toContainText("Automatic checks paused");

    const busy = await talk("Somebody else has the files");
    await planNext(shop.id, robin.id, busy.id, "workspace_busy", "succeeded");
    await open(busy);
    await expect(strip(page)).toContainText("Waiting for workspace");

    // The page's own clock goes past the time of the check. The server's doesn't, so the check has not begun.
    const late = await talk("A check that is late", { nextCheckAt: new Date(Date.now() + 10 * 60_000).toISOString() });
    await byAgent(late);
    await page.clock.install();
    await open(late);
    await expect(strip(page)).toHaveCount(0);
    await page.clock.fastForward(12 * 60_000);
    await expect(strip(page)).toContainText("Overdue by");
  });
});
