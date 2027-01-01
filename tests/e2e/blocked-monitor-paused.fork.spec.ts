import { randomUUID } from "node:crypto";
import fs from "node:fs";
import path from "node:path";
import { createRequire } from "node:module";
import { expect, test, type APIRequestContext, type APIResponse, type TestInfo } from "@playwright/test";

test.setTimeout(120_000);

async function json(response: APIResponse) {
  const body = await response.text();
  expect(response.ok(), `${response.status()} ${body}`).toBe(true);
  return JSON.parse(body);
}

async function fixture(request: APIRequestContext, testInfo: TestInfo) {
  const company = await json(await request.post("/api/companies", {
    data: { name: `Blocked checks ${randomUUID()}` },
  }));
  const log = testInfo.outputPath("wakes.jsonl");
  fs.writeFileSync(log, "");
  const agent = await json(await request.post(`/api/companies/${company.id}/agents`, {
    data: {
      name: "Monitor worker", role: "engineer", adapterType: "process",
      adapterConfig: { command: process.execPath, args: [path.resolve("tests/e2e/fixtures/recording-wake-adapter.mjs"), log] },
      runtimeConfig: { heartbeat: { enabled: false, wakeOnDemand: false } },
    },
  }));
  const url = `/api/companies/${company.id}/issues`;
  const book = async (title: string, nextCheckAt: string) => {
    const task = await json(await request.post(url, { data: {
      title, status: "in_progress", assigneeAgentId: agent.id,
      executionPolicy: { monitor: { nextCheckAt, notes: "Check deployment", serviceName: "fixture-deploy" } },
    } }));
    expect(task.monitorNextCheckAt).toBe(nextCheckAt);
    return task;
  };
  return {
    company, agent, book,
    async block(nextCheckAt: string) {
      const blocker = await json(await request.post(url, { data: { title: "Unfinished dependency", status: "todo" } }));
      const task = await book("Blocked deployment", nextCheckAt);
      const blocked = await json(await request.patch(`/api/issues/${task.id}`, { data: {
        status: "blocked", blockedByIssueIds: [blocker.id], unblockDescriptor: { owner: "board", action: "Check deployment" },
      } }));
      expect(blocked).toMatchObject({ status: "blocked", monitorNextCheckAt: nextCheckAt });
      return task;
    },
    async enable() {
      await json(await request.patch(`/api/agents/${agent.id}`, {
        data: { runtimeConfig: { heartbeat: { enabled: false, wakeOnDemand: true } } },
      }));
    },
    href: (task: { identifier: string }) => `/${company.issuePrefix}/issues/${task.identifier}`,
    wakes(task: { id: string }) {
      return fs.readFileSync(log, "utf8").split("\n").filter(Boolean).map(line => JSON.parse(line))
        .filter(wake => wake.taskId === task.id && wake.wakeReason === "issue_monitor_due");
    },
    async close() {
      await testInfo.attach("wakes", { path: log, contentType: "application/jsonl" });
      await json(await request.patch(`/api/companies/${company.id}`, { data: { status: "archived" } }));
    },
  };
}

test("a blocked task with an open dependency gets one automatic check and stays blocked", async ({ page, request }, testInfo) => {
  const f = await fixture(request, testInfo);
  try {
    const nextCheckAt = new Date(Date.now() + 20_000).toISOString();
    const task = await f.block(nextCheckAt);
    await f.enable();
    await page.goto(f.href(task));
    const note = page.getByRole("note").filter({ hasText: "fixture-deploy" }).first();
    await expect(note).toContainText("The agent will check once");
    await expect(page.getByText("Automatic checks paused")).toHaveCount(0);
    expect(f.wakes(task)).toHaveLength(0);
    await expect.poll(() => f.wakes(task), { timeout: 75_000 }).toHaveLength(1);
    expect(f.wakes(task)[0]).toMatchObject({ invocationSource: "automation", manualTrigger: false });
    expect(Date.parse(f.wakes(task)[0].recordedAt)).toBeGreaterThanOrEqual(Date.parse(nextCheckAt));
    expect(await json(await request.get(`/api/issues/${task.id}`))).toMatchObject({
      status: "blocked", monitorNextCheckAt: null, monitorAttemptCount: 1, blockedBy: [expect.objectContaining({ status: "todo" })],
    });
    await page.reload();
    await expect(page.getByTestId("issue-detail-header")).toBeVisible();
    await expect(note).toHaveCount(0);
    expect(f.wakes(task)).toHaveLength(1);
  } finally { await f.close(); }
});

test("an automatic check does not answer a person's outstanding request", async ({ page, request }, testInfo) => {
  const f = await fixture(request, testInfo);
  try {
    const task = await f.book("Copy review", new Date(Date.now() + 20_000).toISOString());
    const unblockDescriptor = { owner: "board", action: "Approve the text" };
    await json(await request.patch(`/api/issues/${task.id}`, { data: { status: "blocked", unblockDescriptor } }));
    await f.enable();
    await page.goto(f.href(task));
    await expect(page.getByRole("note").filter({ hasText: "will check once" }).first()).toBeVisible();
    await expect.poll(() => f.wakes(task), { timeout: 60_000 }).toHaveLength(1);
    const runId = f.wakes(task)[0].runId;
    await expect.poll(async () => (await json(await request.get(`/api/heartbeat-runs/${runId}`))).status).toBe("succeeded");
    expect(await json(await request.get(`/api/issues/${task.id}`))).toMatchObject({
      status: "blocked", unblockDescriptor, monitorNextCheckAt: null, monitorAttemptCount: 1,
    });
  } finally { await f.close(); }
});

test("Check now on a phone consumes a blocked task's check once", async ({ page, request }, testInfo) => {
  await page.setViewportSize({ width: 390, height: 844 });
  const f = await fixture(request, testInfo);
  try {
    const task = await f.block(new Date(Date.now() + 300_000).toISOString());
    await f.enable();
    await page.goto(f.href(task));
    const banner = page.getByRole("note").filter({ hasText: "will check once" }).first();
    await banner.getByRole("button", { name: "Check now" }).click();
    await expect.poll(() => f.wakes(task), { timeout: 30_000 }).toHaveLength(1);
    expect(f.wakes(task)[0]).toMatchObject({ triggerDetail: "manual", manualTrigger: true });
    expect(await json(await request.get(`/api/issues/${task.id}`))).toMatchObject({
      status: "blocked", monitorNextCheckAt: null, monitorAttemptCount: 1,
    });
  } finally { await f.close(); }
});

for (const reason of ["stopped", "recovery"] as const) {
  test(`the task explains a saved check waiting on ${reason}`, async ({ page, request }, testInfo) => {
    const f = await fixture(request, testInfo);
    const config = JSON.parse(fs.readFileSync(process.env.PAPERCLIP_E2E_SERVER_CONFIG!, "utf8"));
    const postgres = createRequire(path.resolve("packages/db/package.json"))("postgres");
    const sql = postgres(config.database.connectionString, { max: 1 });
    try {
      const at = new Date(Date.now() + 300_000).toISOString();
      const task = await f.block(at);
      // Restore a prior stopped or interrupted run on the throwaway server.
      const run = randomUUID();
      await sql`insert into heartbeat_runs
        (id, company_id, agent_id, scope_kind, issue_id, context_snapshot, status, error_code, finished_at, result_json)
        values (${run}, ${f.company.id}, ${f.agent.id}, 'issue', ${task.id}, ${sql.json({ issueId: task.id })},
          ${reason === "stopped" ? "cancelled" : "interrupted"}, ${reason === "stopped" ? "cancelled" : "process_lost"},
          now(), ${reason === "stopped" ? sql.json({ personStop: { userId: "local-board", requestedAt: new Date().toISOString() } }) : null})`;
      if (reason === "recovery") {
        await sql`insert into issue_recovery_actions
          (company_id, source_issue_id, kind, status, owner_type, cause, fingerprint, evidence, next_action)
          values (${f.company.id}, ${task.id}, 'active_run_watchdog', 'active', 'board',
            'legacy_execution_requires_reconciliation', ${run}, ${sql.json({ runId: run })}, 'Inspect the interrupted execution.')`;
      }
      if (reason === "stopped") await page.setViewportSize({ width: 390, height: 844 });
      await page.goto(f.href(task));
      const message = reason === "stopped" ? "The last run was stopped" : "The previous run needs recovery";
      await expect(page.getByRole("note").filter({ hasText: message }).first()).toBeVisible();
      await expect(page.getByRole("button", { name: "Check now" })).toHaveCount(0);
      expect(await json(await request.get(`/api/issues/${task.id}`))).toMatchObject({ monitorNextCheckAt: at });
    } finally {
      await sql.end();
      await f.close();
    }
  });
}

test("a paused task keeps its check while an in-progress control fires", async ({ page, request }, testInfo) => {
  const f = await fixture(request, testInfo);
  try {
    const nextCheckAt = new Date(Date.now() + 20_000).toISOString();
    const task = await f.block(nextCheckAt);
    const { hold } = await json(await request.post(`/api/issues/${task.id}/tree-holds`, { data: { mode: "pause" } }));
    const probe = await f.book("Scheduler control", nextCheckAt);
    await f.enable();
    await page.goto(f.href(task));
    await expect(page.getByRole("note").filter({ hasText: "This task is paused" }).first()).toBeVisible();
    await expect(page.getByRole("button", { name: "Check now" })).toHaveCount(0);
    await expect.poll(() => f.wakes(probe), { timeout: 75_000 }).toHaveLength(1);
    expect(f.wakes(task)).toHaveLength(0);
    expect(await json(await request.get(`/api/issues/${task.id}`))).toMatchObject({
      status: "blocked", monitorNextCheckAt: nextCheckAt, monitorAttemptCount: 0,
    });
    await json(await request.post(`/api/issues/${task.id}/tree-holds/${hold.id}/release`, { data: {} }));
    await expect.poll(() => f.wakes(task), { timeout: 40_000 }).toHaveLength(1);
    expect(f.wakes(task)[0]).toMatchObject({ invocationSource: "automation", manualTrigger: false });
  } finally { await f.close(); }
});
