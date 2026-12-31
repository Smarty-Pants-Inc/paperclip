import { randomUUID } from "node:crypto";
import { readFile } from "node:fs/promises";
import { createRequire } from "node:module";
import path from "node:path";
import { expect, test, type APIResponse } from "@playwright/test";
import { setup } from "./agent-chat.shared";

interface Run {
  id: string;
  status: string;
  startedAt: string | null;
  retryOfRunId: string | null;
  errorCode: string | null;
  execution: { successorRunId: string | null };
}

async function json<T>(response: APIResponse): Promise<T> {
  expect(response.ok(), `${response.status()} ${response.url()}`).toBe(true);
  return response.json();
}

// Seed only the starting history in the suite's throwaway database. The
// server owns the due time change, gate decision, cancellation and dispatch.
async function seedWaitingRetry(companyId: string, agentId: string, issueId: string, { offList = false, failedStart = false } = {}) {
  const config = JSON.parse(await readFile(process.env.PAPERCLIP_E2E_SERVER_CONFIG!, "utf8"));
  const postgres = createRequire(path.resolve("packages/db/package.json"))("postgres");
  const sql = postgres(config.database.connectionString, { max: 1 });
  const failedId = randomUUID();
  const waitingId = randomUUID();
  try {
    await sql`
      with wake as (
        insert into agent_wakeup_requests (
          company_id, agent_id, run_id, source, trigger_detail, reason, requested_by_actor_type, payload
        ) values (
          ${companyId}, ${agentId}, ${waitingId}, 'automation', 'system', 'transient_failure_retry',
          'system', ${sql.json({ issueId, retryOfRunId: failedId })}
        ) returning id
      ), attempts as (
        insert into heartbeat_runs (
          id, company_id, agent_id, scope_kind, issue_id, responsible_user_id, invocation_source,
          trigger_detail, status, context_snapshot, created_at, finished_at, error_code,
          retry_of_run_id, scheduled_retry_at, scheduled_retry_attempt, scheduled_retry_reason, wakeup_request_id, result_json
        ) values
          (${failedId}, ${companyId}, ${agentId}, 'issue', ${issueId}, 'local-board', 'assignment',
           'system', 'failed', ${sql.json({ issueId })}, now() - interval '60 seconds', now(), 'adapter_failed',
           null, null, 0, null, null, ${failedStart ? sql.json({ executionRecovery: { kind: "bootstrap", providerWorkStarted: false } }) : null}),
          (${waitingId}, ${companyId}, ${agentId}, 'issue', ${issueId}, 'local-board', 'automation',
           'system', 'scheduled_retry', ${sql.json({ issueId, retryOfRunId: failedId })}, now(), null, null,
           ${failedId}, now() + interval '1 hour', 1, 'transient_failure', (select id from wake), null)
        returning id, status
      )
      update issues set assignee_agent_id = ${agentId}, status = 'in_progress',
        execution_run_id = (select id from attempts where status = 'scheduled_retry')
      where company_id = ${companyId} and id = ${issueId}
    `;
    // Put the failure beyond the agent's latest 50 runs for the deep link.
    if (offList) {
      await sql`
        insert into heartbeat_runs (company_id, agent_id, status, created_at, finished_at)
        select ${companyId}, ${agentId}, 'succeeded', now() - interval '30 seconds', now()
        from generate_series(1, 50)
      `;
    }
    return { failedId, waitingId };
  } finally {
    await sql.end();
  }
}

for (const width of [1280, 390]) {
  test(`Stop on a failed start offers Retry on the task at ${width}px`, async ({ page, request }) => {
    await page.setViewportSize({ width, height: 844 });
    const f = await setup(request);
    try {
      const task = await json<{ id: string; identifier: string }>(await request.post(`/api/companies/${f.company.id}/issues`, {
        data: { title: "Process the request", status: "backlog" },
      }));
      const { failedId, waitingId } = await seedWaitingRetry(f.company.id, f.agent.id, task.id, { failedStart: true });
      const stop = await request.post(`/api/heartbeat-runs/${failedId}/cancel`);
      expect(stop.status()).toBe(200);
      expect(await json<Run>(await request.get(`/api/heartbeat-runs/${waitingId}`))).toMatchObject({ status: "cancelled", startedAt: null });
      await page.goto(`/${f.company.issuePrefix}/issues/${task.identifier}`);
      await expect(page.getByRole("status", { name: "Task status" })).toContainText("Send a message or press Retry to continue.");
      const retry = page.waitForResponse(response => new URL(response.url()).pathname === `/api/issues/${task.id}/retry`
        && response.request().method() === "POST");
      await page.getByTestId("task-execution-retry").click();
      expect((await retry).status()).toBe(202);
    } finally {
      await f.restore();
    }
  });
}

for (const [action, outcome] of [
  ["dependency", "offers Retry when a dependency cancels its waiting retry"],
  ["start", "keeps Retry hidden when its waiting retry runs"],
  ["stop", "offers Retry after Stop even outside the recent run list"],
] as const) {
  test(`an open failed run ${outcome}`, async ({ page }, testInfo) => {
    test.setTimeout(180_000);
    const api = page.request;
    const company = await json<{ id: string; issuePrefix: string }>(
      await api.post("/api/companies", { data: { name: `Retry journey ${randomUUID()}` } }),
    );
    const root = `/api/companies/${company.id}`;
    const agent = await json<{ id: string }>(await api.post(`${root}/agents`, { data: {
      name: "Process worker", role: "engineer", adapterType: "process", adapterConfig: { command: "/usr/bin/true" },
      runtimeConfig: { heartbeat: { enabled: false, wakeOnDemand: true } },
    } }));
    const task = await json<{ id: string }>(await api.post(`${root}/issues`, { data: {
      title: "Process the request", status: "backlog",
    } }));
    const offList = action === "stop";
    const { failedId, waitingId } = await seedWaitingRetry(company.id, agent.id, task.id, { offList });
    const detail = async (id: string) => json<Run>(await api.get(`/api/heartbeat-runs/${id}`));
    const hydrated = page.waitForResponse(response =>
      new URL(response.url()).pathname === `/api/heartbeat-runs/${failedId}` && response.ok());
    const recent = page.waitForResponse(response =>
      new URL(response.url()).pathname === `${root}/heartbeat-runs` && response.ok());
    const connected = page.waitForEvent("websocket", ws => new URL(ws.url()).pathname.endsWith("/events/ws"))
      .then(ws => ws.waitForEvent("framereceived"));
    await page.goto(`/${company.issuePrefix}/agents/${agent.id}/runs/${failedId}`);
    const [runResponse, listResponse] = await Promise.all([hydrated, recent, connected]);
    expect(await runResponse.json()).toMatchObject({ status: "failed", execution: { successorRunId: waitingId } });
    expect((await listResponse.json() as Run[]).some(run => run.id === failedId)).toBe(!offList);
    const inspect = page.getByRole("button", { name: "Inspect run", exact: true });
    const retry = page.getByRole("button", { name: "Retry", exact: true });
    await expect(inspect).toBeVisible();
    await expect(retry).toBeHidden();
    expect(await detail(waitingId)).toMatchObject({ status: "scheduled_retry", retryOfRunId: failedId });
    const opened = page.url();
    const documentStart = await page.evaluate(() => performance.timeOrigin);
    console.log(`${opened} — waiting for ${waitingId}, Retry hidden, listed=${!offList}`);
    await page.screenshot({ path: testInfo.outputPath("waiting.png") });

    // Either the button or the cancellation notice can come and go between
    // two reads. Watch from before the first action through the live update.
    const observed = await page.evaluateHandle(() => {
      let retrySeen = false;
      let cancellationNotice = false;
      const watch = new MutationObserver(() => {
        retrySeen ||= Array.from(document.querySelectorAll("button"))
          .some(button => button.textContent?.trim() === "Retry" && button.getClientRects().length > 0);
        cancellationNotice ||= Array.from(document.querySelectorAll('aside[aria-live] li p'))
          .some(line => line.textContent?.endsWith(" run cancelled"));
      });
      watch.observe(document.body, { childList: true, subtree: true, characterData: true });
      return () => { watch.disconnect(); return { retrySeen, cancellationNotice }; };
    });

    if (action === "dependency") {
      const blocker = await json<{ id: string }>(await api.post(`${root}/issues`, { data: {
        title: "Required first", status: "todo",
      } }));
      await json(await api.fetch(`/api/issues/${task.id}`, { method: "PATCH", data: { blockedByIssueIds: [blocker.id] } }));
    }

    await json(await api.post(action === "stop"
      ? `/api/heartbeat-runs/${waitingId}/cancel`
      : `/api/issues/${task.id}/scheduled-retry/retry-now`));
    await expect.poll(async () => (await detail(waitingId)).status, { timeout: 90_000 })
      .toBe(action === "start" ? "succeeded" : "cancelled");
    const attempt = await detail(waitingId);
    const successor = (await detail(failedId)).execution.successorRunId;
    console.log(`retry=${attempt.status} started=${attempt.startedAt} code=${attempt.errorCode} successor=${successor}`);
    if (action !== "start") {
      expect(attempt.startedAt).toBeNull();
      if (action === "dependency") expect(attempt.errorCode).toBe("issue_dependencies_blocked");
      expect(successor).toBeNull();
      await expect(retry).toBeVisible({ timeout: 30_000 });
      await expect(retry).toBeEnabled();
      if (action === "dependency") {
        await expect(page.getByRole("link").filter({ hasText: waitingId.slice(0, 8) }))
          .toContainText("Scheduled retry suppressed", { timeout: 30_000 });
      }
    } else {
      expect(attempt.startedAt).not.toBeNull();
      expect(successor).toBe(waitingId);
      await expect(page.getByTestId("recovered-attempt-notice")).toBeVisible();
      await expect(retry).toBeHidden();
    }
    const seen = await observed.evaluate(read => read());
    console.log(`action=${action} Retry seen=${seen.retrySeen} cancellation notice=${seen.cancellationNotice}`);
    expect(seen.retrySeen).toBe(action !== "start");
    expect(seen.cancellationNotice).toBe(action === "stop");
    await expect(inspect).toBeVisible();
    await expect(page).toHaveURL(opened);
    expect(await page.evaluate(() => performance.timeOrigin)).toBe(documentStart);
    await page.screenshot({ path: testInfo.outputPath("settled.png") });
  });
}
