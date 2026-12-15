import { expect, test, type APIResponse, type Response } from "@playwright/test";

/**
 * A second window open on a parent task redraws a subtask card's
 * new status within a couple of seconds of the change, even while other company
 * activity keeps the ambient (company-wide list) refresh lane busy.
 */
async function json<T = any>(response: APIResponse): Promise<T> {
  expect(response.ok(), await response.text()).toBe(true);
  return response.json() as Promise<T>;
}

test("a parent task's other window shows a subtask's new status within 2 s while the company is busy", async ({ browser, request }) => {
  const company = await json(await request.post("/api/companies", { data: { name: `Subtask Live ${Date.now()}` } }));
  const parent = await json(await request.post(`/api/companies/${company.id}/issues`, {
    data: { title: "Parent task", status: "todo" },
  }));
  const child = await json(await request.post(`/api/companies/${company.id}/issues`, {
    data: { title: "Child subtask", status: "backlog", parentId: parent.id },
  }));
  const other = await json(await request.post(`/api/companies/${company.id}/issues`, {
    data: { title: "Unrelated busy task", status: "todo" },
  }));

  const watcher = await (await browser.newContext()).newPage();
  // The page's subtask list (the source of its subtask cards) loads with the child in it.
  const loaded = watcher.waitForResponse(async (response) => response.url().includes(`descendantOf=${parent.id}`) && response.ok()
    && (await response.json().catch(() => []) as Array<{ id: string }>).some((row) => row.id === child.id), { timeout: 30_000 });
  await watcher.goto(`/${company.issuePrefix}/issues/${parent.identifier}`);
  await loaded;
  // Let boot-time reads and the first live refreshes pass.
  await watcher.waitForTimeout(12_000);

  // Other company activity (as during a live run) flushes the ambient lane once...
  await json(await request.patch(`/api/issues/${other.id}`, { data: { title: `Unrelated busy task ${Date.now()}` } }));
  await watcher.waitForTimeout(1_500);

  // ...then the subtask changes. The watcher's subtask list must carry the new status promptly.
  const changed = (response: Response) => response.url().includes(`descendantOf=${parent.id}`) && response.ok();
  const seen = watcher.waitForResponse(async (response) => {
    if (!changed(response)) return false;
    const rows = await response.json().catch(() => []) as Array<{ id: string; status: string }>;
    return rows.some((row) => row.id === child.id && row.status === "todo");
  }, { timeout: 20_000 });
  const started = Date.now();
  await json(await request.patch(`/api/issues/${child.id}`, { data: { status: "todo" } }));
  await seen;
  const staleMs = Date.now() - started;
  console.log(`SUBTASK_STALE_MS=${staleMs}`);
  expect(staleMs).toBeLessThan(2_000);
});
