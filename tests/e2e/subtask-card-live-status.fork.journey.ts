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
  const descendants = (response: Response) => response.url().includes(`descendantOf=${parent.id}`) && response.ok();
  // The page's subtask list (the source of its subtask cards) loads with the child in it, and the live socket is open.
  const loaded = watcher.waitForResponse(async (response) => descendants(response)
    && (await response.json().catch(() => []) as Array<{ id: string }>).some((row) => row.id === child.id), { timeout: 30_000 });
  // The first-frame listener is installed as soon as the socket opens, before navigation can deliver it.
  const firstFrame = watcher.waitForEvent("websocket", { timeout: 30_000 })
    .then((ws) => ws.waitForEvent("framereceived", { timeout: 30_000 }));
  await watcher.goto(`/${company.issuePrefix}/issues/${parent.identifier}`);
  await Promise.all([loaded, firstFrame]);

  // Other company activity (as during a live run) makes the watcher's company-wide refresh lane flush once:
  // its spaced refresh re-reads the subtask list too.
  const busy = watcher.waitForResponse(descendants, { timeout: 30_000 });
  await json(await request.patch(`/api/issues/${other.id}`, { data: { title: `Unrelated busy task ${Date.now()}` } }));
  await busy;

  // ...then the subtask changes. The watcher's subtask list must carry the new status promptly.
  const seen = watcher.waitForResponse(async (response) => {
    if (!descendants(response)) return false;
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
