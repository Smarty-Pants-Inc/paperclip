import path from "node:path";
import { expect, test, type APIRequestContext, type Page } from "@playwright/test";
import { json } from "./agent-chat.shared";

test.setTimeout(180_000);

async function setup(request: APIRequestContext) {
  const company = await json(await request.post("/api/companies", { data: { name: `Answered question ${Date.now()}` } }));
  const agent = await json(await request.post(`/api/companies/${company.id}/agents`, { data: {
    name: "Planner", adapterType: "process",
    adapterConfig: { command: process.execPath, args: [path.resolve("tests/e2e/fixtures/question-review-agent.mjs")], graceSec: 1 },
    runtimeConfig: { heartbeat: { enabled: false, wakeOnDemand: true } },
  } }));
  const runs = async (): Promise<{ status: string; contextSnapshot: { issueId?: string } }[]> =>
    json(await request.get(`/api/companies/${company.id}/heartbeat-runs?agentId=${agent.id}`));
  const runsOf = async (taskId: string) => (await runs()).filter((run) => run.contextSnapshot.issueId === taskId);
  /** What the Inbox feed says about this task's review: "stalled", another state, or nothing. */
  const review = async (taskId: string): Promise<string | undefined> => {
    const feed = await json(await request.get(`/api/companies/${company.id}/attention?all=true`));
    return feed.items.find((item: any) => item.sourceKind === "review" && item.subject.id === taskId)?.subject.metadata.reviewAttentionState;
  };
  /** A task that the agent has asked a question on, with its card open in the person's Inbox. */
  const ask = async (page: Page, title: string) => {
    const task = await json(await request.post(`/api/companies/${company.id}/issues`, { data: { title, status: "todo", assigneeAgentId: agent.id } }));
    await expect.poll(async () => (await runsOf(task.id)).map((run) => run.status), { timeout: 60_000 }).toEqual(["succeeded"]);
    await page.goto(`/${company.issuePrefix}/decisions`);
    await page.getByText("Move it to the hall", { exact: true }).click({ timeout: 30_000 });
    return task.id as string;
  };
  return { agent, ask, review, runsOf };
}

// The answer is saved a moment before it becomes the agent's wake. In between, the task's next run is on its way.
test("after an answer, the Inbox never calls the task a stalled review", async ({ page, request }) => {
  const f = await setup(request);
  for (const title of ["Lantern walk", "Street supper", "Seed swap"]) {
    const taskId = await f.ask(page, title);
    await page.evaluate(() => {
      const look = () => { if (document.body.innerText.includes("Review stalled")) (window as any).__stalled = true; };
      new MutationObserver(look).observe(document.body, { childList: true, subtree: true, characterData: true });
    });
    const pageRead = page.waitForResponse((r) => r.request().method() === "GET" && r.url().includes("/attention"));
    await page.getByRole("button", { name: /^Submit/ }).click();
    const feed: (string | undefined)[] = [];
    await expect.poll(async () => {
      feed.push(await f.review(taskId));
      return (await f.runsOf(taskId)).length;
    }, { intervals: [0], timeout: 30_000 }).toBe(2);
    await pageRead;
    await expect.poll(async () => (await f.runsOf(taskId)).map((run) => run.status), { timeout: 30_000 }).toEqual(["succeeded", "succeeded"]);
    expect.soft(feed, `the Inbox feed after the answer on "${title}"`).not.toContain("stalled");
    expect.soft(await page.evaluate(() => (window as any).__stalled), `the page after the answer on "${title}"`).toBeUndefined();
  }
});

// An answer that cannot wake the agent moves nothing, so the person must still be told.
test("an answer that cannot wake the agent leaves the review stalled", async ({ page, request }) => {
  const f = await setup(request);
  const taskId = await f.ask(page, "Lantern walk");
  await json(await request.patch(`/api/agents/${f.agent.id}`, { data: { runtimeConfig: { heartbeat: { enabled: false, wakeOnDemand: false } } } }));
  await page.getByRole("button", { name: /^Submit/ }).click();
  await expect.poll(() => f.review(taskId), { timeout: 30_000 }).toBe("stalled");
  await expect(page.getByText("Review stalled")).toBeVisible({ timeout: 30_000 });
});
