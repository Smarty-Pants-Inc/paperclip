import { randomUUID } from "node:crypto";
import { mkdir, writeFile } from "node:fs/promises";
import { dirname } from "node:path";
import { expect, test } from "@playwright/test";
import { json, send, setup } from "./agent-chat.shared";

test.setTimeout(180_000);

// A person blocks a task, or moves it to the backlog, while a message on it still waits for the agent. The message then waits until the
// task is open again, which can take days, so the page says that under it: on the open page, once the agent is free, and after a reload.
// It goes when the message goes out.
const BLOCK = { status: "blocked", unblockDescriptor: { owner: "board", action: "Wait for the figures from the bank." } };
const WORDS = "Please add April.";

for (const [place, aside, LINE] of [
  ["on a task that is blocked, while the agent is busy elsewhere", BLOCK, "Your message waits: the task is set to Blocked."],
  ["in a chat that is moved to the backlog, while the agent is paused", { status: "backlog" }, "Your message waits: the task is in the backlog."],
] as const) {
  test(`the writer of a waiting message reads what it waits for: ${place}`, async ({ page, request }) => {
    const f = await setup(request), inChat = place.startsWith("in a chat"), agent = `/api/agents/${f.agent.id}`;
    const runsOf = async (id: string) => await json(await request.get(`/api/issues/${id}/runs`)) as { runId: string; status: string }[];
    const until = test.info().outputPath("end-the-first-turn");
    const endFirstTurn = async () => { await mkdir(dirname(until), { recursive: true }); await writeFile(until, ""); };
    try {
      const chat = await json(await request.post(f.chatPath, { data: {} }));
      const working = async () => (await runsOf(chat.id)).some(run => run.status === "running");
      let task = chat;
      if (inChat) await json(await request.post(`${agent}/pause`, { data: {} }));
      else {
        // The agent has one place, and works on its chat until the test ends that turn.
        await json(await request.patch(agent, { data: { runtimeConfig: { heartbeat: { enabled: false, wakeOnDemand: true, maxConcurrentRuns: 1 } } } }));
        const long = `fixture:${Buffer.from(JSON.stringify({ action: "delayed", until })).toString("base64url")}`;
        await json(await request.post(`/api/issues/${chat.id}/comments`, { data: { body: long, clientRequestId: randomUUID() } }));
        await expect.poll(working, { timeout: 60_000 }).toBe(true);
        task = await json(await request.post(`/api/companies/${f.company.id}/issues`, { data: { title: "Monthly report", status: "done", assigneeAgentId: f.agent.id } }));
        await json(await request.put(`/api/issues/${task.id}/documents/plan`, { data: { title: "Plan", format: "markdown", body: "Add April." } }));
      }
      const waiting = async () => (await json(await request.get(`/api/issues/${task.id}/queued-comments`))).entries.length;
      const live = async () => (await runsOf(task.id)).filter(run => ["queued", "running"].includes(run.status)).length;

      await page.goto(inChat ? f.route : `/${f.company.issuePrefix}/issues/${task.identifier}`);
      await expect(page.getByTestId("task-chat-composer-input").last()).toBeVisible({ timeout: 30_000 });
      await send(page, WORDS);
      const sent = async () => (await json(await request.get(`/api/issues/${task.id}/comments`)) as { id: string; body: string }[]).find(comment => comment.body === WORDS);
      // On the task the message has a run of its own, which waits in the queue.
      await expect.poll(async () => Boolean(await sent()) && (inChat || await live() === 1), { timeout: 30_000 }).toBe(true);
      const line = page.getByText(LINE, { exact: true });
      await expect(line).toHaveCount(0);

      await json(await request.patch(`/api/issues/${task.id}`, { data: aside }));
      await expect(line, "on the open page, from that step on").toHaveCount(1, { timeout: 30_000 });
      await page.screenshot({ path: test.info().outputPath("set-aside.png") });

      if (inChat) await json(await request.post(`${agent}/resume`, { data: {} }));
      else { await endFirstTurn(); await expect.poll(working, { timeout: 60_000 }).toBe(false); }
      await expect(line, "on the open page, once the agent is free").toHaveCount(1, { timeout: 30_000 });
      await expect.poll(live, { timeout: 60_000 }).toBe(0);
      await page.reload();
      await expect(line, "after a reload").toHaveCount(1, { timeout: 30_000 });
      await expect(line).toBeVisible();
      const started = (await runsOf(task.id)).filter(run => run.status !== "cancelled").length;
      expect([await waiting(), started]).toEqual([1, 0]);
      await page.screenshot({ path: test.info().outputPath("waits.png") });
      // The same page as wide as a phone.
      const computer = page.viewportSize()!;
      await page.setViewportSize({ width: 390, height: 844 });
      await expect(line, "on a phone").toHaveCount(1);
      await line.scrollIntoViewIfNeeded();
      await expect(line, "whole on a phone").toBeInViewport({ ratio: 1 });
      await page.screenshot({ path: test.info().outputPath("waits-on-a-phone.png") });
      await page.setViewportSize(computer);

      await json(await request.patch(`/api/issues/${task.id}`, { data: { status: "todo" } }));
      await expect(line).toHaveCount(0, { timeout: 60_000 });
      await expect.poll(waiting, { timeout: 60_000 }).toBe(0);
      const message = (await sent())!.id;
      await expect.poll(async () => (await runsOf(task.id)).filter(run => run.status !== "cancelled" && JSON.stringify(run).includes(message)).map(run => run.status),
        { timeout: 60_000 }).toEqual(["succeeded"]);
      await expect.poll(live, { timeout: 60_000 }).toBe(0);
      await page.screenshot({ path: test.info().outputPath("gone-out.png") });
    } finally {
      await endFirstTurn();
      await f.restore();
    }
  });
}
