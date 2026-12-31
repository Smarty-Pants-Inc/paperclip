import path from "node:path";
import { randomUUID } from "node:crypto";
import { expect, test, type APIResponse } from "@playwright/test";

// Ours. While an agent works with tools, each tool call writes audit rows. They are saved, but they do not make every open page
// read its lists again. What the agent says still arrives on its own, without a reload.
test.setTimeout(150_000);

async function json(response: APIResponse) {
  expect(response.ok(), `${response.status()} ${await response.text()}`).toBe(true);
  return response.json();
}

test("an agent's tool calls do not make the person's open page read its chat list again and again", async ({ page, request }) => {
  const company = await json(await request.post("/api/companies", { data: { name: `Quiet pages ${Date.now()}` } }));
  const settings = await json(await request.get("/api/instance/settings/experimental"));
  if (!settings.enableAgentChat) await json(await request.patch("/api/instance/settings/experimental", { data: { enableAgentChat: true } }));
  const agent = await json(await request.post(`/api/companies/${company.id}/agents`, { data: {
    name: "Tool user", adapterType: "process",
    adapterConfig: { command: process.execPath, args: [path.resolve("tests/e2e/fixtures/tool-calls-agent.mjs")], graceSec: 1 },
    runtimeConfig: { heartbeat: { enabled: false, wakeOnDemand: true } },
  } }));
  const chat = await json(await request.post(`/api/companies/${company.id}/chats/${agent.id}`, { data: {} }));
  const auditRows = async () => ((await json(await request.get(`/api/companies/${company.id}/activity?entityType=issue&entityId=${chat.id}&limit=200`))) as { action: string }[])
    .filter(row => row.action === "tool_gateway.discovery").length;

  await page.goto(`/${company.issuePrefix}/chats/${agent.id}`);
  await expect(page.getByTestId("task-chat-composer-input").locator('[contenteditable="true"]')).toBeVisible({ timeout: 45_000 });
  await json(await request.post(`/api/issues/${chat.id}/comments`, { data: { body: "Use tools for 30 s", clientRequestId: randomUUID() } }));
  await expect.poll(auditRows, { timeout: 45_000 }).toBeGreaterThan(3);

  // The person goes to the inbox while the agent keeps working, and stays there.
  await page.goto(`/${company.issuePrefix}/decisions`);
  await expect(page.getByRole("heading", { name: "Inbox" }).first()).toBeVisible({ timeout: 30_000 });
  await page.waitForTimeout(3_000); // The page's own first reads are over; its live connection is up.
  const lists: number[] = [];
  page.on("request", sent => { if (new URL(sent.url()).pathname === `/api/companies/${company.id}/chats`) lists.push(Date.now()); });
  const before = await auditRows();
  await page.waitForTimeout(5_000); // The count is of requests in a stretch of time.
  const calls = await auditRows() - before, reads = lists.length;
  console.log("tool-calls-quiet-pages", JSON.stringify({ utc: new Date().toISOString(), seconds: 5, toolCallRows: calls, chatListReads: reads }));
  expect(calls, "the agent was using tools all the while").toBeGreaterThan(8);
  expect.soft(reads, "chat list reads in 5 s of tool calls").toBeLessThanOrEqual(1);

  // The person stays on this page. The agent's message, its first word after the tool calls, still arrives here by itself.
  expect(await page.getByLabel(/unread chats/).count(), "nothing to read while the agent only uses tools").toBe(0);
  await expect(page.getByLabel(/unread chats/)).toHaveCount(1, { timeout: 60_000 });
  const messages = await json(await request.get(`/api/issues/${chat.id}/comments?order=asc`)) as { body: string }[];
  expect(messages.map(message => message.body).filter(body => /^Finished after \d+ tool calls\.$/.test(body))).toHaveLength(1);
});
