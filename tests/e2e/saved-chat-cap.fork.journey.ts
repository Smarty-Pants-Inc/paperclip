import { randomUUID } from "node:crypto";
import { expect, test, type APIRequestContext, type APIResponse, type Page } from "@playwright/test";

test.setTimeout(180_000);

async function json<T = any>(response: APIResponse): Promise<T> {
  expect(response.ok(), `${response.status()} ${await response.text()}`).toBe(true);
  return response.json() as Promise<T>;
}

async function makeChat(request: APIRequestContext, company: { id: string; issuePrefix: string }, { rowChars, activityRows = 60 }: { rowChars: number; activityRows?: number }) {
  const companyId = company.id;
  const issue = await json<{ id: string; identifier: string }>(await request.post(`/api/companies/${companyId}/issues`, {
    data: { title: `Saved chat over cap ${randomUUID()}`, status: "backlog", description: "Made-up chat used to check the saved copy size cap." },
  }));
  const token = randomUUID();
  // A busy task with verbose rows, then the newest message the first frame must show.
  for (let index = 0; index < 60; index += 1) {
    await json(await request.post(`/api/issues/${issue.id}/comments`, {
      data: { body: `Made-up chat row ${index} ${token} ${"r".repeat(rowChars)}`, clientRequestId: randomUUID() },
    }));
  }
  const newestText = `Newest message ${token}`;
  await json(await request.post(`/api/issues/${issue.id}/comments`, {
    data: { body: newestText, clientRequestId: randomUUID() },
  }));
  // Recent activity rows of about 3 KB each. The recent read keeps the newest 50,
  // pushing the saved task chat past the 192 KB per-task cap.
  for (let index = 0; index < activityRows; index += 1) {
    await json(await request.post(`/api/companies/${companyId}/activity`, {
      data: {
        actorType: "system",
        actorId: "fixture",
        action: "issue.updated",
        entityType: "issue",
        entityId: issue.id,
        details: { note: `${index}:${token}:${"a".repeat(3_020)}` },
      },
    }));
  }
  return { route: `/${company.issuePrefix}/issues/${issue.identifier}`, issue, newestText, token };
}

async function savedRecord(page: Page, issueId: string) {
  return page.evaluate(id => {
    for (const [key, value] of Object.entries(localStorage)) {
      if (!key.startsWith("paperclip:query-cache:v1:") || !value.includes(id)) continue;
      try {
        const record = JSON.parse(value) as { state?: { queries?: Array<{ queryKey?: unknown[]; state?: { data?: unknown } }> } };
        const queries = record.state?.queries ?? [];
        const chat = queries.flatMap(query => {
          const [root, kind, ref] = query.queryKey ?? [];
          if (root !== "issues" || typeof ref !== "string") return [];
          if (!["comments", "activity", "comment-inputs", "runs", "documents", "interactions", "attachments", "live-runs", "active-run", "work-products", "tree-control-state"].includes(String(kind))) return [];
          return [{ key: `${String(kind)}:${ref}`, bytes: JSON.stringify(query).length }];
        });
        return { key, length: value.length, chat, totalChatBytes: chat.reduce((sum, row) => sum + row.bytes, 0), queries: queries.length };
      } catch { return null; }
    }
    return null;
  }, issueId);
}

/** Opens a chat and waits for its newest message, as a person reads it. */
async function open(page: Page, chat: { route: string; newestText: string }) {
  await page.goto(chat.route);
  await expect(page.getByText(chat.newestText, { exact: true }).first()).toBeVisible({ timeout: 30_000 });
}

/** Leaves the app, then opens the chat again while every read is still unanswered, except who is signed in. */
async function expectSavedCopy(page: Page, chat: { route: string; issue: { id: string }; newestText: string }) {
  // A page that runs no code; pagehide flushes the saved record.
  await page.goto("/favicon.svg");
  await expect.poll(async () => (await savedRecord(page, chat.issue.id))?.queries ?? 0, { timeout: 15_000 }).toBeGreaterThan(0);
  const saved = await savedRecord(page, chat.issue.id);
  console.log(`saved-chat-cap before reopen: ${JSON.stringify({ length: saved?.length, totalChatBytes: saved?.totalChatBytes })}`);
  let release!: () => void;
  const gate = new Promise<void>(resolve => { release = resolve; });
  try {
    await page.route("**/api/**", async route => {
      const pathname = new URL(route.request().url()).pathname;
      if (pathname === "/api/health" || pathname === "/api/auth/get-session") return route.continue();
      await gate;
      await route.continue();
    });
    await page.goto(chat.route, { waitUntil: "domcontentloaded" });
    await expect(page.getByText(chat.newestText, { exact: true }).first()).toBeVisible({ timeout: 20_000 });
  } finally {
    release();
    await page.unrouteAll({ behavior: "wait" }).catch(() => {});
  }
}

for (const [device, viewport] of [["computer", { width: 1280, height: 900 }], ["phone", { width: 390, height: 844 }]] as const) test.describe(device, () => {
  test.use({ viewport, isMobile: device === "phone", hasTouch: device === "phone" });
  let company: { id: string; issuePrefix: string };
  test.beforeEach(async ({ request }) => {
    company = await json(await request.post("/api/companies", { data: { name: `Saved chat cap ${randomUUID()}` } }));
  });
  test.afterEach(async ({ request }) => {
    await request.patch(`/api/companies/${company.id}`, { data: { status: "archived" } });
  });

  for (const [messages, rowChars] of [["short", 1_800], ["long", 15_000]] as const) {
    test(`a chat over the saved size cap with ${messages} messages keeps its newest message for the next open`, async ({ page, request }) => {
      const chat = await makeChat(request, company, { rowChars });
      await open(page, chat);
      await expectSavedCopy(page, chat);
    });
  }

  test("the chat opened last stays saved when the older chats no longer fit", async ({ page, request }) => {
    // A busy company: its own lists take more than half of the saved record.
    for (let index = 0; index < 60; index += 1) {
      await json(await request.post(`/api/companies/${company.id}/projects`, {
        data: { name: `Made-up project ${index}`, description: "p".repeat(20_000) },
      }));
    }
    for (let index = 0; index < 3; index += 1) await open(page, await makeChat(request, company, { rowChars: 1_800 }));
    const last = await makeChat(request, company, { rowChars: 100, activityRows: 0 });
    await open(page, last);
    await expectSavedCopy(page, last);
  });
});
