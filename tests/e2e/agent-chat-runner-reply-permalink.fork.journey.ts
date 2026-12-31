import { expect, test } from "@playwright/test";
import { json, send } from "./agent-chat.shared";

test.use({ trace: "retain-on-failure" });
test.setTimeout(180_000);
// Needs real runnerd and the deterministic Codex provider:
// --config tests/e2e/playwright-runner-native.config.ts with PAPERCLIP_STOP_FAKE_CODEX and PAPERCLIP_RUNNER_BINARY.
test.skip(!process.env.PAPERCLIP_STOP_FAKE_CODEX, "Set PAPERCLIP_STOP_FAKE_CODEX and PAPERCLIP_RUNNER_BINARY for real runnerd.");

// An agent's saved reply is drawn inside its runner turn. Global search links
// it as #comment-<id>; the link must land on that reply.
test("a search link to a runner turn's saved reply scrolls to that reply", async ({ page, request }) => {
  const original = await json(await request.get("/api/instance/settings/experimental"));
  await json(await request.patch("/api/instance/settings/experimental", {
    data: { enableAgentChat: true, enableClassicTaskInterface: false, enableNativeRunner: true },
  }));
  const company = await json(await request.post("/api/companies", { data: { name: `Permalink ${Date.now()}` } }));
  try {
    const agent = await json(await request.post(`/api/companies/${company.id}/agents`, { data: {
      name: "Alpha", role: "engineer", adapterType: "paperclip_runner",
      adapterConfig: { provider: "codex", model: "gpt-5.1-codex-mini" },
      runtimeConfig: { heartbeat: { enabled: false, wakeOnDemand: true } },
    } }));
    await page.goto(`/${company.issuePrefix}/chats/${agent.id}`);
    let chat: any;
    const replies = async () => {
      chat = await json(await request.get(`/api/companies/${company.id}/chats/${agent.id}`));
      return chat ? (await json(await request.get(`/api/issues/${chat.id}/comments?order=asc`)))
        .filter((comment: any) => comment.authorAgentId === agent.id) : [];
    };
    const ask = async (text: string, count: number) => {
      await send(page, text);
      await expect.poll(async () => (await replies()).length, { timeout: 120_000, intervals: [1_000] }).toBe(count);
    };
    await ask("First question.", 1);
    const first = (await replies())[0];
    const search = await json(await request.get(`/api/companies/${company.id}/search?q=${encodeURIComponent(first.body)}`));
    const href: string | undefined = search.results.find((result: any) => result.href?.endsWith(`#comment-${first.id}`))?.href;
    expect(href).toBeTruthy();
    // Later turns push the linked reply out of view.
    for (const [index, text] of ["Second question.", "Third question.", "Fourth question."].entries()) await ask(text, index + 2);

    for (const load of ["open", "reload"] as const) {
      if (load === "open") await page.goto(href!);
      else await page.reload();
      const target = page.locator(`[id="comment-${first.id}"]`);
      await expect(target).toHaveCount(1, { timeout: 20_000 });
      await expect(target).toBeInViewport({ timeout: 10_000 });
      // The reply is the runner turn's own drawing, not a second copy.
      await expect(page.getByTestId("task-chat-final-response").locator(`[id="comment-${first.id}"]`)).toHaveCount(1);
    }
  } finally {
    await request.patch("/api/instance/settings/experimental", {
      data: { enableAgentChat: original.enableAgentChat, enableClassicTaskInterface: original.enableClassicTaskInterface,
        enableNativeRunner: original.enableNativeRunner },
    });
  }
});
