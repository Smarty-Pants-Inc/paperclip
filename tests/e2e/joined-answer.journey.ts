import { existsSync, mkdirSync, readFileSync, renameSync, writeFileSync } from "node:fs";
import { join } from "node:path";
import { expect, test } from "@playwright/test";
import { json } from "./agent-chat.shared";

// pnpm exec playwright test -c tests/e2e/playwright-joined-answer.config.ts
// One fresh company, agent and thread per case on the placement server. Only the model is scripted.
const first = "The gate opens at nine.";
const question = "What about the garden?";
const garden = "The garden opens at noon.";
const root = process.env.PAPERCLIP_PLACEMENT_DIR!;
type Comment = { body: string; id: string };
type Run = { runId: string; status: string };
type Entry = { payload: { prpEvent?: { eventType: string; itemId?: string;
  payload: { kind?: string; channel?: string; result?: { summary: string; continuation?: { kind: string } } } } } };

test.beforeAll(async ({ request }) => {
  await json(await request.patch("/api/instance/settings/experimental", {
    data: { enableAgentChat: true, enableClassicTaskInterface: false, enableNativeRunner: true },
  }));
});

for (const width of [1440, 390]) for (const surface of ["task", "chat"]) {
  const chat = surface === "chat";
  for (const mode of chat ? ["different", "same", "silent", "twice"] : ["different", "same", "only", "saved", "late", "link", "deleted", "persisted"]) {
    test(`${surface} / ${mode} / ${width}`, async ({ page, request }, info) => {
      await page.setViewportSize({ width, height: width === 390 ? 844 : 900 });
      const dir = info.outputPath("provider");
      mkdirSync(dir, { recursive: true });
      const second = mode === "link" ? "See [opening hours](https://paperclip.local/PAP/issues/PAP-1) for the gate." : garden;
      const single = mode === "only" || mode === "persisted";
      writeFileSync(join(dir, "answer.json"), JSON.stringify({ first, second, mode }));
      writeFileSync(join(root, "current"), dir);
      const post = async (url: string, data: object) => json(await request.post(url, { data }));
      const company = await post("/api/companies", { name: `Opening times ${Date.now()}` });
      const base = `/api/companies/${company.id}`;
      const agent = await post(base + "/agents", {
        name: "Robin", role: "engineer", adapterType: "paperclip_runner",
        adapterConfig: { provider: "codex", model: "gpt-5.1-codex-mini" },
        runtimeConfig: { heartbeat: { enabled: false, wakeOnDemand: true } },
      });
      const title = "When does the gate open?";
      const issue = chat ? await post(base + "/chats/" + agent.id, {})
        : await post(base + "/issues", { title, status: "todo", assigneeAgentId: agent.id });
      const api = `/api/issues/${issue.id}`;
      writeFileSync(join(dir, "task.tmp"), issue.id);
      renameSync(join(dir, "task.tmp"), join(dir, "task"));
      const comments = async (): Promise<Comment[]> => json(await request.get(api + "/comments"));
      const runs = async (): Promise<Run[]> => json(await request.get(api + "/runs"));
      const send = async (body: string) => {
        await page.getByTestId("task-chat-composer-input").last().locator('[contenteditable="true"],textarea').first().fill(body);
        await page.getByTestId("task-chat-composer-send").last().click();
      };
      const feed = page.getByTestId("task-chat-history-content");
      const route = chat ? `chats/${agent.id}` : `issues/${issue.identifier}`;
      await page.goto(`/${company.issuePrefix}/${route}`);
      if (chat) await send(title);
      await expect.poll(async () => (await runs()).length, { timeout: 45_000 }).toBe(1);
      const { runId } = (await runs())[0]!;
      console.log("case", surface, mode, width, runId);
      const gate = Promise.withResolvers<void>();
      let input: string | undefined;
      try {
        if (!single) {
          await expect(feed.getByText(first).first()).toBeVisible({ timeout: 45_000 });
          if (mode === "link") {
            await expect(feed.locator("a").filter({ hasText: "opening hours" })).toHaveAttribute("href", "/PAP/issues/PAP-1");
          }
          await send(question);
          const joined = async () => (await comments()).find(c => c.body === question);
          await expect.poll(async () => (await joined())?.id).toBeTruthy();
          input = (await joined())!.id;
          // Hold both list reads and the live update's single-comment read until the result is visible.
          if (mode === "late") await page.route(/\/issues\/[^/]+\/(?:recent-comments|comments(?:\/[^/?]+)?)(?:\?|$)/, async route => {
            if (route.request().method() === "GET") await gate.promise;
            await route.continue();
          });
          writeFileSync(join(dir, "ready"), JSON.stringify({ input, taskId: issue.id }));
          renameSync(join(dir, "ready"), join(dir, "input"));
        }
        await expect.poll(async () => {
          if (existsSync(join(dir, "refused"))) throw Error(readFileSync(join(dir, "refused"), "utf8") + " refused");
          return (await runs()).find(r => r.runId === runId)?.status;
        }, { timeout: 60_000 }).toBe("succeeded");
        const events = await json(await request.get(`/api/heartbeat-runs/${runId}/events`));
        const entries: Entry[] = Array.isArray(events) ? events : events.items;
        const items = entries.flatMap(e => e.payload?.prpEvent ?? []);
        const completed = items.filter(i => i.eventType === "item.completed");
        const finals = completed.filter(i => i.payload.kind === "agentMessage" && i.payload.channel === "final");
        expect(finals).toHaveLength(single ? 0 : mode === "twice" ? 2 : 1);
        if (input) expect(completed.findIndex(i => i.itemId?.endsWith(":input:" + input))).toBeGreaterThan(completed.indexOf(finals[0]!));
        if (mode !== "silent" && mode !== "twice") {
          expect(items.find(i => i.eventType === "run.result.accepted")?.payload.result)
            .toMatchObject({ summary: mode === "same" ? first : second, continuation: { kind: "response_wake" } });
        }
        const saved = (await comments()).filter(c => c.body === second.replace("https://paperclip.local/", "/"));
        if (mode === "different") expect(saved).toHaveLength(0);
        const hasSaved = ["saved", "late", "link", "deleted", "persisted"].includes(mode);
        if (hasSaved) expect(saved).toHaveLength(1);
        const linkText = "See opening hours for the gate.";
        const expected = single ? [second] : mode === "link" ? [first, linkText, question] :
          [first, question, ...(mode === "twice" ? [first] :
            ["different", "saved", "late", "deleted"].includes(mode) ? [second] : [])];
        const check = async (step: string, order = expected) => {
          await expect(feed).toBeVisible();
          await expect.poll(async () => (await feed.innerText()).split("\n").map(s => s.trim()).filter(s =>
            [first, question, second, linkText].includes(s)), { message: step, timeout: 20_000 }).toEqual(order);
          if (mode === "link") {
            await expect(feed.locator("a").filter({ hasText: "opening hours" })).toHaveAttribute("href", "/PAP/issues/PAP-1");
          }
          await page.screenshot({ path: info.outputPath(step + ".png") });
        };
        if (mode === "late") {
          await check("result-first");
          await expect(page.locator("#comment-" + saved[0]!.id)).toHaveCount(0);
          gate.resolve();
        }
        if (hasSaved) await expect(page.locator("#comment-" + saved[0]!.id)).toBeVisible();
        await check("ended");
        if (mode === "deleted") {
          await json(await request.patch(api, { data: { status: "done" } }));
          await expect(page.getByRole("button", { name: "Change status (current: Done)" }).first()).toBeVisible();
          await check("closed");
          // Only the synthetic author can delete its reply. Keep its test credentials out of browser traces.
          const origin = new URL(page.url()).origin;
          const author = await fetch(origin + "/api/agents/" + agent.id + "/keys", {
            method: "POST", headers: { "content-type": "application/json" }, body: JSON.stringify({ name: "test" }),
          });
          expect(author.ok).toBe(true);
          const deleted = await fetch(origin + api + "/comments/" + saved[0]!.id, {
            method: "DELETE", headers: { authorization: "Bearer " + (await author.json()).token, "x-paperclip-run-id": runId },
          });
          expect(deleted.ok).toBe(true);
          await expect(page.locator("#comment-" + saved[0]!.id)).toHaveCount(0);
          await check("deleted", [first, question]);
        }
        await page.reload();
        await check("reload", mode === "deleted" ? [first, question] : expected);
        if (mode === "persisted") await expect(page.locator("#comment-" + saved[0]!.id)).toBeVisible();
      } finally {
        gate.resolve();
        writeFileSync(join(dir, "read"), "");
      }
    });
  }
}
