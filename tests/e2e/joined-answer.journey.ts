import { existsSync, mkdirSync, readFileSync, renameSync, writeFileSync } from "node:fs";
import { join } from "node:path";
import { expect, test } from "@playwright/test";
import { json } from "./agent-chat.shared";

// pnpm exec playwright test -c tests/e2e/playwright-joined-answer.config.ts
// One fresh company, agent and thread per case on the placement server. Only the model is scripted.
const first = "The gate opens at nine.";
const question = "What about the garden?";
const second = "The garden opens at noon.";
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
  for (const mode of chat ? ["different", "same", "silent", "twice"] : ["different", "same", "only", "saved", "late"]) {
    test(`${surface} / ${mode} / ${width}`, async ({ page, request }, info) => {
      await page.setViewportSize({ width, height: width === 390 ? 844 : 900 });
      const dir = info.outputPath("provider");
      mkdirSync(dir, { recursive: true });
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
        if (mode !== "only") {
          await expect(feed.getByText(first).first()).toBeVisible({ timeout: 45_000 });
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
        expect(finals).toHaveLength(mode === "only" ? 0 : mode === "twice" ? 2 : 1);
        if (input) expect(completed.findIndex(i => i.itemId?.endsWith(":input:" + input))).toBeGreaterThan(completed.indexOf(finals[0]!));
        if (mode !== "silent" && mode !== "twice") {
          expect(items.find(i => i.eventType === "run.result.accepted")?.payload.result)
            .toMatchObject({ summary: mode === "same" ? first : second, continuation: { kind: "response_wake" } });
        }
        const saved = (await comments()).filter(c => c.body === second);
        if (mode === "different") expect(saved).toHaveLength(0);
        if (mode === "saved" || mode === "late") expect(saved).toHaveLength(1);
        const expected = mode === "only" ? [second] : [first, question, ...(mode === "twice" ? [first] :
          ["different", "saved", "late"].includes(mode) ? [second] : [])];
        const check = async (step: string) => {
          await expect(feed).toBeVisible();
          await expect.poll(async () => (await feed.innerText()).split("\n").map(s => s.trim()).filter(s =>
            [first, question, second].includes(s)), { message: step, timeout: 20_000 }).toEqual(expected);
          await page.screenshot({ path: info.outputPath(step + ".png") });
        };
        if (mode === "late") {
          await check("result-first");
          await expect(page.locator("#comment-" + saved[0]!.id)).toHaveCount(0);
          gate.resolve();
        }
        if (mode === "saved" || mode === "late") await expect(page.locator("#comment-" + saved[0]!.id)).toBeVisible();
        await check("ended");
        await page.reload();
        await check("reload");
      } finally {
        gate.resolve();
        writeFileSync(join(dir, "read"), "");
      }
    });
  }
}
