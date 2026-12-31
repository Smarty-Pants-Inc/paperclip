import { mkdirSync, writeFileSync, existsSync, readFileSync, renameSync } from "node:fs";
import { join } from "node:path";
import { expect, test, type Locator } from "@playwright/test";
import { json } from "./agent-chat.shared";

// pnpm exec playwright test -c tests/e2e/playwright-note-before-card.config.ts
// Run again with PAPERCLIP_CHAT_PROSE_BESIDE_CARD=0 for the unmodified server default.
// Fresh company, agent and chat per case on the throwaway server. Only the model is scripted.
const root = process.env.PAPERCLIP_NOTE_DIR!;
const modes = process.env.PAPERCLIP_CHAT_PROSE_BESIDE_CARD === "0"
  ? ["off"] : ["ordinary", "seen", "confirm", "blocks", "pair", "joined", "plain"];
test.beforeAll(async ({ request }) => {
  await json(await request.patch("/api/instance/settings/experimental", {
    data: { enableAgentChat: true, enableClassicTaskInterface: false, enableNativeRunner: true },
  }));
});

for (const width of [1440, 390]) for (const mode of modes) {
  test(`note / ${mode} / ${width}`, async ({ page, request }, info) => {
    await page.setViewportSize({ width, height: width === 390 ? 844 : 900 });
    const notes = ["The garden is open this weekend."];
    if (mode === "blocks") notes.push("The roses are in bloom.");
    const dir = info.outputPath("provider");
    mkdirSync(dir, { recursive: true });
    const signal = (name: string, body = "") => {
      writeFileSync(join(dir, name + ".ready"), body);
      renameSync(join(dir, name + ".ready"), join(dir, name));
    };
    signal("case.json", JSON.stringify({ mode, notes }));
    writeFileSync(join(root, "current"), dir);
    const post = async (url: string, data: object) => json(await request.post(url, { data }));
    const company = await post("/api/companies", { name: `Garden ${Date.now()}` });
    const base = `/api/companies/${company.id}`;
    const agent = await post(base + "/agents", {
      name: "Linden", role: "engineer", adapterType: "paperclip_runner",
      adapterConfig: { provider: "codex", model: "gpt-5.1-codex-mini" },
      runtimeConfig: { heartbeat: { enabled: false, wakeOnDemand: true } },
    });
    const chat = await post(base + "/chats/" + agent.id, {});
    const api = `/api/issues/${chat.id}`;
    const get = async (path: string) => json(await request.get(api + path));
    await page.goto(`/${company.issuePrefix}/chats/${agent.id}`);
    const send = async (body: string) => {
      await page.getByTestId("task-chat-composer-input").last().locator('[contenteditable="true"],textarea').first().fill(body);
      await page.getByTestId("task-chat-composer-send").last().click();
    };
    const feed = page.getByTestId("task-chat-history-content");
    const shot = async (name: string) => {
      if (mode === "joined") await text(joined).scrollIntoViewIfNeeded();
      await page.screenshot({ path: info.outputPath(name + ".png") });
    };
    const text = (line: string) => feed.getByText(line, { exact: true });
    const above = async (a: Locator, b: Locator) => {
      await expect(b).toBeVisible();
      await expect.poll(async () => (await a.boundingBox())!.y - (await b.boundingBox())!.y).toBeLessThan(0);
    };
    const joined = "Include the weekend.";
    const checkNotes = async () => {
      for (const line of notes) {
        await expect(text(line)).toHaveCount(1);
        await expect(text(line)).toBeVisible();
      }
      if (mode === "blocks") await above(text(notes[0]!), text(notes[1]!));
      if (mode === "joined") await above(text(joined), text(notes[0]!));
    };
    await send("When can I visit?");
    if (mode === "joined") {
      await expect(text("Looking up the dates.")).toBeVisible({ timeout: 45_000 });
      await send(joined);
      const input = async () => (await get("/comments")).find((c: {body: string}) => c.body === joined);
      await expect.poll(async () => (await input())?.id).toBeTruthy();
      signal("input", (await input()).id);
    }
    await expect(text(notes.at(-1)!)).toBeVisible({ timeout: 45_000 });
    const cards = () => get("/interactions") as Promise<{id: string; sourceRunId: string; status: string}[]>;
    const count = mode === "pair" ? 2 : mode === "plain" ? 0 : 1;
    if (count) {
      await checkNotes();
      signal("ask");
      await expect.poll(async () => {
        if (existsSync(join(dir, "refused"))) throw Error(readFileSync(join(dir, "refused"), "utf8") + " refused");
        return (await cards()).length;
      }, { timeout: 30_000 }).toBe(count);
      await expect(page.locator("[data-interaction-id]").first()).toBeVisible();
      await checkNotes();
      for (const card of await cards()) {
        await above(text(notes.at(-1)!), page.locator(`[data-interaction-id="${card.id}"]`).first());
      }
      await shot("live");
      signal("end");
    }
    await expect.poll(async () => (await get("/runs")).map((r: {status: string}) => r.status),
      { timeout: 40_000 }).toEqual(["succeeded"]);
    const all = await cards();
    const readNotes = async () => (await get("/comments")).filter((c: {clientRequestId?: string}) =>
      c.clientRequestId?.startsWith("native-prose-before-card:"));
    // The run can be marked succeeded before its presentation comment is visible.
    if (count && mode !== "off") await expect.poll(async () => (await readNotes()).length, { timeout: 25_000 }).toBe(1);
    const saved = await readNotes();
    const runId = (await get("/runs"))[0].runId;
    console.log("case", mode, width, runId);
    expect(all.map(card => card.sourceRunId)).toEqual(Array(count).fill(runId));
    expect(saved.map((c: {body: string}) => c.body)).toEqual(count && mode !== "off" ? [notes.join("\n\n")] : []);
    const takeover = page.getByTestId("task-chat-composer-takeover");
    for (const step of ["ended", "reload"]) {
      if (step === "reload") await page.reload();
      await expect(feed).toBeVisible();
      if (saved.length) await expect(feed.locator(`[data-reply-run="${all[0]!.sourceRunId}"]`).filter({hasText: notes[0]})).toBeVisible();
      await checkNotes();
      if (mode === "seen") await expect(feed.locator('[data-conversation-message="agent"]', { hasText: notes[0] })
        .getByTestId("task-chat-seen-card")).toBeVisible();
      else if (count) await expect(takeover).toBeVisible();
      for (const card of all) {
        await above(text(notes.at(-1)!), page.locator(`[data-interaction-id="${card.id}"]`).first());
      }
      await shot(step);
    }
    if (!count) return;
    if (mode === "seen") {
      await page.getByRole("button", { name: "Seen: Garden visit" }).click();
      await expect(page.getByTestId("task-chat-seen-card")).toHaveCount(0);
    } else if (mode === "confirm") {
      await takeover.getByRole("button", { name: "Yes", exact: true }).click();
      await expect.poll(async () => (await cards()).some(card => card.status === "accepted")).toBe(true);
      await expect(takeover).toHaveCount(0);
      await above(text(notes[0]!), feed.locator(`[data-interaction-id="${all[0]!.id}"]`));
    } else {
      await takeover.getByText(/^(Saturday|Morning)$/).first().click();
      await takeover.getByRole("button", { name: /submit|send|answer/i }).last().click();
      const receipt = feed.getByTestId("question-answer-receipt");
      await expect(receipt).toBeVisible();
      await expect(receipt).toContainText(/Saturday|Morning/);
      const answered = (await cards()).find(card => card.status === "answered")!;
      const row = feed.locator(`[data-interaction-id="${answered.id}"]`);
      await above(text(notes.at(-1)!), row);
      await above(row, receipt);
    }
    await expect.poll(async () => (await cards()).filter(card => card.status !== "pending").length).toBe(1);
    await checkNotes();
    await shot("answered");
  });
}
