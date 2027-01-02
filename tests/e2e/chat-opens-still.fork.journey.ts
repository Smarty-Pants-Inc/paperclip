import { randomUUID } from "node:crypto";
import fs from "node:fs";
import { createRequire } from "node:module";
import path from "node:path";
import { expect, test, type APIRequestContext, type Page } from "@playwright/test";
import { json, setup } from "./agent-chat.shared";

// Ours. A chat opens and its newest answer stands where it stays. The page learns from `/api/plugins` whether this person may
// send; until then the message box only keeps its place: nobody sees it, and it takes nothing.
test.use({ serviceWorkers: "block" });
test.setTimeout(180_000);

type Fixture = Awaited<ReturnType<typeof setup>>;
const SIZES = [["computer", { width: 1440, height: 900 }], ["phone", { width: 390, height: 844 }]] as const;
const LONG = "The shed keeps the ladder, the hose and the old tiles, and somebody has to count them again before the winter comes. ".repeat(12);

const dock = (page: Page) => page.getByTestId("task-chat-composer-dock");
const box = (page: Page) => page.getByTestId("task-chat-composer-input").last().locator("[contenteditable],textarea").first();
const thread = (page: Page) => page.locator('[data-testid="task-chat-history-content"]:not([inert])');

async function say(request: APIRequestContext, chatId: string, body: string) {
  return json(await request.post(`/api/issues/${chatId}/comments`, { data: { body, clientRequestId: randomUUID() } }));
}
const still = (request: APIRequestContext, chatId: string) => expect.poll(async () =>
  (await json(await request.get(`/api/issues/${chatId}/live-runs`))).length, { timeout: 60_000 }).toBe(0);

/** A chat of more than one screen. The newest answer ends with a word that stands nowhere else. */
async function longChat(request: APIRequestContext, f: Fixture) {
  const chat = await json(await request.post(f.chatPath, { data: {} }));
  const word = `word${randomUUID().slice(0, 8)}`;
  for (const [index, text] of ["one", "two", "three", "four"].entries()) {
    await say(request, chat.id, `Message ${text}. ${LONG}`);
    await expect.poll(async () => (await json(await request.get(`/api/issues/${chat.id}/comments`)))
      .filter((comment: { authorAgentId: string | null }) => comment.authorAgentId).length, { timeout: 60_000 }).toBe(index + 1);
    await still(request, chat.id);
  }
  await say(request, chat.id, `The word is ${word}`);
  await expect.poll(async () => (await json(await request.get(`/api/issues/${chat.id}/comments`)))
    .some((comment: { authorAgentId: string | null; body: string }) => comment.authorAgentId && comment.body.includes(word)), { timeout: 60_000 }).toBe(true);
  await still(request, chat.id);
  return { id: chat.id as string, word };
}

const ask = async (request: APIRequestContext, chatId: string) => json(await request.post(`/api/issues/${chatId}/interactions`, { data: {
  kind: "ask_user_questions", title: "Tiles", payload: { version: 1, title: "Tiles", questions: [{
    id: "side", prompt: "Which side first?", selectionMode: "single",
    options: [{ id: "north", label: "North", description: "The side with the ladder." }, { id: "south", label: "South", description: "The side with the hose." }],
  }] },
} }));

/** Holds back the answer on who may send. */
async function holdAnswer(page: Page) {
  let open!: (how?: "break") => void;
  const opened = new Promise<"break" | undefined>(resolve => { open = resolve; });
  await page.route(url => url.pathname === "/api/plugins", async route => {
    const how = await opened;
    await (how ? route.abort("connectionreset") : route.continue()).catch(() => {}); // The page may be gone.
  });
  return open;
}

type Places = { tops: number[]; boxes: string[] };
/** Notes after each drawn frame where the word's last place on the page is, and whether the message box or a card can be seen. */
const watchPlaces = (page: Page, word: string) => page.addInitScript(word => {
  const places: Places = { tops: [], boxes: [] };
  Object.assign(window, { places });
  const { port1, port2 } = new MessageChannel();
  port1.onmessage = () => {
    const history = document.querySelector('[data-testid="task-chat-history-content"]:not([inert])');
    if (history) {
      const texts = document.createTreeWalker(history, NodeFilter.SHOW_TEXT);
      let top: number | undefined;
      for (let node = texts.nextNode() as Text | null; node; node = texts.nextNode() as Text | null) {
        if (!node.data.includes(word)) continue;
        const range = document.createRange();
        range.selectNodeContents(node);
        const rect = range.getBoundingClientRect();
        if (rect.height) top = rect.top;
      }
      if (top !== undefined) {
        places.tops.push(top);
        const shown = [...document.querySelectorAll('[data-testid="task-chat-composer-dock"] *')].some(part => part.checkVisibility({ visibilityProperty: true }));
        if (places.boxes.at(-1) !== String(shown)) places.boxes.push(String(shown));
      }
    }
    requestAnimationFrame(() => port2.postMessage(0));
  };
  requestAnimationFrame(() => port2.postMessage(0));
}, word);
const places = (page: Page) => page.evaluate(() => (window as unknown as { places: Places }).places);
/** Later rows and boxes would come now. This is the time in which the page is watched, not one that it needs. */
const watchOn = (page: Page) => page.evaluate(() => new Promise(resolve => setTimeout(resolve, 2_000)));

async function expectStill(page: Page) {
  const { tops } = await places(page);
  expect(tops.length).toBeGreaterThan(10);
  expect(Math.max(...tops) - Math.min(...tops), `the newest answer's places: ${[...new Set(tops.map(Math.round))].join(", ")}`).toBeLessThanOrEqual(1);
}

for (const [size, viewport] of SIZES) test.describe(size, () => {
  test.use({ viewport });

  for (const card of [false, true]) for (const late of [false, true]) {
    test(`the newest answer doesn't move when a chat opens, ${card ? "with an open question" : "without a question"}, ${late ? "late" : "quick"} answer on who may send`, async ({ page, request }) => {
      const f = await setup(request);
      try {
        const chat = await longChat(request, f);
        if (card) await ask(request, chat.id);
        await page.goto("/favicon.svg");
        await watchPlaces(page, chat.word);
        const answer = late ? await holdAnswer(page) : null;
        await page.goto(f.route);
        await expect(thread(page).getByText(chat.word).last()).toBeInViewport({ timeout: 45_000 });
        const own = card ? page.getByTestId("task-chat-composer-takeover").getByText("Which side first?") : box(page);
        if (answer) {
          // The words don't wait for the answer, and until it is there nothing of the box is drawn.
          await watchOn(page);
          await expect(own).toBeHidden();
          expect((await places(page)).boxes).toEqual(["false"]);
          answer();
        }
        await expect(own).toBeVisible({ timeout: 20_000 });
        await watchOn(page);
        await expectStill(page);
        if (card) await page.getByText("South", { exact: true }).click();
        else {
          await box(page).fill("It can be used.");
          await expect(box(page)).toHaveText("It can be used.");
        }
      } finally { await f.restore(); }
    });
  }

  test("while the agent works, its status line doesn't wait for the answer either, and nothing moves when the box comes", async ({ page, request }) => {
    const f = await setup(request);
    try {
      const chat = await longChat(request, f);
      await say(request, chat.id, `fixture:${Buffer.from(JSON.stringify({ action: "hold" })).toString("base64url")}`);
      await expect.poll(async () => (await json(await request.get(`/api/issues/${chat.id}/live-runs`)))[0]?.status, { timeout: 30_000 }).toBe("running");
      const answer = await holdAnswer(page);
      await page.goto(f.route);
      const line = page.locator(".task-chat-status-line");
      await expect(line).toBeVisible({ timeout: 45_000 });
      await watchOn(page);
      await expect(box(page)).toBeHidden();
      const before = (await line.boundingBox())!;
      answer();
      await expect(box(page)).toBeVisible({ timeout: 20_000 });
      await watchOn(page);
      expect(Math.abs((await line.boundingBox())!.y - before.y)).toBeLessThanOrEqual(1);
    } finally { await f.restore(); }
  });

  test("what I type before the box is there goes nowhere, and my draft and a message I had stopped both stay", async ({ page, request }) => {
    const f = await setup(request);
    try {
      const chat = await longChat(request, f);
      await page.goto(f.route);
      await box(page).fill("My draft.");
      await expect.poll(() => page.evaluate(() => Object.values(localStorage).concat(Object.values(sessionStorage)).some(value => value.includes("My draft.")))).toBe(true);
      await page.goto("/favicon.svg");

      // Stopped from elsewhere before the agent had read it. This page hasn't given it back yet.
      const stopped = await say(request, chat.id, `fixture:${Buffer.from(JSON.stringify({ action: "hold" })).toString("base64url")}`);
      const runs = async () => await json(await request.get(`/api/issues/${chat.id}/live-runs`)) as { id: string; status: string }[];
      await expect.poll(async () => (await runs())[0]?.status, { timeout: 30_000 }).toBe("running");
      const [run] = await runs();
      await json(await request.post(`/api/heartbeat-runs/${run!.id}/cancel`));
      await still(request, chat.id);
      const { userId } = await json(await request.get("/api/cli-auth/me"));
      const { database } = JSON.parse(fs.readFileSync(process.env.PAPERCLIP_E2E_SERVER_CONFIG!, "utf8"));
      const sql = createRequire(path.resolve("packages/db/package.json"))("postgres")(database.connectionString, { max: 1 });
      try {
        await sql`update issue_comments set body = 'Words I had stopped.' where id = ${stopped.id}`;
        await sql`update heartbeat_runs set result_json = ${sql.json({ personStop: { actorType: "user", userId, requestedAt: new Date().toISOString(), returned: [stopped.id] } })} where id = ${run!.id}`;
      } finally { await sql.end(); }

      const answer = await holdAnswer(page);
      await page.goto(f.route);
      const words = thread(page).getByText("Words I had stopped.");
      await expect(words).toBeVisible({ timeout: 45_000 });
      // Where the box will be.
      const place = await dock(page).count() ? await box(page).boundingBox() : null;
      if (place) await page.mouse.click(place.x + place.width / 2, place.y + place.height / 2);
      await page.keyboard.type("lost");
      await watchOn(page);
      await expect(words).toBeVisible();
      expect(await page.evaluate(() => document.activeElement?.closest('[data-testid="task-chat-composer-dock"]') ?? null)).toBeNull();
      answer();

      await expect(box(page)).toBeVisible({ timeout: 20_000 });
      // Both are the person's own. The stopped one comes back above the draft, as in a chat that is open.
      await expect(box(page)).toContainText("My draft.");
      await expect(box(page)).toContainText("Words I had stopped.");
      await expect(box(page)).not.toContainText("lost");
    } finally { await f.restore(); }
  });

  test("when the page can't find out whether I may send, it says so and the box never shows", async ({ page, request }) => {
    const f = await setup(request);
    try {
      const chat = await longChat(request, f);
      await page.goto("/favicon.svg");
      await watchPlaces(page, chat.word);
      const answer = await holdAnswer(page);
      await page.goto(f.route);
      await expect(thread(page).getByText(chat.word).last()).toBeInViewport({ timeout: 45_000 });
      await watchOn(page);
      answer("break");
      await expect(page.getByText("Couldn’t check whether you can send messages here.")).toBeVisible({ timeout: 20_000 });
      await expect(dock(page)).toHaveCount(0);
      await expect(thread(page).getByText(chat.word).last()).toBeInViewport();
      expect((await places(page)).boxes).toEqual(["false"]);
    } finally { await f.restore(); }
  });
});
