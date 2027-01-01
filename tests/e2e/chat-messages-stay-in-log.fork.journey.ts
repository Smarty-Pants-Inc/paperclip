import { mkdir, writeFile } from "node:fs/promises";
import { dirname } from "node:path";
import { expect, test, type Page } from "@playwright/test";
import { json, send, setup } from "./agent-chat.shared";

test.setTimeout(150_000);

const log = (page: Page) => page.getByTestId("task-chat-scroller");
const tray = (page: Page) => page.getByTestId("task-chat-queued-messages");
/** Keeps every place a text was drawn in, frame by frame: "log", "tray", "none" once it had been drawn, "twice", or "out of order". */
async function watchPlaces(page: Page, texts: string[]) {
  await page.evaluate(texts => {
    const seen: Record<string, string[]> = (window as any).__places = Object.fromEntries(texts.map(text => [text, []]));
    const look = () => {
      const area = (id: string) => document.querySelector<HTMLElement>(`[data-testid="${id}"]`)?.innerText ?? "";
      const drawn = area("task-chat-scroller").split("\n"); // whole lines: an answer may repeat the words
      const at = texts.map(text => drawn.indexOf(text)).filter(index => index >= 0);
      const ordered = at.every((index, i) => i === 0 || index > at[i - 1]!);
      for (const text of texts) {
        const now = area("task-chat-queued-messages").includes(text) ? "tray" : drawn.filter(line => line === text).length > 1 ? "twice"
          : drawn.includes(text) ? ordered ? "log" : "out of order" : "none";
        if (seen[text]!.at(-1) !== now && (now !== "none" || seen[text]!.length)) seen[text]!.push(now);
      }
      requestAnimationFrame(look);
    };
    requestAnimationFrame(look);
  }, texts);
  return () => page.evaluate(() => (window as any).__places as Record<string, string[]>);
}

/** Every line that matched, in any frame since the page was opened, also before a reload. */
async function watchFor(page: Page, words: RegExp) {
  const said = new Set<string>();
  await page.exposeFunction("__say", (line: string) => { said.add(line); });
  await page.addInitScript(source => {
    const look = () => {
      for (const line of document.body?.innerText.split("\n") ?? []) if (new RegExp(source, "i").test(line)) (window as any).__say(line);
      requestAnimationFrame(look);
    };
    requestAnimationFrame(look);
  }, words.source);
  return () => [...said];
}

/** A first turn that lasts until the test ends it, so that nothing the test does during it depends on the machine's speed. */
function openTurn() {
  const until = test.info().outputPath("end-the-first-turn");
  return { turn: { action: "delayed", until }, end: async () => { await mkdir(dirname(until), { recursive: true }); await writeFile(until, ""); } };
}

/** These texts as the chat shows them now, from the top. One that is missing is not in the list, one drawn twice is in it twice. */
const drawnTexts = async (page: Page, texts: string[]) => (await log(page).innerText()).split("\n").filter(line => texts.includes(line));

// The agent's reply is running and cannot take another message, so each message waits for the next run. The person sees
// ordinary messages in the chat, in the order sent, from the moment they are sent, and no second place for them.
test("messages sent while a reply is running stand in the chat at once, in order, and never move", async ({ page, request }) => {
  const f = await setup(request);
  try {
    await page.goto(f.route);
    await send(page, { action: "hold" });
    await expect(log(page).getByText("Provider is streaming and ready to stop.")).toBeVisible({ timeout: 60_000 });
    const texts = ["Also check the invoice.", "And send me the total.", "One more thing: use euros."];
    const places = await watchPlaces(page, texts);
    for (const text of texts) {
      await send(page, text);
      await expect(log(page).getByText(text)).toBeVisible({ timeout: 5_000 });
    }
    const chat = await json(await request.get(f.chatPath));
    await expect.poll(async () => (await json(await request.get(`/api/issues/${chat.id}/queued-comments`))).entries?.length, { timeout: 20_000 }).toBe(3);
    await page.waitForTimeout(2_000);
    await expect(tray(page)).toHaveCount(0);
    await expect(page.getByText(/queued/i)).toHaveCount(0);
    expect(await places()).toEqual(Object.fromEntries(texts.map(text => [text, ["log"]])));
    expect(await drawnTexts(page, texts)).toEqual(texts);

    // Another look at the same chat shows the same: a reload while they still wait.
    await page.reload();
    for (const text of texts) await expect(log(page).getByText(text)).toBeVisible({ timeout: 30_000 });
    await expect(tray(page)).toHaveCount(0);
  } finally {
    await f.restore();
  }
});

// Until the agent has a message, its writer can still change or delete it, on the message itself. A file waits in the log too.
test("a waiting message can be edited and deleted where it stands, and a file stands in the log as well", async ({ page, request }) => {
  const f = await setup(request);
  try {
    await page.goto(f.route);
    await send(page, { action: "hold" });
    await expect(log(page).getByText("Provider is streaming and ready to stop.")).toBeVisible({ timeout: 60_000 });
    await send(page, "Book the small room.");
    await send(page, "Never mind the room.");
    await expect(log(page).getByText("Never mind the room.")).toBeVisible({ timeout: 5_000 });

    const edit = page.getByRole("button", { name: "Edit message" });
    const remove = page.getByRole("button", { name: "Delete message" });
    await expect(edit).toHaveCount(2, { timeout: 20_000 });
    await log(page).getByText("Book the small room.").hover();
    await edit.first().click();
    const box = page.getByTestId("task-chat-composer-input").last().locator('[contenteditable="true"],textarea').first();
    await expect(box).toContainText("Book the small room.");
    await box.press("ControlOrMeta+a");
    await box.pressSequentially("Book the large room.");
    await expect(box).toHaveText("Book the large room.");
    await page.getByRole("button", { name: /save/i }).last().click();
    await expect(log(page).getByText("Book the large room.")).toBeVisible({ timeout: 20_000 });
    await expect(log(page).getByText("Book the small room.")).toHaveCount(0);

    await log(page).getByText("Never mind the room.").hover();
    const chat = await json(await request.get(f.chatPath));
    const stored = async () => {
      const queue = await json(await request.get(`/api/issues/${chat.id}/queued-comments`));
      return queue.entries.map((entry: { comment: { body: string } }) => entry.comment.body);
    };
    expect(await stored()).toEqual(["Book the large room.", "Never mind the room."]);
    await remove.last().click();
    await expect(log(page).getByText("Never mind the room.")).toHaveCount(0, { timeout: 20_000 });
    // The server let go of it as well, so it stays gone, and the other one still waits.
    await expect.poll(stored).toEqual(["Book the large room."]);
    await page.reload();
    await expect(log(page).getByText("Book the large room.")).toBeVisible({ timeout: 30_000 });
    await expect(log(page).getByText("Never mind the room.")).toHaveCount(0);

    const mine = (text: string) => log(page).locator('[data-conversation-message="human"]').filter({ hasText: text });
    const sendFile = async (name: string, text: string) => {
      await page.locator('input[type="file"]').last().setInputFiles({ name, mimeType: "text/plain", buffer: Buffer.from("made-up") });
      await expect(page.getByText(name).last()).toBeVisible({ timeout: 20_000 });
      await send(page, text);
      await expect(log(page).getByText(text)).toBeVisible({ timeout: 10_000 });
      await expect(log(page).getByText(name).last()).toBeVisible({ timeout: 20_000 });
      // Its own button shows that the page has it from the queue.
      await expect(mine(text).getByRole("button", { name: "Delete message" })).toHaveCount(1, { timeout: 20_000 });
    };
    await sendFile("offer.txt", "Here is the offer.");
    await expect(tray(page)).toHaveCount(0);

    // Each held file says "Waiting" in its own message, even behind a text or another file.
    const waiting = (text: string) => mine(text).getByText("Waiting", { exact: true });
    await expect(waiting("Here is the offer.")).toBeVisible({ timeout: 20_000 });
    await expect(waiting("Book the large room.")).toHaveCount(0);
    await sendFile("price.txt", "Here is the price.");
    await expect(waiting("Here is the price.")).toBeVisible({ timeout: 20_000 });
    await expect(waiting("Here is the offer.")).toBeVisible();

    await log(page).getByText("Book the large room.").hover();
    await mine("Book the large room.").getByRole("button", { name: "Delete message" }).click();
    await expect(mine("Book the large room.")).toHaveCount(0, { timeout: 20_000 });
    await expect.poll(async () => (await stored()).length).toBe(2);
    await expect(waiting("Here is the offer.")).toBeVisible();
    await expect(waiting("Here is the price.")).toBeVisible();

    // Stop the reply while the browser still sees the queue from during that reply.
    const during = await json(await request.get(`/api/issues/${chat.id}/queued-comments`));
    expect(during.targetRunId).toBeTruthy();
    let oldLooks = 0;
    await page.route(/\/api\/issues\/[^/]+\/queued-comments$/, async route => { await route.fulfill({ json: during }); oldLooks++; });
    await page.getByRole("button", { name: "Stop", exact: true }).click();
    // The Stop is through when the server has no live reply and the message has its buttons again.
    await expect.poll(async () => (await json(await request.get(`/api/issues/${chat.id}/live-runs`))).length, { timeout: 30_000 }).toBe(0);
    await expect.poll(() => oldLooks, { timeout: 30_000 }).toBeGreaterThan(0);
    for (const text of ["Here is the offer.", "Here is the price."]) {
      await log(page).getByText(text).hover();
      await expect(mine(text).getByRole("button", { name: "Delete message" })).toBeVisible({ timeout: 20_000 });
      await expect(waiting(text)).toHaveCount(0);
    }
  } finally {
    await f.restore();
  }
});

const inOrder = async (page: Page, texts: string[]) => expect(await drawnTexts(page, texts)).toEqual(texts);

for (const width of [393, 1280]) {
  test(`waiting messages are delivered in the order sent and keep their place at ${width}px`, async ({ page, request }, info) => {
    await page.setViewportSize({ width, height: 852 });
    const f = await setup(request);
    try {
      await page.goto(f.route);
      await send(page, { action: "delayed" });
      await expect(log(page).getByText("Turn started before feature disable.")).toBeVisible({ timeout: 60_000 });
      const texts = ["First, the invoice.", "Second, the total."];
      const places = await watchPlaces(page, texts);
      for (const text of texts) await send(page, text);
      for (const text of texts) await expect(log(page).getByText(text, { exact: true })).toBeVisible({ timeout: 5_000 });
      await page.screenshot({ path: info.outputPath(`waiting-${width}.png`) });
      await expect(log(page).getByText(/Reply generation \d+: Second, the total\./)).toBeVisible({ timeout: 90_000 });
      await page.waitForTimeout(1_500);
      await page.screenshot({ path: info.outputPath(`answered-${width}.png`) });
      expect(await places()).toEqual(Object.fromEntries(texts.map(text => [text, ["log"]])));
      await inOrder(page, texts);
      await expect(tray(page)).toHaveCount(0);
      await expect(page.getByRole("button", { name: "Delete message" })).toHaveCount(0);
      await page.reload();
      await expect(log(page).getByText(texts[1]!, { exact: true })).toBeVisible({ timeout: 30_000 });
      await inOrder(page, texts);
    } finally {
      await f.restore();
    }
  });
}

// A look at the queue can take longer than the delivery it was made before. The first message then has its answer from the
// queue it names, the second one from the queue after that. Neither waits.
test("answered messages stay in their place when an older look at the queue comes after their answers", async ({ page, request }) => {
  const f = await setup(request);
  try {
    const chat = await json(await request.post(f.chatPath, { data: {} }));
    const says = async (body: string) => json(await request.post(`/api/issues/${chat.id}/comments`, { data: { body, clientRequestId: crypto.randomUUID() } }));
    await page.goto(f.route);
    await expect(page.getByTestId("task-chat-composer-input").last()).toBeVisible({ timeout: 30_000 });
    const texts = ["First, the invoice.", "Second, the total."];
    const places = await watchPlaces(page, texts);
    // Both messages are sent in the first turn, so the server is asked, not the page.
    const first = openTurn();
    await says(`fixture:${Buffer.from(JSON.stringify(first.turn)).toString("base64url")}`);
    await expect.poll(async () => JSON.stringify(await json(await request.get(`/api/issues/${chat.id}/comments`))), { timeout: 60_000, intervals: [50] })
      .toContain("Turn started before feature disable.");
    for (const text of texts) await says(text);
    // What the server says while both wait. The page's next look gets this answer, and gets it late.
    const older = await json(await request.get(`/api/issues/${chat.id}/queued-comments`));
    expect(older.entries.map((entry: { comment: { body: string } }) => entry.comment.body)).toEqual(texts);
    let answer = () => {}, looks = 0;
    const answered = new Promise<void>(resolve => { answer = resolve; });
    await page.route(/\/api\/issues\/[^/]+\/queued-comments$/, async route => {
      if (looks++) return route.continue();
      await answered;
      await route.fulfill({ json: older });
    });
    await first.end();
    await expect(log(page).getByText(/Reply generation \d+: Second, the total\./)).toBeVisible({ timeout: 90_000 });
    expect(looks, "a look was under way").toBeGreaterThan(0);
    await page.waitForTimeout(1_000);
    answer();
    await page.waitForTimeout(3_000);
    expect(await places()).toEqual(Object.fromEntries(texts.map(text => [text, ["log"]])));
    await inOrder(page, texts);
    await expect(tray(page)).toHaveCount(0);
  } finally {
    await f.restore();
  }
});

// The page reads the runs in several looks. The look that has the second message's reply can be faster than the one with the first's.
// What it knows of the queue then is either newer (nobody waits), as old as from before both replies, or from between the first two
// replies: such a look lists both messages and names no run.
for (const queue of ["now", "from before the replies", "between two replies"]) test(`answered messages stay in their place when the page learns of the second reply before the first, with the queue as it is ${queue}`, async ({ page, request }) => {
  const f = await setup(request);
  let arrive = () => {};
  try {
    await page.goto(f.route);
    const opening = openTurn();
    await send(page, opening.turn);
    await expect(log(page).getByText("Turn started before feature disable.")).toBeVisible({ timeout: 60_000 });
    const texts = ["First, the invoice.", "Second, the total."];
    const places = await watchPlaces(page, texts);
    for (const text of texts) await send(page, text);
    const chat = await json(await request.get(f.chatPath));
    const first = (await json(await request.get(`/api/issues/${chat.id}/comments`))).find((comment: { body: string }) => comment.body === texts[0])?.id;
    expect(first).toBeTruthy();
    let older: { entries?: Array<{ comment: { id: string; body: string } }> } = {};
    await expect.poll(async () => (older = await json(await request.get(`/api/issues/${chat.id}/queued-comments`))).entries?.map((entry: { comment: { body: string } }) => entry.comment.body),
      { timeout: 60_000, intervals: [50] }).toEqual(texts);
    if (queue === "between two replies") older = { ...older, entries: older.entries!.slice(0, 1), ...{ state: "queued", targetRunId: null,
      waitingCommentIds: older.entries!.map(entry => entry.comment.id) } };
    // Every look that has the run of the first message in it lasts until the end. A run names the message it answers.
    let late = 0;
    const arrived = new Promise<void>(resolve => { arrive = resolve; });
    await page.route(/\/api\/issues\/[^/]+\/(runs|live-runs|active-run)(\?|$)/, async route => {
      const response = await route.fetch(), body = await response.text();
      if (body.includes(first)) { late++; await arrived; }
      await route.fulfill({ response, body }).catch(() => undefined);
    });
    if (queue !== "now") await page.route(/\/api\/issues\/[^/]+\/queued-comments$/, async route => {
      const response = await route.fetch();
      await route.fulfill(late < 0 ? { response } : { json: older }).catch(() => undefined);
    });
    await opening.end();
    await expect(log(page).getByText(/Reply generation \d+: Second, the total\./)).toBeVisible({ timeout: 90_000 });
    await page.waitForTimeout(3_000);
    expect(late, "a look with the first reply was under way").toBeGreaterThan(0);
    expect(await places()).toEqual(Object.fromEntries(texts.map(text => [text, ["log"]])));
    late = -Infinity;
    arrive();
    await page.waitForTimeout(3_000);
    expect(await places()).toEqual(Object.fromEntries(texts.map(text => [text, ["log"]])));
    await inOrder(page, texts);
    await expect(tray(page)).toHaveCount(0);
  } finally {
    // Looks can still be under way. They end with the page's routes, not with the test.
    arrive();
    await page.unrouteAll({ behavior: "ignoreErrors" });
    await f.restore();
  }
});

// An answer to a steered message can leave the message that opened the turn without one. It is queued again then, under a new
// request that no run has taken, while its first run stands there as done.
test("a message that is queued again after its run can be discarded", async ({ page, request }) => {
  const f = await setup(request);
  try {
    const chat = await json(await request.post(f.chatPath, { data: {} }));
    const path = `/api/issues/${chat.id}`;
    const says = async (body: string) => json(await request.post(`${path}/comments`, { data: { body, clientRequestId: crypto.randomUUID() } }));
    const opening = await says("First, the invoice.");
    await expect.poll(async () => JSON.stringify(await json(await request.get(`${path}/comments`))), { timeout: 60_000 }).toMatch(/Reply generation \d+: First, the invoice\./);
    await says(`fixture:${Buffer.from(JSON.stringify({ action: "hold" })).toString("base64url")}`);
    await expect.poll(async () => JSON.stringify(await json(await request.get(`${path}/comments`))), { timeout: 60_000 }).toContain("Provider is streaming and ready to stop.");
    await says("Second, the total.");
    const queue = await json(await request.get(`${path}/queued-comments`)), [entry] = queue.entries;
    expect(queue.queueId).toBeTruthy();
    // The stand-in agent takes no message into a turn, so the server can't make this queue here. It has the form of its own.
    await page.route(/\/api\/issues\/[^/]+\/queued-comments$/, route => route.request().method() === "GET" ? route.fulfill({ json: { ...queue, entries: [
      { ...entry, position: 0, comment: { ...entry.comment, id: opening.id, body: opening.body, createdAt: opening.createdAt, updatedAt: opening.updatedAt, clientRequestId: opening.clientRequestId } },
      { ...entry, position: 1 }] } }) : route.continue());
    await page.goto(f.route);
    await expect(log(page).getByText(/Reply generation \d+: First, the invoice\./)).toBeVisible({ timeout: 30_000 });
    await expect(page.getByTestId(`task-chat-queued-discard-${opening.id}`)).toBeEnabled({ timeout: 10_000 });
    await page.waitForTimeout(1_000);
    await expect(page.getByTestId(`task-chat-queued-discard-${opening.id}`)).toBeEnabled();
  } finally {
    await f.restore();
  }
});

// Between two replies the queue waits for the last run to be settled. The messages are simply next: nothing failed.
test("no line speaks of a recovery while three messages wait for their turn", async ({ page, request }) => {
  const f = await setup(request);
  try {
    const said = await watchFor(page, /execution recovery|message is saved/);
    await page.goto(f.route);
    await send(page, { action: "delayed" });
    await expect(log(page).getByText("Turn started before feature disable.")).toBeVisible({ timeout: 60_000 });
    for (const text of ["First, the invoice.", "Second, the total.", "Third, the date."]) await send(page, text);
    await expect(log(page).getByText(/Reply generation \d+: Third, the date\./)).toBeVisible({ timeout: 90_000 });
    expect(said()).toEqual([]);
  } finally {
    await f.restore();
  }
});

// The queue holds the answer to a card as the text the agent gets, with its data. The person sees their answer, once.
test("a card answered during a reply stands as the answer, not as the text for the agent", async ({ page, request }) => {
  const f = await setup(request);
  try {
    const said = await watchFor(page, /"(interactionId|optionIds|questionId|schema)"/);
    await page.goto(f.route);
    const opening = openTurn();
    await send(page, opening.turn);
    await expect(log(page).getByText("Turn started before feature disable.")).toBeVisible({ timeout: 60_000 });
    const chat = await json(await request.get(f.chatPath));
    await json(await request.post(`/api/issues/${chat.id}/interactions`, { data: {
      kind: "ask_user_questions", title: "Lunch", continuationPolicy: "wake_assignee",
      payload: { version: 1, questionSet: { schema: "paperclip.question_set.v1", questions: [{
        id: "lunch", prompt: "Which lunch?", required: true, answerMode: "single_select", options: [{ id: "a", label: "Soup" }, { id: "b", label: "Salad" }],
      }] } },
    } }));
    const card = page.getByTestId("task-chat-composer-takeover");
    await card.getByText("Soup").click({ timeout: 20_000 });
    await card.getByRole("button", { name: /submit|send|answer/i }).last().click();
    const queue = async () => (await json(await request.get(`/api/issues/${chat.id}/queued-comments`))).entries;
    await expect.poll(async () => (await queue())[0]?.source?.kind, { timeout: 15_000 }).toBe("interaction");
    await opening.end();
    await expect(log(page).getByText("Answered questions")).toHaveCount(1);
    await page.reload();
    await expect(log(page).getByText("Answered questions")).toHaveCount(1, { timeout: 30_000 });
    await expect(log(page).getByText(/Reply generation \d+: Clarification received\./)).toBeVisible({ timeout: 90_000 });
    await expect.poll(async () => (await queue()).length).toBe(0);
    await expect(log(page).getByText("Answered questions")).toHaveCount(1);
    expect(said()).toEqual([]);
  } finally {
    await f.restore();
  }
});

// The order can have been changed in another window. The chat shows the order the server delivers in, so that "next" is
// always the first of the waiting messages.
for (const width of [393, 1280]) test(`a waiting message can be moved before the one above it at ${width}px`, async ({ page, request }) => {
  await page.setViewportSize({ width, height: 852 });
  const f = await setup(request);
  try {
    await page.goto(f.route);
    await send(page, { action: "hold" });
    await expect(log(page).getByText("Provider is streaming and ready to stop.")).toBeVisible({ timeout: 60_000 });
    const [first, second, third] = ["Sent first.", "Sent second.", "Sent third."] as const;
    for (const text of [first, second, third]) await send(page, text);
    const up = page.getByRole("button", { name: "Move message up" });
    await expect(up, "the first one has no place above it").toHaveCount(2, { timeout: 20_000 });
    const chat = await json(await request.get(f.chatPath));
    const stored = async () => (await json(await request.get(`/api/issues/${chat.id}/queued-comments`))).entries
      .map((entry: { comment: { body: string } }) => entry.comment.body);
    const drawn = () => drawnTexts(page, [first, second, third]);
    // The page shows the new place at once, before the server has answered.
    const order = /\/api\/issues\/[^/]+\/queued-comments\/order$/;
    let answer = () => {};
    const answered = new Promise<void>(resolve => { answer = resolve; });
    await page.route(order, async route => { await answered; await route.continue(); });
    if (width > 500) await log(page).getByText(third).hover();
    await up.last().click();
    await expect.poll(drawn).toEqual([first, third, second]);
    expect(await stored(), "the server has not been asked yet").toEqual([first, second, third]);
    answer();
    await expect.poll(stored).toEqual([first, third, second]);
    await page.unroute(order);
    await expect(up.first()).toBeEnabled();
    expect(await drawn()).toEqual([first, third, second]);
    // A move that fails says so, and the message stands where it stood.
    await page.route(order, route => route.abort());
    if (width > 500) await log(page).getByText(third).hover();
    await up.first().click();
    await expect(page.getByRole("alert").filter({ hasText: "Couldn’t move it. The order is as before." })).toBeVisible();
    await expect.poll(drawn).toEqual([first, third, second]);
    await page.unroute(order);
    if (width > 500) await log(page).getByText(third).hover();
    await up.first().click();
    await expect.poll(stored).toEqual([third, first, second]);
    await expect.poll(drawn).toEqual([third, first, second]);
    await page.reload();
    await expect(up).toHaveCount(2, { timeout: 30_000 });
    await inOrder(page, [third, first, second]);
    // The one on top is now the one that can be answered next.
    await expect(page.getByRole("button", { name: "Stop this reply and answer this message now" })).toHaveCount(1);
  } finally {
    await f.restore();
  }
});

// The page shows its own move at once and keeps it until a read brings another revision. A move back in another window is one.
test("a message moved here and moved back in another window stands where the server has it", async ({ page, request }) => {
  const f = await setup(request);
  try {
    await page.goto(f.route);
    await send(page, { action: "hold" });
    await expect(log(page).getByText("Provider is streaming and ready to stop.")).toBeVisible({ timeout: 60_000 });
    const texts = ["Sent first.", "Sent second."];
    for (const text of texts) await send(page, text);
    const up = page.getByRole("button", { name: "Move message up" });
    await expect(up).toHaveCount(1, { timeout: 20_000 });
    const chat = await json(await request.get(f.chatPath));
    const queue = async () => json(await request.get(`/api/issues/${chat.id}/queued-comments`));
    const moved = [...texts].reverse();
    for (const round of ["first", "second"]) {
      await log(page).getByText(texts[1]!).hover();
      await up.click();
      await expect.poll(async () => (await queue()).entries.map((entry: { comment: { body: string } }) => entry.comment.body)).toEqual(moved);
      await expect.poll(() => drawnTexts(page, texts)).toEqual(moved);
      const { queueId, revision, entries } = await queue();
      await json(await request.put(`/api/issues/${chat.id}/queued-comments/order`, { data: {
        queueId, revision, orderedCommentIds: entries.map((entry: { comment: { id: string } }) => entry.comment.id).reverse(),
      } }));
      await expect.poll(() => drawnTexts(page, texts), { message: `moved back, ${round} time`, timeout: 30_000 }).toEqual(texts);
    }
  } finally {
    await f.restore();
  }
});

// A message changed into /new begins a new session, so what waits before it goes out in the order sent: a move no longer counts.
test("a move is undone on the page as well when a later message becomes a new session", async ({ page, request }) => {
  const f = await setup(request);
  try {
    await page.goto(f.route);
    await send(page, { action: "hold" });
    await expect(log(page).getByText("Provider is streaming and ready to stop.")).toBeVisible({ timeout: 60_000 });
    const texts = ["Sent first.", "Sent second."];
    for (const text of texts) await send(page, text);
    const up = page.getByRole("button", { name: "Move message up" });
    await expect(up).toHaveCount(1, { timeout: 20_000 });
    const chat = await json(await request.get(f.chatPath));
    const queue = async () => json(await request.get(`/api/issues/${chat.id}/queued-comments`));
    const stored = async () => (await queue()).entries.map((entry: { comment: { body: string } }) => entry.comment.body);
    await log(page).getByText(texts[1]!).hover();
    await up.click();
    await expect.poll(stored).toEqual([...texts].reverse());
    await send(page, "Sent third.");
    await expect.poll(async () => (await stored()).length, { timeout: 20_000 }).toBe(3);
    const { queueId, revision, entries } = await queue();
    await json(await request.patch(`/api/issues/${chat.id}/queued-comments/${entries[2].comment.id}`, { data: { queueId, revision, body: "/new" } }));
    await expect.poll(stored).toEqual(texts);
    await expect.poll(() => drawnTexts(page, texts), { timeout: 30_000 }).toEqual(texts);
  } finally {
    await f.restore();
  }
});

// With a /new among the waiting messages the server names them all, also those behind it. A move shows at once there too.
test("a waiting message moves at once also while messages wait behind a new session", async ({ page, request }) => {
  const f = await setup(request);
  try {
    await page.goto(f.route);
    await send(page, { action: "hold" });
    await expect(log(page).getByText("Provider is streaming and ready to stop.")).toBeVisible({ timeout: 60_000 });
    const [first, second, third, after] = ["Sent first.", "Sent second.", "Sent third.", "Sent after the new session."] as const;
    for (const text of [first, second, third, "/new", after]) await send(page, text);
    const chat = await json(await request.get(f.chatPath));
    const queue = async () => json(await request.get(`/api/issues/${chat.id}/queued-comments`));
    const stored = async () => {
      const ids: string[] = (await queue()).waitingCommentIds ?? [];
      const comments = await json(await request.get(`/api/issues/${chat.id}/comments`));
      const bodies = new Map<string, string>(comments.map((c: { id: string; body: string }) => [c.id, c.body]));
      return ids.map(id => bodies.get(id)).filter(body => body !== "/new");
    };
    // Four ids can include /new while the last send is still in flight.
    await expect.poll(stored, { timeout: 20_000 }).toEqual([first, second, third, after]);
    const drawn = () => drawnTexts(page, [first, second, third, after]);
    const up = page.getByRole("button", { name: "Move message up" });
    await expect(up).toHaveCount(2, { timeout: 20_000 });
    const order = /\/api\/issues\/[^/]+\/queued-comments\/order$/;
    let answer = () => {};
    const answered = new Promise<void>(resolve => { answer = resolve; });
    await page.route(order, async route => { await answered; await route.continue(); });
    await log(page).getByText(third).hover();
    await up.last().click();
    await expect.poll(drawn).toEqual([first, third, second, after]);
    expect(await stored(), "the server has not been asked yet").toEqual([first, second, third, after]);
    answer();
    await expect.poll(stored).toEqual([first, third, second, after]);
    await expect(up.first()).toBeEnabled();
    expect(await drawn()).toEqual([first, third, second, after]);
  } finally {
    await f.restore();
  }
});

test("waiting messages stand in the order the server delivers them", async ({ page, request }) => {
  const f = await setup(request);
  try {
    await page.goto(f.route);
    await send(page, { action: "hold" });
    await expect(log(page).getByText("Provider is streaming and ready to stop.")).toBeVisible({ timeout: 60_000 });
    const texts = ["Sent first.", "Sent second.", "Sent third."];
    for (const text of texts) await send(page, text);
    await expect(page.getByRole("button", { name: "Delete message" })).toHaveCount(3, { timeout: 20_000 });
    await inOrder(page, texts);
    const chat = await json(await request.get(f.chatPath));
    const queue = await json(await request.get(`/api/issues/${chat.id}/queued-comments`));
    const ids = queue.entries.map((entry: { comment: { id: string } }) => entry.comment.id);
    await json(await request.put(`/api/issues/${chat.id}/queued-comments/order`, { data: {
      queueId: queue.queueId, revision: queue.revision, orderedCommentIds: [...ids].reverse(),
    } }));
    await page.reload();
    await expect(page.getByRole("button", { name: "Delete message" })).toHaveCount(3, { timeout: 30_000 });
    const served = [...texts].reverse();
    await inOrder(page, served);
    // Delivery changes the bubble, not its place: the first one is answered now, the others still wait.
    const places = await watchPlaces(page, served);
    await log(page).getByText(served[0]!, { exact: true }).hover();
    await page.getByRole("button", { name: "Stop this reply and answer this message now" }).click();
    const handingOver = async () => (await json(await request.get(`/api/issues/${chat.id}/queued-comments`))).executionWait?.reason === "interrupt_handoff";
    await expect.poll(handingOver, { timeout: 20_000 }).toBe(true);
    await page.waitForTimeout(3_000);
    await inOrder(page, served);
    expect(await places()).toEqual(Object.fromEntries(served.map(text => [text, ["log"]])));
    // A page opened while the first one is on its way says the same: this order, and that the agent has none of them yet.
    await page.goto(`/${f.company.issuePrefix}/issues`);
    await page.goto(f.route);
    await expect(log(page).getByText(served[2]!, { exact: true })).toBeVisible({ timeout: 30_000 });
    const unheard = page.locator('[data-delivery-state="unheard"]');
    for (const text of served) await expect(unheard.filter({ hasText: text })).toHaveCount(1, { timeout: 10_000 });
    await inOrder(page, served);
    expect(await handingOver(), "the first one was still on its way").toBe(true);
    await page.reload();
    await expect(log(page).getByText(served[2]!, { exact: true })).toBeVisible({ timeout: 30_000 });
    await page.waitForTimeout(2_000);
    await inOrder(page, served);
  } finally {
    await f.restore();
  }
});
