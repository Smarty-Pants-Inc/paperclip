import { randomUUID } from "node:crypto";
import { once } from "node:events";
import { createServer, request as ask } from "node:http";
import { connect, type AddressInfo, type Socket } from "node:net";
import { expect, test, type Page } from "@playwright/test";
import { json, send, setup } from "./agent-chat.shared";

// Ours. While the server restarts, the front door answers 502 in its place. An open page must outlive that: it stays as it is,
// a reload waits for the server and comes back by itself, and nothing the person wrote is lost.
test.setTimeout(150_000);

/** A front door before the real server, as a proxy is: 502 for everything, and no live line, while the server is away. */
async function frontDoor(server: URL) {
  let away = false, gone: RegExp | null = null;
  const lines = new Set<Socket>();
  const door = createServer((incoming, outgoing) => {
    if (away) { outgoing.writeHead(502, { "Content-Type": "text/html" }).end("<h1>502 Bad Gateway</h1>"); return; }
    if (gone?.test(incoming.url!)) { outgoing.writeHead(404).end(); return; }
    const passed = ask({ host: server.hostname, port: server.port, method: incoming.method, path: incoming.url, headers: incoming.headers }, answer => {
      outgoing.writeHead(answer.statusCode!, answer.headers);
      answer.pipe(outgoing);
    });
    passed.on("error", () => outgoing.destroy());
    incoming.pipe(passed);
  });
  door.on("upgrade", (incoming, socket: Socket, head) => {
    if (away) { socket.end("HTTP/1.1 502 Bad Gateway\r\n\r\n"); return; }
    const line = connect(Number(server.port), server.hostname, () => {
      const headers = incoming.rawHeaders.flatMap((name, index, all) => index % 2 ? [] : [`${name}: ${all[index + 1]}`]);
      line.write(`${incoming.method} ${incoming.url} HTTP/1.1\r\n${headers.join("\r\n")}\r\n\r\n`);
      line.write(head);
      line.pipe(socket).pipe(line);
    });
    for (const end of [line, socket]) { lines.add(end); end.on("error", () => {}).on("close", () => { lines.delete(end); line.destroy(); socket.destroy(); }); }
  });
  door.listen(0, "127.0.0.1");
  await once(door, "listening");
  return {
    origin: `http://localhost:${(door.address() as AddressInfo).port}`,
    leave() { away = true; for (const line of lines) line.destroy(); },
    comeBack(without: RegExp | null = null) { away = false; gone = without; },
    async close() { for (const line of lines) line.destroy(); door.closeAllConnections(); door.close(); await once(door, "close"); },
  };
}

const composer = (page: Page) => page.getByTestId("task-chat-composer-input").last().locator('[contenteditable="true"],textarea').first();
const waiting = (page: Page) => page.getByRole("heading", { name: "We’ll be right back" });
/** A chat opened by its address is drawn before the server has answered this. Another part of the app opens only after it. */
const healthAnswer = (page: Page) => page.waitForResponse(answer => new URL(answer.url()).pathname === "/api/health" && answer.ok(), { timeout: 30_000 });
const shot = async (page: Page, name: string) => { await page.screenshot({ path: test.info().outputPath(`${name}.png`) }); };

test("an open chat outlives a restart of the server, with what the person wrote", async ({ page, request, baseURL }) => {
  const f = await setup(request), door = await frontDoor(new URL(baseURL!));
  try {
    const chat = await json(await request.post(`/api/companies/${f.company.id}/chats/${f.agent.id}`, { data: {} }));
    await json(await request.post(`/api/issues/${chat.id}/comments`, { data: { body: "A message from before", clientRequestId: randomUUID() } }));
    const address = `${door.origin}/${f.company.issuePrefix}/chats/${f.agent.id}`;
    await page.goto(address);
    // A browser keeps the page's files from its second visit on: the worker that keeps them starts during the first.
    await page.evaluate(() => navigator.serviceWorker.ready.then(() => undefined));
    await page.reload();
    const before = page.getByText("A message from before", { exact: true }).first();
    await expect(before).toBeVisible({ timeout: 30_000 });
    await expect.poll(() => page.evaluate(() => Boolean(navigator.serviceWorker.controller))).toBe(true);
    await composer(page).click();
    await page.keyboard.type("Half a sentence");
    await page.waitForTimeout(1_500);

    // The open page stays, with the chat and the text on it.
    const documents: string[] = [];
    page.on("request", sent => { if (sent.isNavigationRequest() && sent.frame() === page.mainFrame()) documents.push(sent.url()); });
    door.leave();
    await page.waitForTimeout(12_000);
    await expect(before).toBeVisible();
    await expect(composer(page)).toContainText("Half a sentence");
    expect(documents, "whole pages asked for while the server is away").toEqual([]);
    await shot(page, "open-page-while-away");

    // A reload in that time waits, says so, and keeps the address.
    await page.reload();
    await expect(waiting(page)).toBeVisible();
    await expect(page.getByText("This page opens again by itself. You don’t need to reload it.")).toBeVisible();
    await expect(page.getByText("Your messages are saved, and so is the one you were typing.")).toBeVisible();
    expect(page.url()).toBe(address);
    await shot(page, "waiting-page");
    await page.waitForTimeout(6_000);
    await expect(waiting(page), "the page still waits after it asked").toBeVisible();

    // Nobody touches it: the chat is back, and the text with it.
    door.comeBack();
    await expect(before).toBeVisible({ timeout: 30_000 });
    expect(page.url()).toBe(address);
    await expect(composer(page)).toContainText("Half a sentence");
    await shot(page, "back-again");
  } finally { await door.close(); await f.restore(); }
});

for (const reloaded of [false, true]) test(`a message sent while the server is away is kept${reloaded ? " over a reload" : ""}, and arrives by itself once`, async ({ page, request, baseURL }) => {
  const f = await setup(request), door = await frontDoor(new URL(baseURL!));
  try {
    const chat = await json(await request.post(`/api/companies/${f.company.id}/chats/${f.agent.id}`, { data: {} }));
    await page.goto(`${door.origin}/${f.company.issuePrefix}/chats/${f.agent.id}`);
    await expect(composer(page)).toBeVisible({ timeout: 30_000 });
    await page.evaluate(() => navigator.serviceWorker.ready.then(() => undefined));
    await composer(page).click();
    await page.keyboard.type("Sent into the restart");
    await page.waitForTimeout(1_000);
    door.leave();
    await page.getByTestId("task-chat-composer-send").last().click();
    await expect(page.getByText("Your message is saved on this device.")).toBeVisible({ timeout: 20_000 });
    await shot(page, "sent-while-away");
    if (reloaded) {
      await page.reload();
      await expect(waiting(page)).toBeVisible();
    } else await page.waitForTimeout(8_000);
    door.comeBack();
    // By itself, and once.
    const arrived = async () => (await json(await request.get(`/api/issues/${chat.id}/comments`)) as { body: string }[]).filter(({ body }) => body === "Sent into the restart").length;
    await expect.poll(arrived, { timeout: 30_000 }).toBe(1);
    await expect(page.getByText("Your message is saved on this device.")).toHaveCount(0, { timeout: 20_000 });
    await page.waitForTimeout(5_000);
    expect(await arrived()).toBe(1);
    await shot(page, "sent-after");
  } finally { await door.close(); await f.restore(); }
});

test("a part of the app that was never opened waits for the server too", async ({ page, request, baseURL }) => {
  const f = await setup(request), door = await frontDoor(new URL(baseURL!));
  try {
    const health = healthAnswer(page);
    await page.goto(`${door.origin}/${f.company.issuePrefix}/chats/${f.agent.id}`);
    await expect(composer(page)).toBeVisible({ timeout: 30_000 });
    await (await health).finished();
    await page.evaluate(() => navigator.serviceWorker.ready.then(() => undefined));
    door.leave();
    const target = `/${f.company.issuePrefix}/company/settings/instance/environments`;
    await page.evaluate(path => { history.pushState(null, "", path); dispatchEvent(new PopStateEvent("popstate")); }, target);
    await page.waitForTimeout(12_000);
    await shot(page, "other-part-while-away");
    await expect(waiting(page)).toBeVisible();
    expect(await page.locator("body").innerText()).not.toMatch(/Bad Gateway|hit an error|Paperclip/);
    door.comeBack();
    await expect(page.getByText("Enable Environments in instance experimental settings to manage shared execution targets.")
      .or(page.getByTestId("instance-settings-environments-section"))).toBeVisible({ timeout: 40_000 });
  } finally { await door.close(); await f.restore(); }
});

test("a part of the app that is still missing when the server is back ends in the error page", async ({ page, request, baseURL }) => {
  const f = await setup(request), door = await frontDoor(new URL(baseURL!));
  try {
    const health = healthAnswer(page);
    await page.goto(`${door.origin}/${f.company.issuePrefix}/chats/${f.agent.id}`);
    await expect(composer(page)).toBeVisible({ timeout: 30_000 });
    await (await health).finished();
    door.leave();
    await page.evaluate(path => { history.pushState(null, "", path); dispatchEvent(new PopStateEvent("popstate")); }, `/${f.company.issuePrefix}/company/settings/instance/environments`);
    await expect(waiting(page)).toBeVisible({ timeout: 10_000 });
    door.comeBack(/^\/assets\/CompanyEnvironments-/);
    // Three reloads, the last after five seconds, as for any part that is missing.
    await expect(page.getByText(/hit an error/)).toBeVisible({ timeout: 45_000 });
    await expect(page.getByRole("button", { name: "Reload page" })).toBeVisible();
    await expect(waiting(page)).toHaveCount(0);
  } finally { await door.close(); await f.restore(); }
});

/** The whole pages that are asked for from now on. */
const wholePages = (page: Page) => {
  const asked: string[] = [];
  page.on("request", sent => { if (sent.isNavigationRequest() && sent.frame() === page.mainFrame()) asked.push(sent.url()); });
  return asked;
};

test("a waiting message that is being edited keeps its new text over a reload", async ({ page, request, baseURL }) => {
  const f = await setup(request), door = await frontDoor(new URL(baseURL!));
  try {
    await page.goto(`${door.origin}${f.route}`);
    await expect(composer(page)).toBeVisible({ timeout: 30_000 });
    await page.evaluate(() => navigator.serviceWorker.ready.then(() => undefined));
    await send(page, { action: "hold" });
    await expect(page.getByText("Provider is streaming and ready to stop.")).toBeVisible({ timeout: 60_000 });
    await send(page, "Book the small room.");
    const message = page.getByTestId("task-chat-scroller").getByText("Book the small room.");
    await expect(message).toBeVisible({ timeout: 10_000 });
    await expect(page.getByRole("button", { name: "Edit message" })).toHaveCount(1, { timeout: 20_000 });
    await message.hover();
    await page.getByRole("button", { name: "Edit message" }).click();
    await expect(composer(page)).toContainText("Book the small room.");
    await composer(page).press("ControlOrMeta+a");
    await composer(page).pressSequentially("Book the large room, with");
    door.leave();
    await page.reload();
    await expect(waiting(page)).toBeVisible();
    door.comeBack();
    await expect(page.getByText("Editing queued message")).toBeVisible({ timeout: 40_000 });
    await expect(composer(page)).toHaveText("Book the large room, with");
    await shot(page, "edit-again");
    await composer(page).press("ControlOrMeta+End");
    await composer(page).pressSequentially(" a screen.");
    await page.getByRole("button", { name: /save/i }).last().click();
    const chat = await json(await request.get(f.chatPath));
    const stored = async () => (await json(await request.get(`/api/issues/${chat.id}/queued-comments`))).entries.map((entry: { comment: { body: string } }) => entry.comment.body);
    await expect.poll(stored, { timeout: 20_000 }).toEqual(["Book the large room, with a screen."]);
    // Saved: the next reload opens no editor.
    await page.reload();
    await expect(page.getByTestId("task-chat-scroller").getByText("Book the large room, with a screen.")).toBeVisible({ timeout: 30_000 });
    await page.waitForTimeout(2_000);
    await expect(page.getByText("Editing queued message")).toHaveCount(0);
    await expect(composer(page)).toHaveText("");
  } finally { await door.close(); await f.restore(); }
});

test("two tabs that edit two waiting messages keep their own", async ({ page, context, request, baseURL }) => {
  const f = await setup(request), door = await frontDoor(new URL(baseURL!));
  try {
    await page.goto(`${door.origin}${f.route}`);
    await expect(composer(page)).toBeVisible({ timeout: 30_000 });
    await send(page, { action: "hold" });
    await expect(page.getByText("Provider is streaming and ready to stop.")).toBeVisible({ timeout: 60_000 });
    await send(page, "Book the small room.");
    await send(page, "Order the lunch.");
    await expect(page.getByRole("button", { name: "Edit message" })).toHaveCount(2, { timeout: 20_000 });
    const second = await context.newPage();
    await second.goto(`${door.origin}${f.route}`);
    const edit = async (tab: Page, message: string, which: 0 | 1, words: string) => {
      await tab.bringToFront();
      const line = tab.getByTestId("task-chat-scroller").getByText(message);
      await expect(line).toBeVisible({ timeout: 30_000 });
      await expect(tab.getByRole("button", { name: "Edit message" })).toHaveCount(2, { timeout: 20_000 });
      await line.hover();
      await tab.getByRole("button", { name: "Edit message" }).nth(which).click();
      await expect(composer(tab)).toContainText(message);
      await composer(tab).press("ControlOrMeta+a");
      await composer(tab).pressSequentially(words);
    };
    await edit(page, "Book the small room.", 0, "Book the large room.");
    await edit(second, "Order the lunch.", 1, "Order the dinner.");
    // One gives up; the other still has its text after a reload.
    await second.getByRole("button", { name: "Cancel" }).click();
    await page.reload();
    await expect(page.getByText("Editing queued message")).toBeVisible({ timeout: 40_000 });
    await expect(composer(page)).toHaveText("Book the large room.");
    await second.reload();
    await expect(composer(second)).toBeVisible({ timeout: 30_000 });
    await second.waitForTimeout(2_000);
    await expect(second.getByText("Editing queued message")).toHaveCount(0);
  } finally { await door.close(); await f.restore(); }
});

test("a part of the app that was pointed at but not opened while the server was away does not reload the page later", async ({ page, request, baseURL }) => {
  const f = await setup(request), door = await frontDoor(new URL(baseURL!));
  try {
    await page.goto(`${door.origin}${f.route}`);
    await expect(composer(page)).toBeVisible({ timeout: 30_000 });
    const pages = wholePages(page);
    door.leave();
    const newTask = page.getByRole("button", { name: /^New task$/i }).first();
    // Upstream has the window's code in the page, so nothing is asked for ahead any more. Pointing at it changes nothing for the open page.
    await newTask.hover();
    await page.waitForTimeout(1_000);
    await composer(page).click();
    await page.keyboard.type("Typed after that");
    await page.waitForTimeout(4_000);
    door.comeBack();
    await page.waitForTimeout(12_000);
    expect(pages, "whole pages asked for").toEqual([]);
    await expect(composer(page)).toContainText("Typed after that");
    // Asked for, it opens: at once, or after the page has reloaded itself for it.
    const task = page.getByRole("dialog").locator('[contenteditable="true"],textarea').first();
    await expect(async () => {
      if (!(await task.isVisible())) await newTask.click({ timeout: 2_000 });
      await expect(task).toBeVisible({ timeout: 4_000 });
    }).toPass({ timeout: 60_000 });
    // The chat's own composer, behind the window.
    await expect(page.getByTestId("task-chat-composer-input").first()).toContainText("Typed after that");
    await shot(page, "new-task-open");
  } finally { await door.close(); await f.restore(); }
});
