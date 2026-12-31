import { rm, writeFile } from "node:fs/promises";
import { expect, test, type Page } from "@playwright/test";
import { json, send, setup } from "./agent-chat.shared";

test.setTimeout(420_000);

// A person has a task open and stops its agent. Another agent has just written there, and its message starts nothing by itself: it waits
// for the person's next message. The page says so by itself. Nobody reloads it or comes back to its window.
// Needs real runnerd and the deterministic Codex provider:
// --config tests/e2e/playwright-runner-native.config.ts with PAPERCLIP_STOP_FAKE_CODEX and PAPERCLIP_RUNNER_BINARY. A scripted agent's task doesn't
// stay in this state: seconds after a Stop the server blocks it, until somebody confirms what the script did.
test.skip(!process.env.PAPERCLIP_STOP_FAKE_CODEX, "Set PAPERCLIP_STOP_FAKE_CODEX and PAPERCLIP_RUNNER_BINARY for real runnerd.");
const WAITS = "Agent messages waiting for you to write", NONE = "No agent messages waiting";
const DESKTOP = { width: 1440, height: 900 }, PHONE = { width: 390, height: 844 };

/** Another agent, as a script. The task it is given says what to write on which task, or which of its messages to take back there. */
const COLLEAGUE = `
const headers = { Authorization: "Bearer " + process.env.PAPERCLIP_API_KEY, "Content-Type": "application/json" };
const api = async (path, method = "GET", body) => {
  const response = await fetch(process.env.PAPERCLIP_API_URL + "/api" + path, { method, headers, ...(body ? { body: JSON.stringify(body) } : {}) });
  if (!response.ok) throw new Error(method + " " + path + ": " + response.status + " " + await response.text());
  return response.json();
};
(async () => {
  const own = await api("/issues/" + (await api("/heartbeat-runs/" + process.env.PAPERCLIP_RUN_ID)).contextSnapshot.issueId);
  const { task, say = [], takeBack = [] } = JSON.parse(own.description);
  for (const body of say) await api("/issues/" + task + "/comments", "POST", { body });
  for (const id of takeBack) await api("/issues/" + task + "/comments/" + id + "?mode=cancel", "DELETE");
  await api("/issues/" + own.id, "PATCH", { status: "done", comment: "Told them." });
})();`;

const log = (page: Page) => page.getByTestId("task-chat-scroller");
const notices = (page: Page) => log(page).getByTestId("task-chat-system-notice").filter({ hasText: /agent messages waiting/i });

test("after each Stop the open page names the messages of other agents that wait, and after the next message that nothing does", async ({ page, request, browser }, testInfo) => {
  const f = await setup(request), settings = "/api/instance/settings/experimental", hold = `${process.env.PAPERCLIP_STOP_CODEX_LOG}.hold`;
  const native = (await json(await request.get(settings))).enableNativeRunner as boolean;
  const picture = (name: string) => page.screenshot({ path: testInfo.outputPath(`${name}.png`) });
  try {
    const agent = async (name: string, adapter: object) => await json(await request.post(`/api/companies/${f.company.id}/agents`, { data: { name, role: "engineer",
      runtimeConfig: { heartbeat: { enabled: false, wakeOnDemand: true } }, ...adapter } })) as { id: string };
    const assign = async (to: { id: string }, title: string, description?: string) => await json(await request.post(`/api/companies/${f.company.id}/issues`,
      { data: { title, description, status: "todo", assigneeAgentId: to.id } })) as { id: string; identifier: string };
    await json(await request.patch(settings, { data: { enableNativeRunner: true } }));
    const worker = await agent("Worker", { adapterType: "paperclip_runner", adapterConfig: { provider: "codex", model: "gpt-5.1-codex-mini", lifecycleMode: "per_turn" } });
    // The test server's own loaders are not for the script.
    const colleague = await agent("Colleague", { adapterType: "process",
      adapterConfig: { command: "env", args: ["-u", "NODE_OPTIONS", process.execPath, "-e", COLLEAGUE], graceSec: 1 } });
    // Setting an agent up starts its provider once too, and that start has to end.
    await expect.poll(async () => (await json(await request.get(`/api/agents/${worker.id}`))).lifecycleState, { timeout: 60_000 }).toBe("ready");
    await writeFile(hold, "");
    const task = await assign(worker, "Check May");
    type Comment = { id: string; body: string; authorType: string; presentation: { title?: string } | null };
    const comments = async () => await json(await request.get(`/api/issues/${task.id}/comments?order=asc`)) as Comment[];
    const saved = async () => (await comments()).filter(comment => /agent messages waiting/i.test(comment.presentation?.title ?? "")).map(comment => comment.presentation!.title);
    const live = async () => await json(await request.get(`/api/issues/${task.id}/live-runs`)) as { id: string; status: string }[];

    const atWork = async () => {
      let run: { id: string } | undefined;
      await expect.poll(async () => { [run] = await live(); return run ? (await json(await request.get(`/api/heartbeat-runs/${run.id}/events?limit=1000`)) as { eventType: string }[])
        .map(event => event.eventType) : []; }, { timeout: 60_000, message: "the model is at work" }).toContain("turn.started");
      return run!.id;
    };

    await page.setViewportSize(DESKTOP);
    await page.goto(`/${f.company.issuePrefix}/issues/${task.identifier}`);
    await atWork();
    await expect(page.getByRole("button", { name: "Stop", exact: true })).toBeVisible({ timeout: 60_000 });
    let loads = 0;
    page.on("framenavigated", frame => { if (frame === page.mainFrame()) loads += 1; });

    // 1. The agent is at work, and another agent writes.
    await assign(colleague, "Tell the worker", JSON.stringify({ task: task.id, say: ["Only April, please.", "June can wait."] }));
    await expect(log(page).getByText("June can wait.")).toBeVisible({ timeout: 60_000 });
    expect(await saved(), "the run may still take them").toEqual([]);

    // 2. The person stops the agent.
    await page.getByRole("button", { name: "Stop", exact: true }).click();
    await expect.poll(saved, { timeout: 60_000, message: "the server has written the notice" }).toEqual([WAITS]);
    await expect(notices(page), "the open page shows it without a reload").toHaveCount(1, { timeout: 10_000 });
    await expect(notices(page)).toContainText(WAITS);
    await notices(page).getByRole("button").first().click();
    await expect(notices(page)).toContainText("2 messages from agents are waiting. Send a message, and this task's agent reads them all.");
    await picture("1-two-wait-desktop");

    // Two more tabs have the task open, and lose their connection, the live one too, as on a laptop that sleeps: one now, one after the next step.
    const tab = async (seen = (other: Page) => expect(notices(other)).toContainText(WAITS, { timeout: 60_000 }), offline = true) => {
      const context = await browser.newContext({ baseURL: testInfo.project.use.baseURL, viewport: DESKTOP }), other = await context.newPage();
      let asleep = false;
      const lines: { close(): Promise<void> }[] = [];
      await context.routeWebSocket(/.*/, line => { if (asleep) void line.close(); else lines.push(line, line.connectToServer()); });
      await other.goto(`/${f.company.issuePrefix}/issues/${task.identifier}`);
      await seen(other);
      await other.waitForLoadState("networkidle");
      // The page loads some parts ahead, this one among them. A part that is cut off by the lost connection breaks the page later on, which is a fault of its own.
      await other.waitForFunction(() => performance.getEntriesByType("resource").some(entry => entry.name.includes("TaskChatQueuedMessages")), undefined, { timeout: 60_000 });
      await expect.poll(() => lines.length, { message: "the page has its live line" }).toBeGreaterThan(0);
      asleep = true;
      await context.setOffline(offline);
      for (const line of lines) await line.close();
      return { page: other, comesBack: async (live = true) => { asleep = !live; await context.setOffline(false); }, close: () => context.close() };
    };
    const early = await tab();

    // The other agent takes one back. Nothing else happens on the task that could make the page read it again.
    const june = (await comments()).find(comment => comment.body === "June can wait.")!;
    await assign(colleague, "Take one back", JSON.stringify({ task: task.id, takeBack: [june.id] }));
    const one = "1 message from an agent is waiting. Send a message, and this task's agent reads both.";
    await expect.poll(async () => (await comments()).filter(comment => comment.body === one).length, { timeout: 60_000, message: "the server has changed the notice" }).toBe(1);
    await expect(notices(page), "the open page follows without a reload").toContainText(one, { timeout: 10_000 });
    await expect(notices(page)).toHaveCount(1);
    await expect(log(page).getByText("June can wait.")).toHaveCount(0);
    await picture("2-one-waits-desktop");
    expect((await json(await request.get(`/api/issues/${task.id}`))).status, "nothing else came of it").toBe("in_progress");
    expect(await live()).toEqual([]);

    const late = await tab(), linked = await tab(undefined, false);
    await linked.page.route("**/recent-comments*", route => route.abort());

    // The same on a phone.
    await page.setViewportSize(PHONE);
    await expect(notices(page)).toHaveCount(1);
    await notices(page).scrollIntoViewIfNeeded();
    await expect(notices(page)).toBeInViewport();
    await picture("3-one-waits-phone");

    // 3. The person writes. The agent is given both, and the open page says that nothing waits any more.
    const given = async () => {
      const runs = await json(await request.get(`/api/companies/${f.company.id}/heartbeat-runs?agentId=${worker.id}`)) as { id: string; createdAt: string }[];
      return await json(await request.get(`/api/heartbeat-runs/${runs.sort((a, b) => a.createdAt.localeCompare(b.createdAt)).at(-1)!.id}`));
    };
    const ids = async (...bodies: string[]) => (await comments()).filter(comment => bodies.includes(comment.body)).map(comment => comment.id);
    await send(page, "Go on.");
    await expect.poll(saved, { timeout: 60_000, message: "the server has changed the notice" }).toEqual([NONE]);
    await expect(notices(page), "the open page follows without a reload").toContainText(NONE, { timeout: 10_000 });
    await expect(notices(page)).toHaveCount(1);
    await picture("4-nothing-waits-phone");
    await page.setViewportSize(DESKTOP);
    await expect(notices(page)).toContainText(NONE);
    await picture("5-nothing-waits-desktop");
    const second = await atWork();
    expect((await given()).contextSnapshot.wakeCommentIds, "the agent was given both").toEqual(await ids("Only April, please.", "Go on."));

    // 4. While it works on that, more messages come than the page reads at once. The notice isn't among the newest ones any more. The page follows it
    // there too: a block has words of its own.
    const six = ["One.", "Two.", "Three.", "Four.", "Five.", "Six."];
    await assign(colleague, "Tell the worker more", JSON.stringify({ task: task.id, say: six }));
    await expect(log(page).getByText("Six.")).toBeVisible({ timeout: 60_000 });
    await expect(notices(page), "the run may still take them").toContainText(NONE);
    if (!await notices(page).getByText("for your next message").isVisible()) await notices(page).getByRole("button").first().click();
    for (const [data, words] of [[{ status: "blocked", unblockDescriptor: { owner: "board", action: "Choose the month." } }, "for this task to be unblocked."],
      [{ status: "in_progress" }, "for your next message."]] as const) {
      await json(await request.patch(`/api/issues/${task.id}`, { data }));
      await expect(notices(page), "the open page follows without a reload").toContainText(`No agent messages are waiting ${words}`, { timeout: 15_000 });
    }

    // 5. The person stops the agent a second time, from another page: on this one the button still says "Stopping…" from the first time, until it is
    // loaded again. The one notice now stands below the messages, where the person is, and names them all.
    await json(await request.post(`/api/heartbeat-runs/${second}/cancel`, { data: {} }));
    await expect.poll(saved, { timeout: 60_000, message: "the server has written the notice" }).toEqual([WAITS]);
    const namesAllBelow = async (when: string) => {
      await expect(notices(page), when).toContainText(WAITS, { timeout: 10_000 });
      await expect(notices(page), when).toHaveCount(1);
      const all = "6 messages from agents are waiting. Send a message, and this task's agent reads them all.";
      if (!await notices(page).getByText(all).isVisible()) await notices(page).getByRole("button").first().click();
      await expect(notices(page), when).toContainText(all);
      const [message, notice] = [await log(page).getByText("Six.").boundingBox(), await notices(page).boundingBox()];
      expect(notice!.y, `${when}: below the messages`).toBeGreaterThan(message!.y);
    };
    await namesAllBelow("the open page");
    await picture("6-second-stop-desktop");
    expect(loads, "nobody loaded the page again").toBe(0);
    await page.reload();
    await expect(log(page).getByText("Six.")).toBeVisible({ timeout: 60_000 });
    await namesAllBelow("after a reload");
    await picture("7-second-stop-after-reload-desktop");
    await page.setViewportSize(PHONE);
    await notices(page).scrollIntoViewIfNeeded();
    await namesAllBelow("on a phone");
    await picture("8-second-stop-phone");

    // 6. The next message takes all six along, and a seventh comes. The early tab is back: it has missed a whole exchange, and the notice, the last thing
    // that it had read, stands behind it now.
    await send(page, "Now July.");
    await expect(notices(page), "the page follows again").toContainText(NONE, { timeout: 60_000 });
    const third = await atWork();
    expect((await given()).contextSnapshot.wakeCommentIds, "the agent was given all of them").toEqual(await ids(...six, "Now July."));
    const missedNothing = async (other: Page, last: string) => {
      await expect(log(other).getByText(last, { exact: true }), "the tab is back").toBeVisible({ timeout: 60_000 });
      for (const message of ["Go on.", ...six, "Now July."]) await expect(log(other).getByText(message, { exact: true }), `${message} is there`).toHaveCount(1);
      await expect(notices(other)).toHaveCount(1);
      await expect(notices(other)).toContainText(NONE);
    };
    await assign(colleague, "Tell the worker one thing", JSON.stringify({ task: task.id, say: ["Seven."] }));
    await expect(log(page).getByText("Seven.")).toBeVisible({ timeout: 60_000 });
    await early.comesBack();
    await missedNothing(early.page, "Seven.");
    await early.page.screenshot({ path: testInfo.outputPath("9-a-tab-comes-back.png") });
    await early.close();

    // The other tab comes back when the notice is no longer among the newest messages.
    const more = ["Eight.", "Nine.", "Ten.", "Eleven.", "Twelve."];
    await assign(colleague, "Tell the worker the rest", JSON.stringify({ task: task.id, say: more }));
    await expect(log(page).getByText("Twelve.")).toBeVisible({ timeout: 60_000 });
    await late.comesBack();
    await missedNothing(late.page, "Twelve.");
    await late.close();

    // A third one has a bad connection: its live line is gone, and it can't read the newest messages either. The person follows a link to one of them,
    // and that one shows by itself. It's no sign that the page has read those before it.
    const [nine] = await ids("Nine.");
    await linked.page.evaluate(id => { location.hash = `#comment-${id}`; }, nine);
    await expect(log(linked.page).getByText("Nine.", { exact: true })).toBeVisible({ timeout: 60_000 });
    await expect(log(linked.page).getByText("Go on.", { exact: true })).toHaveCount(0);
    await linked.page.unroute("**/recent-comments*");
    await linked.comesBack();
    await missedNothing(linked.page, "Twelve.");
    await linked.close();

    // 7. A tab is away for longer than one read brings back, and the notice stands exactly at the end of the first read. It moves before the second.
    const says = (other: Page, text: string) => expect(log(other).getByText(text, { exact: true }), `${text} is there`).toBeVisible({ timeout: 60_000 });
    const stop = async (run: string) => {
      await json(await request.post(`/api/heartbeat-runs/${run}/cancel`, { data: {} }));
      await expect.poll(saved, { timeout: 60_000, message: "the server has written the notice" }).toEqual([WAITS]);
    };
    const slow = await tab(other => says(other, "Twelve."));
    const rows = Array.from({ length: 49 }, (_, index) => `Row ${index + 1}.`), ten = Array.from({ length: 10 }, (_, index) => `Note ${index + 1}.`);
    await assign(colleague, "Tell the worker every row", JSON.stringify({ task: task.id, say: rows }));
    await says(page, "Row 49.");
    await stop(third);
    const order = (await comments()).map(comment => comment.presentation?.title ?? comment.body);
    expect(order.indexOf(WAITS) - order.indexOf("Twelve."), "the notice ends the first read of 50").toBe(50);
    await send(page, "Now August.");
    await expect.poll(saved, { timeout: 60_000 }).toEqual([NONE]);
    const fourth = await atWork();
    await assign(colleague, "Tell the worker ten notes", JSON.stringify({ task: task.id, say: ten }));
    await says(page, "Note 10.");
    // The person has the agent take the notes at once, so that none of them still waits when the tab comes back. Then one more comes.
    await json(await request.post(`/api/issues/${task.id}/comments`, { data: { body: "Read the notes now.", interrupt: true } }));
    await expect.poll(async () => (await live()).map(run => run.id), { timeout: 60_000, message: "the next turn has taken over" }).not.toContain(fourth);
    const fifth = await atWork();
    expect((await given()).contextSnapshot.wakeCommentIds, "the agent was given the notes").toEqual(expect.arrayContaining(await ids(...ten)));
    await assign(colleague, "Tell the worker one thing more", JSON.stringify({ task: task.id, say: ["One more."] }));
    await says(page, "One more.");
    let answered = () => {}, goOn = () => {};
    const firstRead = new Promise<void>(resolve => { answered = resolve; }), held = new Promise<void>(resolve => { goOn = resolve; });
    await slow.page.route(url => url.pathname.endsWith("/comments") && url.searchParams.get("order") === "asc", async route => {
      const response = await route.fetch();
      answered();
      await held;
      await route.fulfill({ response });
    });
    await slow.comesBack(false);
    await firstRead;
    await stop(fifth);
    await send(page, "Now September.");
    await expect.poll(saved, { timeout: 60_000 }).toEqual([NONE]);
    goOn();
    await says(slow.page, "Now September.");
    for (const message of ["Now August.", ...ten, "Read the notes now.", "One more."]) await expect(log(slow.page).getByText(message, { exact: true }), `${message} is there`).toHaveCount(1);
    await slow.page.screenshot({ path: testInfo.outputPath("10-the-notice-moved-between-two-reads.png") });
    await slow.close();

    // 8. The person's last message is long ago, and the newest two are taken back while a tab is away. It goes on from the third, not from the person's.
    const sixth = await atWork();
    const old = ["Old one.", "Old two.", "Old three.", "Old four.", "Old five.", "Old six."], last = ["May.", "June.", "July."];
    await assign(colleague, "Tell the worker nine things", JSON.stringify({ task: task.id, say: [...old, ...last] }));
    await says(page, "July.");
    await stop(sixth);
    const compact = await tab();
    await says(compact.page, "Now September.");
    const from: string[] = [];
    compact.page.on("request", sent => { const url = new URL(sent.url()); if (url.pathname.endsWith("/comments") && url.searchParams.get("order") === "asc") from.push(url.searchParams.get("after") ?? "the start"); });
    const [left, middle, newest] = await ids(...last), [september] = await ids("Now September.");
    await assign(colleague, "Take two back", JSON.stringify({ task: task.id, takeBack: [newest, middle] }));
    await expect.poll(async () => (await comments()).filter(comment => comment.body.startsWith("7 messages from agents are waiting.")).length, { timeout: 60_000 }).toBe(1);
    await compact.comesBack();
    await expect.poll(() => from.includes(left!), { timeout: 60_000, message: "the tab goes on from the newest message that is left" }).toBe(true);
    await compact.page.waitForLoadState("networkidle");
    expect(from, "the tab doesn't read on from the person's old message").not.toContain(september);
    expect(from).not.toContain("the start");
    await compact.page.screenshot({ path: testInfo.outputPath("11-two-taken-back-while-away.png") });
    await compact.close();

    // 9. The last message takes everything along.
    await rm(hold);
    await send(page, "Now October.");
    await expect(notices(page), "the page follows").toContainText(NONE, { timeout: 60_000 });
    await expect.poll(async () => (await given()).status, { timeout: 60_000 }).toBe("succeeded");
    expect((await given()).contextSnapshot.wakeCommentIds, "the agent was given all of them").toEqual(await ids(...old, "May.", "Now October."));
  } finally {
    await rm(hold, { force: true });
    await request.patch(settings, { data: { enableNativeRunner: native } });
    await f.restore();
  }
});
