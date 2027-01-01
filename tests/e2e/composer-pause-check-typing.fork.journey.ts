import { expect, test, type APIRequestContext, type Page, type Route } from "@playwright/test";
import { json, setup } from "./agent-chat.shared";

// Fork-only: while the page is still asking whether a task is paused, its message box takes text and nothing is
// sent. The journey holds that one answer back with a real server behind it, types, and then lets the answer go.
test.use({ trace: "retain-on-failure", actionTimeout: 10_000 });
test.setTimeout(150_000);

const CHECKING = "Checking whether this task is paused…";
const screens = [
  { name: "desktop", viewport: { width: 1280, height: 900 }, hasTouch: false, isMobile: false },
  { name: "phone", viewport: { width: 390, height: 844 }, hasTouch: true, isMobile: true },
];

async function holdPauseAnswer(page: Page) {
  const held: Route[] = [];
  let holding = true;
  await page.route("**/api/issues/*/tree-control/state", async (route) => {
    if (holding) held.push(route);
    else await route.continue();
  });
  return {
    asked: () => expect.poll(() => held.length).toBeGreaterThan(0),
    async answer() {
      holding = false;
      await Promise.all(held.splice(0).map((route) => route.continue()));
    },
  };
}

const composer = (page: Page) => page.getByTestId("task-chat-composer-input").last();
const editor = (page: Page) => composer(page).getByRole("textbox");
const sendButton = (page: Page) => page.getByTestId("task-chat-composer-send").last();
const bodies = async (request: APIRequestContext, issueId: string) =>
  (await json(await request.get(`/api/issues/${issueId}/comments`)))
    .filter((comment: { authorAgentId: string | null }) => !comment.authorAgentId)
    .map((comment: { body: string }) => comment.body);

/** A person presses into the box and types. The box is drawn and says it is still checking. */
async function typeWhileChecking(page: Page, text: string) {
  await expect(editor(page)).toBeVisible({ timeout: 30_000 });
  await expect(composer(page).getByText(CHECKING)).toBeVisible();
  await editor(page).click();
  await page.keyboard.type(text);
  await expect(editor(page)).toHaveText(text);
}

/** The keys that change the work mode once the page knows: none may while it is still asking. */
async function tryModeShortcuts(page: Page) {
  for (const keys of ["Shift+Tab", "Control+Period", "Meta+Period"]) {
    await editor(page).press(keys);
    await expect(page.getByTestId("task-chat-composer-mode")).toHaveCount(0);
  }
  await expect(editor(page)).toBeFocused();
}

/** Every way to send or add something, tried while the answer is still out. */
async function trySending(page: Page) {
  await expect(sendButton(page)).toBeDisabled();
  // The controls beside the box look as they did while the whole box waited: greyed.
  await expect(page.getByTestId("task-chat-composer-add")).toBeDisabled();
  for (const keys of ["Enter", "Control+Enter", "Meta+Enter", "Control+Alt+Enter", "Control+Shift+Enter"]) {
    await editor(page).press(keys);
  }
  // The controls beside the box stay held: nothing in them can be pressed or reached.
  for (const control of [page.getByTestId("task-chat-composer-add"), sendButton(page)]) {
    await expect(control.locator("xpath=ancestor-or-self::*[@inert]")).not.toHaveCount(0);
  }
  await editor(page).evaluate((element) => {
    const data = new DataTransfer();
    data.items.add(new File(["made-up"], "made-up.txt", { type: "text/plain" }));
    element.dispatchEvent(new ClipboardEvent("paste", { clipboardData: data, bubbles: true, cancelable: true }));
    element.dispatchEvent(new DragEvent("dragenter", { dataTransfer: data, bubbles: true, cancelable: true }));
    element.dispatchEvent(new DragEvent("drop", { dataTransfer: data, bubbles: true, cancelable: true }));
  });
}

for (const screen of screens) {
  test.describe(screen.name, () => {
    test.use({ viewport: screen.viewport, hasTouch: screen.hasTouch, isMobile: screen.isMobile });

    for (const where of ["task", "agent chat"] as const) {
      test(`${where}: the box takes text while the pause check is out, and only sending waits`, async ({ page, request }, testInfo) => {
        const f = await setup(request);
        try {
          const issue = where === "task"
            ? await json(await request.post(`/api/companies/${f.company.id}/issues`, {
              data: { title: "Type while the page is still asking", status: "backlog", assigneeAgentId: f.agent.id },
            }))
            : await json(await request.post(f.chatPath, { data: {} }));
          const posted: string[] = [];
          const changed: string[] = [];
          page.on("request", (sent) => {
            const path = new URL(sent.url()).pathname;
            if (sent.method() !== "GET" && /\/(comments|attachments)\b/.test(path)) posted.push(path);
            if (sent.method() === "PATCH" && /\/issues\/[^/]+$/.test(path)) changed.push(path);
          });
          const pause = await holdPauseAnswer(page);
          await page.goto(where === "task" ? `/${f.company.issuePrefix}/issues/${issue.identifier}` : f.route);
          await pause.asked();
          const text = "Typed while the page was still asking.";
          await typeWhileChecking(page, text);
          await tryModeShortcuts(page);
          await trySending(page);
          await page.screenshot({ path: testInfo.outputPath(`${screen.name}-${where.replace(" ", "-")}-1-checking.png`) });
          await expect(editor(page)).toHaveText(text);
          expect(posted).toEqual([]);
          expect(await bodies(request, issue.id)).toEqual([]);

          await pause.answer();
          await expect(composer(page).getByText(CHECKING)).toHaveCount(0);
          // The same box, still holding the words and the cursor.
          await expect(editor(page)).toBeFocused();
          await expect(editor(page)).toHaveText(text);
          await expect(sendButton(page)).toBeEnabled();
          await page.screenshot({ path: testInfo.outputPath(`${screen.name}-${where.replace(" ", "-")}-2-answered.png`) });
          await sendButton(page).click();
          await expect.poll(() => bodies(request, issue.id)).toEqual([text]);
          await expect(editor(page)).toHaveText("");
          // Sent as it was typed, in the mode it was typed in.
          expect(changed).toEqual([]);
          expect((await json(await request.get(`/api/issues/${issue.id}`))).workMode).toBe("standard");
          // With the answer there, the same keys work again.
          await editor(page).press("Shift+Tab");
          await expect(page.getByTestId("task-chat-composer-mode")).toHaveCount(1);
        } finally {
          await f.restore();
        }
      });
    }

    test("everything else in the dock waits too: a task's Approve cannot be pressed until the answer is there", async ({ page, request }, testInfo) => {
      const f = await setup(request);
      try {
        const task = await json(await request.post(`/api/companies/${f.company.id}/issues`, { data: {
          title: "Approval waits with the rest", status: "in_progress", assigneeAgentId: f.agent.id,
          executionPolicy: { stages: [{ type: "approval", participants: [{ type: "user", userId: "local-board" }] }] },
        } }));
        const routed = await json(await request.patch(`/api/issues/${task.id}`, { data: { status: "done", comment: "Made-up work is ready." } }));
        expect(routed.executionState?.status, JSON.stringify(routed.executionState)).toBe("pending");
        const pause = await holdPauseAnswer(page);
        await page.goto(`/${f.company.issuePrefix}/issues/${task.identifier}`);
        await pause.asked();
        const approve = page.getByTestId("execution-stage-approve");
        await expect(approve).toBeVisible({ timeout: 30_000 });
        const heldAround = approve.locator("xpath=ancestor-or-self::*[@inert]");
        await expect(heldAround).not.toHaveCount(0);
        await editor(page).click();
        await page.keyboard.type("The box still takes text.");
        await expect(editor(page)).toHaveText("The box still takes text.");
        await page.screenshot({ path: testInfo.outputPath(`${screen.name}-approval-4-checking.png`) });
        await pause.answer();
        await expect(heldAround).toHaveCount(0);
        await page.getByTestId("execution-stage-decision-note").fill("Looks right.");
        await expect(approve).toBeEnabled();
      } finally {
        await f.restore();
      }
    });

    test("a reply is running: Stop waits, greyed, until the answer is there", async ({ page, request }) => {
      const f = await setup(request);
      try {
        const chat = await json(await request.post(f.chatPath, { data: {} }));
        const hold = `fixture:${Buffer.from(JSON.stringify({ action: "hold" })).toString("base64url")}`;
        await json(await request.post(`/api/issues/${chat.id}/comments`, { data: { body: hold, clientRequestId: crypto.randomUUID() } }));
        await expect.poll(async () => (await json(await request.get(`/api/issues/${chat.id}/comments`)))
          .some((comment: { authorAgentId: string | null }) => comment.authorAgentId), { timeout: 60_000 }).toBe(true);
        const pause = await holdPauseAnswer(page);
        await page.goto(f.route);
        await pause.asked();
        const stop = page.getByTestId("task-chat-composer-stop");
        await expect(stop).toBeVisible({ timeout: 30_000 });
        await expect(stop).toBeDisabled();
        await editor(page).click();
        await page.keyboard.type("Typed beside a running reply.");
        // With words in the box the send button takes Stop's place, and a second Stop may stand beside it.
        await expect(sendButton(page)).toBeDisabled();
        for (const control of await stop.all()) await expect(control).toBeDisabled();
        await pause.answer();
        await expect(sendButton(page)).toBeEnabled();
        for (const control of await stop.all()) await expect(control).toBeEnabled();
      } finally {
        await f.restore();
      }
    });

    test("paused task: words typed while the pause check is out are not sent and are there after Resume", async ({ page, request }, testInfo) => {
      const f = await setup(request);
      try {
        const issue = await json(await request.post(`/api/companies/${f.company.id}/issues`, {
          data: { title: "Paused while the page is still asking", status: "backlog", assigneeAgentId: f.agent.id },
        }));
        await json(await request.post(`/api/issues/${issue.id}/tree-holds`, {
          data: { mode: "pause", reason: "Made-up pause.", releasePolicy: { strategy: "manual" } },
        }));
        const pause = await holdPauseAnswer(page);
        await page.goto(`/${f.company.issuePrefix}/issues/${issue.identifier}`);
        await pause.asked();
        const text = "Keep these words until I resume.";
        await typeWhileChecking(page, text);
        await editor(page).press("Enter");
        await editor(page).press("Control+Enter");
        await pause.answer();
        const takeover = page.getByTestId("paused-composer-takeover");
        await expect(takeover).toContainText("Your draft is saved.");
        await page.screenshot({ path: testInfo.outputPath(`${screen.name}-paused-3.png`) });
        expect(await bodies(request, issue.id)).toEqual([]);
        await page.reload();
        await expect(takeover).toContainText("Your draft is saved.");
        await takeover.getByRole("button", { name: "Resume task" }).click();
        await page.getByRole("dialog").getByRole("button", { name: "Resume work", exact: true }).click();
        await expect(editor(page)).toHaveText(text);
        expect(await bodies(request, issue.id)).toEqual([]);
      } finally {
        await f.restore();
      }
    });
  });
}
