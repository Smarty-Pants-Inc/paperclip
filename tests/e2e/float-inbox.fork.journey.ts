import type { Locator, Page, TestInfo } from "@playwright/test";
import { expect, test, type Float, type Person } from "./float.shared";

// The Inbox and the question card in Float. A question, a yes or no, a hire and a stuck task each stand in one row that
// opens in place. One tap answers, and the answer can be taken back before it is sent. What somebody else did with your
// request is there to read. What you put away is under Waiting or Archived, and what was decided is under History.

const LONG = { timeout: 45_000 };

/** A picture of what the person sees, beside the film, in the results folder of the test. */
async function picture(page: Page, info: TestInfo, name: string) {
  // Rows and cards slide into place; the picture is taken when they have arrived.
  await page.waitForFunction(() => document.getAnimations().every((motion) => motion.playState !== "running" || motion.effect?.getTiming().iterations === Infinity));
  await page.screenshot({ path: info.outputPath(`${name}.png`) });
}

/** A finger on the phone, a mouse on the computer. */
async function press(target: Locator) {
  await expect(target).toBeVisible(LONG);
  if (await target.page().evaluate(() => navigator.maxTouchPoints > 0)) await target.tap();
  else await target.click();
}

/** How many parts of an open row have slid sideways, out of sight. */
const slidSideways = (open: Locator) => open.evaluate((element) => [...element.querySelectorAll("*")].filter((part) => part.scrollLeft !== 0).length);

type Task = { id: string; identifier: string };
type Card = { id: string; status: string; result: { answers?: { questionId: string; optionIds: string[]; otherText?: string }[] } | null };

async function askAbout(float: Float, asker: Person, title: string, card: Record<string, unknown>) {
  const task = await asker.ok<Task>("POST", `/api/companies/${float.company.id}/issues`, { title: `${title} (task)`, status: "todo" });
  const made = await asker.ok<Card>("POST", `/api/issues/${task.id}/interactions`, { continuationPolicy: "none", title, ...card });
  return { task, id: made.id };
}

const oneQuestion = (title: string) => ({
  kind: "ask_user_questions",
  payload: {
    version: 1,
    questions: [{
      id: "q1", prompt: title, selectionMode: "single", required: true,
      options: [
        { id: "rye", label: "Rye", description: "Dense, keeps for a week", recommended: true },
        { id: "wheat", label: "Wheat", description: "Light, sells faster" },
      ],
    }],
  },
});

const read = async (person: Person, taskId: string, cardId: string) =>
  (await person.ok<Card[]>("GET", `/api/issues/${taskId}/interactions`)).find((card) => card.id === cardId)!;

/** The page's own title. Today's bar above the page names it too. */
const titled = (page: Page, name: string) => page.getByRole("main").getByRole("heading", { name, exact: true, level: 1 });

/** Goes to the Inbox the way people do: from another page, over the sidebar or the phone's bar. */
async function goToInbox(person: Person) {
  const page = await person.open("/issues");
  await press(page.getByRole("link", { name: /^Inbox/ }).filter({ visible: true }).first());
  await expect(titled(page, "Inbox")).toBeVisible(LONG);
  return page;
}

const inbox = (page: Page) => page.getByRole("region", { name: "Inbox", exact: true });
/** One thing in the Inbox. Its first button is the row that opens it. */
const row = (page: Page, title: string) => page.locator(".fl-in-item").filter({ hasText: title });
const rowButton = (page: Page, title: string) => row(page, title).locator("button.fl-row").first();
async function openRow(page: Page, title: string) {
  const button = rowButton(page, title);
  await expect(button).toBeVisible(LONG);
  if (await button.getAttribute("aria-expanded") !== "true") await press(button);
  await expect(button).toHaveAttribute("aria-expanded", "true");
  // Until it has opened all the way, a scroll of the test's own moves what it is about to press.
  const inside = row(page, title).locator(".fl-in-card").first();
  await expect(inside).toBeVisible(LONG);
  await inside.evaluate(async (card) => {
    for (let height = -1, same = 0; same < 5;) {
      await new Promise(requestAnimationFrame);
      const now = card.closest(".fl-in-item")!.getBoundingClientRect().height;
      same = now === height ? same + 1 : 0;
      height = now;
    }
  });
  return row(page, title);
}
/** The switch over the rows: all, what needs an answer, what is to read. */
const show = (page: Page, name: string) => press(inbox(page).getByRole("group", { name: "Show" }).getByRole("button", { name, exact: true }));
const option = (scope: Locator | Page, label: string) => scope.getByRole("radio", { name: new RegExp(`^${label}`) });
const undo = (scope: Locator) => scope.getByRole("button", { name: "Undo" });
/** A card whose answer waits: it says what was chosen, its buttons have given way, and Undo stands in their place. */
async function expectChosen(card: Locator, chosen: string, gone: string[]) {
  await expect(card.getByRole("status").filter({ hasText: `You chose: ${chosen}` })).toBeVisible();
  for (const name of gone) await expect(card.getByRole("button", { name, exact: true })).toHaveCount(0);
  // Nothing has been sent, so nothing says that it is being sent.
  await expect(card.getByText(/Approving|Rejecting|Sending/).filter({ visible: true })).toHaveCount(0);
  await expect(undo(card)).toBeVisible();
}

/** Taking an answer back is no error, and the card says none. A moment passes first: an error would come just after. */
async function expectNoError(page: Page, card: Locator) {
  await page.waitForTimeout(500);
  await expect(card.getByText(/Taken back|Try again|went wrong|Could not/i)).toHaveCount(0);
}

/** Every answer the browser sends, so that "nothing was sent" can be read off at the end. */
function watchAnswers(page: Page) {
  const sent: string[] = [];
  page.on("request", (request) => {
    if (request.method() === "POST" && /\/(respond|accept|reject|approve)$/.test(request.url())) sent.push(`${request.url().split("/").pop()} ${request.postData() ?? ""}`);
  });
  return sent;
}

/** The note at the foot is on the screen and covers neither the message field nor the cards that are docked on it. */
async function expectNoteAboveField(page: Page) {
  const note = page.locator(".fl-undo");
  const dock = page.getByTestId("task-chat-composer-dock");
  await expect(note).toBeVisible();
  await expect.poll(async () => {
    const [over, under] = [await note.boundingBox(), await dock.boundingBox()];
    return over && under ? Math.floor(under.y - (over.y + over.height)) : -1;
  }, { timeout: 4_000 }).toBeGreaterThanOrEqual(0);
  expect((await note.boundingBox())!.y).toBeGreaterThanOrEqual(0);
  // Its middle is the field's middle.
  await expect.poll(async () => {
    const [over, under] = [await note.boundingBox(), await dock.boundingBox()];
    return over && under ? Math.abs(over.x + over.width / 2 - (under.x + under.width / 2)) : 99;
  }, { timeout: 2_000 }).toBeLessThanOrEqual(1);
}

async function openFromMenu(page: Page, entry: RegExp) {
  await press(inbox(page).getByRole("button", { name: "More", exact: true }));
  await press(page.getByRole("menuitem", { name: entry }));
}

test("with nothing waiting the Inbox says so, and its other piles open and lead back", async ({ float }, info) => {
  const page = await goToInbox(float.member);
  await expect(inbox(page)).toContainText("Nothing waits for you", LONG);
  await expect(inbox(page).getByRole("heading", { name: "You’re all caught up" })).toBeVisible();
  // No switch between kinds of things while there is nothing to sort.
  await expect(inbox(page).getByRole("group", { name: "Show" })).toHaveCount(0);
  await picture(page, info, "empty");

  await openFromMenu(page, /^History/);
  await expect(titled(page, "History")).toBeVisible(LONG);
  await expect(page.getByText("No decisions handled by you or for you yet.")).toBeVisible(LONG);
  await picture(page, info, "history-empty");
  await press(page.getByRole("main").getByRole("link", { name: "Inbox", exact: true }));
  await openFromMenu(page, /^Archived/);
  await expect(page.getByRole("heading", { name: "Nothing archived" })).toBeVisible(LONG);
  await page.reload();
  await expect(titled(page, "Archived")).toBeVisible(LONG);
});

test("one tap answers, Undo takes it back before it is sent, and the answer stays", async ({ float }, info) => {
  const { member } = float;
  const title = "Which bread opens the shop?";
  const card = await askAbout(float, member, title, oneQuestion(title));
  const page = await goToInbox(member);
  const sent = watchAnswers(page);
  await expect(inbox(page)).toContainText("1 thing waits for you", LONG);
  await expect(inbox(page).getByRole("heading", { name: "Needs your answer" })).toBeVisible();
  // Nothing is only to be read, and that view says so instead of staying blank.
  await show(page, "To read");
  await expect(inbox(page).getByRole("heading", { name: "Nothing to read" })).toBeVisible();
  await expect(row(page, title)).toHaveCount(0);
  await show(page, "All");
  let open = await openRow(page, title);
  await expect(option(open, "Rye")).toContainText("Suggested");
  await expect(option(open, "Wheat")).not.toContainText("Suggested");
  await picture(page, info, "question-open");

  await press(option(open, "Wheat"));
  await expect(open.getByRole("status").filter({ hasText: "You answered: Wheat" })).toBeVisible();
  await picture(page, info, "question-held");
  await press(undo(open).first());
  await expect(option(open, "Wheat")).toBeVisible();
  expect((await read(member, card.task.id, card.id)).status).toBe("pending");

  // The second choice is the only one that ever leaves the browser.
  await press(option(open, "Rye"));
  await expect.poll(async () => (await read(member, card.task.id, card.id)).status, { timeout: 30_000 }).toBe("answered");
  expect((await read(member, card.task.id, card.id)).result?.answers).toEqual([{ questionId: "q1", optionIds: ["rye"] }]);
  expect(sent).toHaveLength(1);

  await page.reload();
  await expect(inbox(page)).toContainText("Nothing waits for you", LONG);
  await expect(row(page, title)).toHaveCount(0);
  await openFromMenu(page, /^History/);
  await expect(page.getByRole("main")).toContainText(title, LONG);
  await picture(page, info, "history");

  // A link somebody kept to a card that waits opens that card.
  const second = "Which flour do we order?";
  const kept = await askAbout(float, member, second, oneQuestion(second));
  await page.goto(float.url(`/decisions?decisionId=${kept.id}`));
  await expect(option(row(page, second), "Rye")).toBeVisible(LONG);
  open = row(page, second);
  await expect(open.locator("button.fl-row").first()).toHaveAttribute("aria-expanded", "true");
});

test("two questions in one card take two choices, and a card takes an own answer", async ({ float }, info) => {
  const { member } = float;
  const two = await askAbout(float, member, "Two things about Saturday", {
    kind: "ask_user_questions",
    payload: {
      version: 1,
      questions: [
        { id: "when", prompt: "When do we open?", selectionMode: "single", required: true, options: [{ id: "8", label: "At eight" }, { id: "9", label: "At nine" }] },
        { id: "who", prompt: "Who should hear about it?", selectionMode: "multi", options: [{ id: "k", label: "Kim" }, { id: "s", label: "Sam" }] },
      ],
    },
  });
  const title = "What is the new cake called?";
  const own = await askAbout(float, member, title, oneQuestion(title));
  const page = await goToInbox(member);

  let open = await openRow(page, "Two things about Saturday");
  await press(option(open, "At eight"));
  await press(open.getByRole("button", { name: "Next", exact: true }));
  await press(open.getByRole("checkbox", { name: "Kim" }));
  await press(open.getByRole("checkbox", { name: "Sam" }));
  await picture(page, info, "two-questions");
  await press(open.getByRole("button", { name: "Submit answers" }));
  await expect(open.getByRole("status").filter({ hasText: "You answered: At eight, Kim, Sam" })).toBeVisible();
  await expect.poll(async () => (await read(member, two.task.id, two.id)).status, { timeout: 30_000 }).toBe("answered");

  open = await openRow(page, title);
  await press(open.getByTestId("question-other-answer-composer"));
  await expect(open.getByTestId("question-other-answer-composer").getByRole("textbox")).toBeFocused();
  await page.keyboard.type("The Saturday one");
  await picture(page, info, "own-answer");
  await press(open.getByRole("button", { name: "Submit answers" }));
  await expect.poll(async () => (await read(member, own.task.id, own.id)).status, { timeout: 30_000 }).toBe("answered");

  await page.reload();
  await expect(inbox(page)).toContainText("Nothing waits for you", LONG);
  expect((await read(member, two.task.id, two.id)).result?.answers).toEqual([
    { questionId: "when", optionIds: ["8"] }, { questionId: "who", optionIds: ["k", "s"] },
  ]);
  expect((await read(member, own.task.id, own.id)).result?.answers).toEqual([{ questionId: "q1", optionIds: [], otherText: "The Saturday one" }]);
});

test("a yes or no and a hire can be taken back in the card, then answered", async ({ float }, info) => {
  const { owner, company } = float;
  const title = "Send the newsletter to all readers?";
  const second = "Print the old menu again?";
  const yesNo = { kind: "request_confirmation", payload: { version: 1, prompt: title, acceptLabel: "Send it", rejectLabel: "Hold it" } };
  const sending = await askAbout(float, owner, title, yesNo);
  const printing = await askAbout(float, owner, second, {
    kind: "request_confirmation", payload: { version: 1, prompt: second, acceptLabel: "Print it", rejectLabel: "Keep the new one", allowDeclineReason: false },
  });
  const hire = await owner.ok<{ id: string }>("POST", `/api/companies/${company.id}/approvals`, {
    type: "hire_agent", payload: { name: "Nils Numbers", role: "general", title: "Keeps the books", adapterType: "process", adapterConfig: { command: "true" } },
  });
  const hireStatus = async () => (await owner.ok<{ status: string }>("GET", `/api/approvals/${hire.id}`)).status;
  const page = await goToInbox(owner);
  const sent = watchAnswers(page);

  let open = await openRow(page, title);
  await press(open.getByRole("button", { name: "Send it" }));
  await expectChosen(open, "Send it", ["Send it", "Hold it"]);
  await picture(page, info, "yes-held");
  await press(undo(open));
  await expect(open.getByRole("button", { name: "Send it" })).toBeEnabled();
  await expectNoError(page, open);
  expect((await read(owner, sending.task.id, sending.id)).status).toBe("pending");
  await press(open.getByRole("button", { name: "Send it" }));
  await expect.poll(async () => (await read(owner, sending.task.id, sending.id)).status, { timeout: 30_000 }).toBe("accepted");
  // Its row leaves before the next one is pressed; a row that moves takes a press elsewhere.
  await expect(row(page, title)).toHaveCount(0, LONG);

  open = await openRow(page, "Keeps the books");
  await press(open.getByRole("button", { name: "Approve hire" }));
  await expectChosen(open, "Approve hire", ["Approve hire", "Reject"]);
  await picture(page, info, "hire-held");
  await press(undo(open));
  await expect(open.getByRole("button", { name: "Approve hire" })).toBeEnabled();
  expect(await hireStatus()).toBe("pending");
  // On a phone the hire's configuration has the same two buttons, and they wait for Undo in the same way.
  if (info.project.use.hasTouch) {
    await press(open.getByRole("button", { name: "View configuration" }).last());
    const sheet = page.getByTestId("mobile-coordinator-review-sheet");
    await press(sheet.getByRole("button", { name: "Approve", exact: true }));
    await expectChosen(sheet, "Approve", ["Approve", "Reject", "Request revision"]);
    await picture(page, info, "hire-held-in-panel");
    await press(undo(sheet));
    await expect(sheet.getByRole("button", { name: "Approve", exact: true })).toBeEnabled();
    expect(await hireStatus()).toBe("pending");
    await page.keyboard.press("Escape");
    await expect(sheet).toHaveCount(0);
  }
  await press(open.getByRole("button", { name: "Approve hire" }));
  await expect.poll(hireStatus, { timeout: 30_000 }).toBe("approved");

  // A "no" on the card as the task shows it works the same way.
  await page.goto(float.url(`/issues/${printing.task.identifier}`));
  const main = page.getByRole("main");
  await press(main.getByRole("button", { name: "Keep the new one" }));
  await expectChosen(main, "Keep the new one", ["Keep the new one", "Print it"]);
  await picture(page, info, "no-held-on-task");
  await press(undo(main));
  await expect(main.getByRole("button", { name: "Keep the new one" })).toBeEnabled();
  await expectNoError(page, main);
  expect((await read(owner, printing.task.id, printing.id)).status).toBe("pending");
  await press(main.getByRole("button", { name: "Keep the new one" }));
  await expect.poll(async () => (await read(owner, printing.task.id, printing.id)).status, { timeout: 30_000 }).toBe("rejected");
  expect(sent.map((call) => call.split(" ")[0])).toEqual(["accept", "approve", "reject"]);

  await page.goto(float.url("/decisions"));
  await expect(inbox(page)).toContainText("Nothing waits for you", LONG);
  await expect(row(page, title)).toHaveCount(0);
  await expect(row(page, "Keeps the books")).toHaveCount(0);
});

test("somebody who asks to join is let in or turned down with Undo too", async ({ float }, info) => {
  const { admin, company } = float;
  const invite = await admin.ok<{ token: string }>("POST", `/api/companies/${company.id}/invites`, { allowedJoinTypes: "agent" });
  const stranger = await float.visitor();
  const asked = await stranger.request.post(`/api/invites/${invite.token}/accept`, { data: { requestType: "agent", agentName: "Delivery helper", adapterType: "http" } });
  expect(asked.status()).toBe(202);
  const status = async () => (await admin.ok<{ status: string }[]>("GET", `/api/companies/${company.id}/join-requests`))[0]!.status;

  // It is for everybody who runs the company, so it waits under Company alerts.
  const page = await goToInbox(admin);
  const sent = watchAnswers(page);
  await openFromMenu(page, /^Company alerts/);
  const open = await openRow(page, "Delivery helper");
  await press(open.getByRole("button", { name: "Approve access" }));
  await expectChosen(open, "Approve access", ["Approve access", "Decline"]);
  await picture(page, info, "join-held");
  await press(undo(open));
  await expect(open.getByRole("button", { name: "Decline" })).toBeEnabled();
  expect(await status()).toBe("pending_approval");
  await press(open.getByRole("button", { name: "Decline" }));
  await expectChosen(open, "Decline", ["Approve access", "Decline"]);
  await expect.poll(status, { timeout: 30_000 }).toBe("rejected");
  expect(sent.map((call) => call.split(" ")[0])).toEqual(["reject"]);
});

test("a stuck task is one row that leads to the task", async ({ float }, info) => {
  const { member, company } = float;
  const task = await member.ok<Task>("POST", `/api/companies/${company.id}/issues`, { title: "Fix the oven", status: "blocked" });
  const page = await goToInbox(member);
  const open = await openRow(page, "Fix the oven");
  await expect(open).toContainText("No one is working on it");
  await picture(page, info, "stuck");
  await press(open.getByRole("link", { name: "Open task" }));
  await expect(page).toHaveURL(new RegExp(`/issues/${task.identifier}`));
});

test("what you snooze waits under Waiting, and what you archive can be brought back", async ({ float }, info) => {
  const { member } = float;
  const later = "Do we paint the door?";
  const gone = "Do we keep the old sign?";
  await askAbout(float, member, later, oneQuestion(later));
  await askAbout(float, member, gone, oneQuestion(gone));
  const page = await goToInbox(member);
  const cardMenu = async (title: string) => {
    const open = await openRow(page, title);
    await press(open.locator("[data-attention-close-trigger]"));
    // The card under its menu stays where it is.
    expect(await slidSideways(open)).toBe(0);
  };

  await cardMenu(later);
  await press(page.getByRole("menuitem", { name: /^Snooze/ }));
  await press(page.getByRole("menuitem", { name: /^Tomorrow/ }));
  await expect(row(page, later)).toHaveCount(0, LONG);
  await cardMenu(gone);
  await press(page.getByRole("menuitem", { name: /^Archive/ }));
  await expect(row(page, gone)).toHaveCount(0, LONG);
  await page.reload();
  await expect(inbox(page)).toContainText("Nothing waits for you", LONG);

  // One line under the rows, and only while something waits.
  await press(inbox(page).getByRole("link", { name: /^Waiting/ }));
  await expect(titled(page, "Waiting")).toBeVisible(LONG);
  await expect(row(page, later)).toBeVisible(LONG);
  // What is put away does not ask for an answer in a heading of its own.
  await expect(inbox(page).getByRole("heading", { name: "Needs your answer" })).toHaveCount(0);
  await picture(page, info, "waiting");
  await press(page.getByRole("main").getByRole("link", { name: "Inbox", exact: true }));

  await openFromMenu(page, /^Archived/);
  await expect(titled(page, "Archived")).toBeVisible(LONG);
  await expect(row(page, gone)).toBeVisible(LONG);
  await expect(inbox(page).getByRole("heading", { name: "Needs your answer" })).toHaveCount(0);
  await picture(page, info, "archived");
  await cardMenu(gone);
  await press(page.getByRole("menuitem", { name: /^Restore/ }));
  await press(page.getByRole("main").getByRole("link", { name: "Inbox", exact: true }));
  await expect(row(page, gone)).toBeVisible(LONG);
  await page.reload();
  await expect(row(page, gone)).toBeVisible(LONG);
  await expect(row(page, later)).toHaveCount(0);
});

test("the owner answers your question on its task, and you read that they did", async ({ float }, info) => {
  const { member, owner } = float;
  const title = "Which jam goes on the shelf?";
  const card = await askAbout(float, member, title, oneQuestion(title));
  const onTask = await owner.open(`/issues/${card.task.identifier}`);
  const main = onTask.getByRole("main");
  await expect(option(main, "Wheat")).toBeVisible(LONG);
  await picture(onTask, info, "card-on-task");
  await press(option(main, "Wheat"));
  await expect(main.getByRole("status").filter({ hasText: "You answered: Wheat" })).toBeVisible();
  await expect.poll(async () => (await read(owner, card.task.id, card.id)).status, { timeout: 30_000 }).toBe("answered");
  await onTask.reload();
  await expect(option(main, "Wheat")).toHaveCount(0, LONG);

  const page = await goToInbox(member);
  await expect(inbox(page).getByRole("heading", { name: "To read" })).toBeVisible(LONG);
  await expect(inbox(page)).toContainText("Nothing waits for you");
  // With something to read, the page does not also say that there is nothing.
  await expect(inbox(page)).not.toContainText("caught up");
  await show(page, "Needs an answer");
  await expect(inbox(page).getByRole("heading", { name: "You’re all caught up" })).toBeVisible();
  await show(page, "All");
  const update = inbox(page).locator(".fl-item").filter({ hasText: title });
  await press(update.locator("button.fl-row"));
  await expect(update.getByRole("button", { name: "Dismiss" })).toBeVisible();
  // Each thing once: the row already says who answered.
  await expect(update.getByText(`Answered by ${owner.name}`).filter({ visible: true })).toHaveCount(1);
  await picture(page, info, "to-read");
  await press(update.getByRole("button", { name: "Dismiss" }));
  await expect(update).toHaveCount(0, LONG);
  await page.reload();
  await expect(inbox(page)).toContainText("Nothing waits for you", LONG);
  await expect(inbox(page).getByRole("heading", { name: "To read" })).toHaveCount(0);
});

test("on a task the note stands above the message field, however tall it is", async ({ float }, info) => {
  const { member } = float;
  const title = "Which tea do we pour?";
  const card = await askAbout(float, member, title, oneQuestion(title));
  const page = await member.open(`/issues/${card.task.identifier}`);
  const main = page.getByRole("main");
  await expect(option(main, "Wheat")).toBeVisible(LONG);
  const dock = page.getByTestId("task-chat-composer-dock");
  const field = dock.locator(".paperclip-task-chat-composer").locator("textarea, [contenteditable='true']").first();
  const short = (await dock.boundingBox())!.height;
  await press(field);
  await expect(field).toBeFocused();
  for (const line of ["One", "Two", "Three", "Four", "Five"]) {
    await page.keyboard.type(line);
    if (line !== "Five") await page.keyboard.press("Shift+Enter");
  }
  await expect.poll(async () => (await dock.boundingBox())!.height).toBeGreaterThan(short + 40);
  await press(option(main, "Wheat"));
  await expectNoteAboveField(page);
  await picture(page, info, "note-above-field");
  await press(undo(main));

  // A keyboard takes the lower part of the screen, and the field moves up. The note goes with it.
  const size = page.viewportSize()!;
  await page.setViewportSize({ width: size.width, height: size.height - 280 });
  // On a phone this leaves the card no room: it folds to one line with its name, and opens again when asked to.
  const folded = page.getByTestId("task-chat-composer-takeover").getByRole("button", { name: "See more" });
  if (info.project.use.hasTouch) {
    await expect(folded).toBeInViewport({ ratio: 1 });
    await press(folded);
  }
  await expect(option(main, "Rye")).toBeInViewport();
  await picture(page, info, "question-above-keyboard");
  await press(option(main, "Rye"));
  await expectNoteAboveField(page);
  await picture(page, info, "note-above-keyboard");
  await press(undo(main));
  await page.setViewportSize(size);

  // On a page without a field it stands at the foot again.
  await press(option(main, "Wheat"));
  await expectNoteAboveField(page);
  await press(page.getByRole("link", { name: /^Inbox/ }).filter({ visible: true }).first());
  await expect(titled(page, "Inbox")).toBeVisible(LONG);
  await expect.poll(async () => {
    const box = await page.locator(".fl-undo").boundingBox();
    return box ? size.height - (box.y + box.height) : size.height;
  }, { timeout: 4_000 }).toBeLessThan(100);
  await press(page.locator(".fl-undo").getByRole("button", { name: "Undo" }));
  expect((await read(member, card.task.id, card.id)).status).toBe("pending");
});

test("under a long question Next and Submit stay in sight, and with the text twice as large everything can still be reached", async ({ float, playwright }, info) => {
  const { member } = float;
  const places = ["Mill Lane Bakery", "Harbour Ovens", "The bakery beside the town hall", "None of them"];
  const ask = (id: string, prompt: string) => ({ id, prompt, selectionMode: "single", required: true, options: places.map((label, index) => ({ id: `${id}${index}`, label, description: "They deliver before seven in the morning and take back what isn’t sold." })) });
  const title = "Who bakes the bread for the spring festival on the market square?";
  const card = await askAbout(float, member, title, { kind: "ask_user_questions", payload: { version: 1, title, questions: [ask("bread", "Which bakery makes the bread?"), ask("rolls", "And which one the rolls?")] } });
  const state = await (await member.open("/issues")).context().storageState();
  const { launchOptions, channel, baseURL, hasTouch, isMobile, viewport } = info.project.use;
  for (const letters of [16, 32]) {
    const browser = await playwright.chromium.launch({ ...launchOptions, channel, args: [...(launchOptions?.args ?? []), `--blink-settings=defaultFontSize=${letters}`] });
    try {
      const page = await (await browser.newContext({ storageState: state, baseURL, hasTouch, isMobile, viewport })).newPage();
      /** All of it is on the screen, and nothing lies over its middle. */
      const inSight = (target: Locator) => expect.poll(() => target.evaluate((element) => {
        const { left, top, right, bottom } = element.getBoundingClientRect();
        return left >= 0 && right <= innerWidth && top >= 0 && bottom <= innerHeight && element.contains(document.elementFromPoint((left + right) / 2, (top + bottom) / 2));
      })).toBe(true);

      // In the Inbox the number before a question is one piece.
      await page.goto(float.url("/decisions"));
      const open = await openRow(page, title);
      const number = open.getByText("1.", { exact: true });
      await expect(number).toBeVisible();
      expect(await number.evaluate((element) => { const range = document.createRange(); range.selectNodeContents(element); return new Set([...range.getClientRects()].map((line) => Math.round(line.top))).size; })).toBe(1);

      // On the task the name of the question can be read, and what closes the card can be pressed.
      await page.goto(float.url(`/issues/${card.task.identifier}`));
      const docked = page.getByTestId("task-chat-composer-takeover");
      await expect(docked.getByRole("radio").first()).toBeVisible(LONG);
      const name = docked.getByTestId("task-chat-composer-takeover-title-slot").getByText(title);
      expect((await name.boundingBox())!.width).toBeGreaterThan(150);
      for (const button of [docked.getByRole("button", { name: /^(See less|Collapse)/ }), docked.getByRole("button", { name: /^Dismiss/ })]) await inSight(button);
      const [next, submit] = [docked.getByRole("button", { name: "Next", exact: true }), docked.getByRole("button", { name: "Submit answers" })];
      const last = docked.getByRole("radio", { name: /^None of them/ });
      // On a phone with the usual letters nobody has to look for the button; with larger ones the card moves as a whole.
      const pinned = Boolean(hasTouch) && letters === 16;
      await picture(page, info, `long-question-${letters}`);
      if (pinned) {
        await inSight(next);
        expect((await next.boundingBox())!.height).toBeGreaterThanOrEqual(43.5);
      }
      await last.scrollIntoViewIfNeeded();
      if (pinned) await inSight(next);
      await press(last);
      await expect(last).toBeChecked();
      await next.scrollIntoViewIfNeeded();
      await inSight(next);
      await press(next);
      await expect(docked.getByText("And which one the rolls?")).toBeVisible();
      if (pinned) await inSight(submit);
      await press(docked.getByRole("radio", { name: /^Harbour Ovens/ }));
      await submit.scrollIntoViewIfNeeded();
      await inSight(submit);
      await press(submit);
      // Taken back for the next size; the last one stays and arrives.
      if (letters === 16) await press(undo(page.getByRole("main")).first());
      else await expect.poll(async () => (await read(member, card.task.id, card.id)).result?.answers?.map(({ optionIds }) => optionIds), LONG).toEqual([["bread3"], ["rolls1"]]);
    } finally {
      await browser.close();
    }
  }
});

test("an answer waits while somebody is at its Undo, and each choice gets its full time", async ({ float }, info) => {
  const { member, owner } = float;
  const title = "Which roll goes in the window?";
  const card = await askAbout(float, member, title, oneQuestion(title));
  const page = await goToInbox(member);
  const open = await openRow(page, title);
  const status = async () => (await read(member, card.task.id, card.id)).status;
  // Longer than an answer waits by itself.
  const outlast = () => page.waitForTimeout(8_000);
  const stillOffered = async (at: Locator) => {
    await outlast();
    await expect(at).toBeVisible();
    expect(await status()).toBe("pending");
  };

  // Taken back after four seconds and chosen again, it has six seconds once more, not two.
  await press(option(open, "Wheat"));
  await page.waitForTimeout(4_000);
  await press(undo(open).first());
  await press(option(open, "Wheat"));
  await page.waitForTimeout(4_000);
  expect(await status()).toBe("pending");
  await press(undo(open).first());

  // A mouse that rests on the card's line, or on the note, keeps the Undo there. A finger has no such thing.
  if (!info.project.use.hasTouch) {
    for (const at of [undo(open).first(), page.locator(".fl-undo").getByRole("button", { name: "Undo" })]) {
      await option(open, "Wheat").click();
      await at.hover();
      await stillOffered(at);
      await at.click();
      await expect(option(open, "Wheat")).toBeVisible();
    }
  }

  // A mouse that leaves the Undo shortly before the time is over leaves the full time behind, not the rest of it.
  if (!info.project.use.hasTouch) {
    await option(open, "Wheat").click();
    await undo(open).first().hover();
    await page.waitForTimeout(4_600);
    await page.mouse.move(2, 2);
    await page.waitForTimeout(4_000);
    expect(await status()).toBe("pending");
    await undo(open).first().click();
  }

  // With the keyboard: it stays in the card, Tab leads to Undo, and Undo stays while the keyboard is on it.
  await option(open, "Wheat").focus();
  await page.keyboard.press("Enter");
  await expect(open.locator(".fl-held")).toBeFocused();
  await page.keyboard.press("Tab");
  await expect(undo(open).first()).toBeFocused();
  await stillOffered(undo(open).first());
  await page.keyboard.press("Enter");
  // Taken back, the keyboard is in the card again.
  await expect(open.locator(".tc-question-page :focus")).toHaveCount(1);

  // Once the keyboard has moved on, the answer is sent: not at once, but after its full time again.
  await option(open, "Wheat").focus();
  await page.keyboard.press("Enter");
  await page.keyboard.press("Tab");
  await expect(undo(open).first()).toBeFocused();
  await stillOffered(undo(open).first());
  await inbox(page).getByRole("button", { name: "More", exact: true }).focus();
  await page.waitForTimeout(3_000);
  expect(await status()).toBe("pending");
  await expect.poll(status, { timeout: 30_000 }).toBe("answered");

  // A tab that is closed while an answer waits sends it at once; it is not lost.
  const last = "Which bun sells out first?";
  const left = await askAbout(float, owner, last, oneQuestion(last));
  const tab = await goToInbox(owner);
  await press(option(await openRow(tab, last), "Wheat"));
  await tab.close({ runBeforeUnload: true });
  await expect.poll(async () => (await read(owner, left.task.id, left.id)).status, { timeout: 15_000 }).toBe("answered");

  // The request that goes as the page is put away asks the browser to finish it, also when the page is gone.
  const hidden = "Which pie do we bake on Sunday?";
  await askAbout(float, member, hidden, oneQuestion(hidden));
  await page.reload();
  await press(option(await openRow(page, hidden), "Wheat"));
  const asked = await page.evaluate(async () => {
    const seen: boolean[] = [];
    const real = window.fetch;
    window.fetch = (input, init) => { if (String(input).endsWith("/respond")) seen.push(init?.keepalive === true); return real(input, init); };
    Object.defineProperty(document, "visibilityState", { configurable: true, get: () => "hidden" });
    document.dispatchEvent(new Event("visibilitychange"));
    await new Promise((done) => setTimeout(done, 1_000));
    return seen;
  });
  expect(asked).toEqual([true]);
});

/** The card's menu, one step into it. */
async function putAway(page: Page, title: string, ...steps: RegExp[]) {
  await press((await openRow(page, title)).locator("[data-attention-close-trigger]"));
  for (const step of steps) await press(page.getByRole("menuitem", { name: step }));
  await expect(row(page, title)).toHaveCount(0, LONG);
}
const ownAnswer = (scope: Locator) => scope.getByTestId("question-other-answer-composer");
/** Into the field for one's own words. The editor loads when its row opens, and letters typed before that are the page's keys. */
async function beginToWrite(scope: Locator) {
  const field = ownAnswer(scope).getByRole("textbox");
  await expect(field).toBeVisible(LONG);
  await press(ownAnswer(scope));
  await expect(field).toBeFocused();
}

test("a choice taken back is gone: what one had written is what is sent", async ({ float }) => {
  const { member } = float;
  const title = "Which loaf goes on the sign?";
  const card = await askAbout(float, member, title, oneQuestion(title));
  const page = await goToInbox(member);
  const open = await openRow(page, title);
  await beginToWrite(open);
  await page.keyboard.type("Sourdough");
  await press(option(open, "Rye"));
  await expect(open.getByRole("status").filter({ hasText: "You answered: Rye" })).toBeVisible();
  await press(undo(open).first());
  await expect(option(open, "Rye")).toHaveAttribute("aria-checked", "false");
  await expect(ownAnswer(open)).toContainText("Sourdough");
  await expect(open.getByRole("button", { name: "Submit answers" })).toBeVisible();
  await ownAnswer(open).getByRole("textbox").focus();
  await page.keyboard.press("Control+Enter");
  await expect(open.getByRole("status").filter({ hasText: "You answered: Sourdough" })).toBeVisible();
  await expect.poll(async () => (await read(member, card.task.id, card.id)).status, { timeout: 30_000 }).toBe("answered");
  expect((await read(member, card.task.id, card.id)).result?.answers).toEqual([{ questionId: "q1", optionIds: [], otherText: "Sourdough" }]);
});

test("an answer the browser cannot send while a page closes goes at once and offers no Undo", async ({ float }) => {
  const { member } = float;
  const long = "What do we tell the baker?";
  const shown = "How does the new sign look?";
  const text = await askAbout(float, member, long, oneQuestion(long));
  const image = await askAbout(float, member, shown, oneQuestion(shown));
  const meanwhile = "Which roll do we slice?";
  await askAbout(float, member, meanwhile, oneQuestion(meanwhile));
  const page = await goToInbox(member);
  const answered = (card: { task: Task; id: string }) => expect.poll(async () => (await read(member, card.task.id, card.id)).status, { timeout: 5_500 }).toBe("answered");

  let open = await openRow(page, long);
  await beginToWrite(open);
  await page.keyboard.insertText("a".repeat(67_000));
  await press(open.getByRole("button", { name: "Submit answers" }));
  await answered(text);
  expect((await read(member, text.task.id, text.id)).result?.answers?.[0]?.otherText).toHaveLength(67_000);

  open = await openRow(page, shown);
  const png = Buffer.from("iVBORw0KGgoAAAANSUhEUgAAAAEAAAABCAYAAAAfFcSJAAAADUlEQVR42mNk+M9QDwADhgGAWjR9awAAAABJRU5ErkJggg==", "base64");
  await ownAnswer(open).locator("input[type=file]").setInputFiles({ name: "sign.png", mimeType: "image/png", buffer: png });
  await expect(ownAnswer(open).locator("img")).toBeVisible(LONG);
  let letGo = () => {};
  const slow = new Promise<void>((done) => { letGo = done; });
  await page.route(/\/attachments$/, async (route) => { await slow; await route.continue(); });
  await press(open.getByRole("button", { name: "Submit answers" }));
  await expect(undo(open)).toHaveCount(0);
  // While the picture is on its way, another card's answer waits for Undo as ever.
  const beside = await openRow(page, meanwhile);
  await press(option(beside, "Rye"));
  await expect(undo(beside).first()).toBeVisible();
  await press(undo(beside).first());
  letGo();
  await answered(image);
  expect((await read(member, image.task.id, image.id)).result?.answers?.[0]?.otherText).toContain("/api/attachments/");
});

test("on a slow line a card takes one answer, wherever one looks at it", async ({ float }, info) => {
  const { member } = float;
  const title = "Which seed goes on top?";
  const card = await askAbout(float, member, title, oneQuestion(title));
  const yes = "Order the new oven?";
  const order = await askAbout(float, member, yes, { kind: "request_confirmation", payload: { version: 1, prompt: yes, acceptLabel: "Order it", rejectLabel: "Not yet" } });
  const page = await goToInbox(member);
  const sent = watchAnswers(page);
  const main = page.getByRole("main");
  let letGo = () => {};
  const slow = new Promise<void>((done) => { letGo = done; });
  await page.route(/\/(respond|accept)$/, async (route) => { await slow; await route.continue(); });

  let open = await openRow(page, title);
  await press(option(open, "Rye"));
  await expect.poll(() => sent.length, { timeout: 15_000 }).toBe(1);
  await press(page.getByRole("link", { name: /^Tasks/ }).filter({ visible: true }).first());
  await press(main.getByRole("link", { name: new RegExp(title.replace("?", "\\?")) }).first());
  await expect(main.getByRole("status").filter({ hasText: "You answered: Rye" })).toBeVisible(LONG);
  await expect(option(main, "Wheat")).toHaveCount(0);
  await expect(undo(main)).toHaveCount(0); // it has left
  await picture(page, info, "on-its-way");

  // A yes or no shows its answer on the task as well, and can be taken back there.
  await press(page.getByRole("link", { name: /^Inbox/ }).filter({ visible: true }).first());
  open = await openRow(page, yes);
  await press(open.getByRole("button", { name: "Order it" }));
  await press(page.getByRole("link", { name: /^Tasks/ }).filter({ visible: true }).first());
  await press(main.getByRole("link", { name: new RegExp(yes.replace("?", "\\?")) }).first());
  await expectChosen(main, "Order it", ["Order it", "Not yet"]);
  await press(undo(main));
  await expect(main.getByRole("button", { name: "Not yet" })).toBeEnabled();
  expect((await read(member, order.task.id, order.id)).status).toBe("pending");

  letGo();
  await expect.poll(async () => (await read(member, card.task.id, card.id)).status, { timeout: 30_000 }).toBe("answered");
  expect((await read(member, card.task.id, card.id)).result?.answers).toEqual([{ questionId: "q1", optionIds: ["rye"] }]);
  expect(sent).toHaveLength(1);
});

test("the keys act on the row one has opened, and what is put away can always be found", async ({ float }) => {
  const { member } = float;
  const [first, second, third] = ["Do we keep the bell?", "Do we keep the lamp?", "Do we keep the rug?"] as const;
  for (const title of [first, second, third]) await askAbout(float, member, title, oneQuestion(title));
  const page = await goToInbox(member);
  await expect(page.locator(".fl-in-item")).toHaveCount(3, LONG);
  // The key opens the first row, a press opens another one: that one is archived.
  await page.keyboard.press("j");
  const picked = page.locator(".fl-in-item").filter({ has: page.locator('button.fl-row[aria-expanded="true"]') });
  await expect(picked).toHaveCount(1);
  const opened = (await picked.locator("button.fl-row b").first().textContent())!;
  const other = [first, second, third].find((title) => title !== opened)!;
  await press(rowButton(page, other));
  await expect(rowButton(page, opened)).toHaveAttribute("aria-expanded", "false");
  await page.waitForTimeout(600);
  await page.keyboard.press("y");
  await expect(row(page, other)).toHaveCount(0, LONG);
  await expect(row(page, opened)).toBeVisible();
  // The keyboard in a row that is closed picks nothing: no key archives what stands open elsewhere.
  await page.keyboard.press("j");
  await expect(picked).toHaveCount(1);
  const open = (await picked.locator("button.fl-row b").first().textContent())!;
  const closed = [first, second, third].find((title) => title !== open && title !== other)!;
  await rowButton(page, closed).focus();
  await page.keyboard.press("y");
  await page.waitForTimeout(1_500);
  await expect(row(page, open)).toBeVisible();
  await expect(row(page, closed)).toBeVisible();

  await putAway(page, closed, /^Snooze/, /^Tomorrow/);
  await show(page, "To read");
  await expect(row(page, open)).toHaveCount(0);
  await press(inbox(page).getByRole("link", { name: /^Waiting/ }));
  await expect(row(page, closed)).toBeVisible(LONG);
  await press(page.getByRole("main").getByRole("link", { name: "Inbox", exact: true }));
  await openFromMenu(page, /^Archived/);
  await expect(row(page, other)).toBeVisible(LONG);
});

const askOne = (float: Float, title: string, prompt: string, options: Record<string, unknown>[]) => askAbout(float, float.member, title, {
  kind: "ask_user_questions", payload: { version: 1, questions: [{ id: "q1", prompt, selectionMode: "single", required: true, options }] },
});

test("every choice can be read, whatever it is called", async ({ float }, info) => {
  const { member } = float;
  await askOne(float, "Friday", "Which day do we close?", [{ id: "f", label: "Friday" }, { id: "s", label: "Saturday" }]);
  const sharp = await askOne(float, "Which compiler?", "Which compiler do we take?", [{ id: "sharp", label: "C#" }, { id: "c", label: "C" },
    { id: "own", label: "Name a different compiler and version", description: "With its number, as in 14.2", freeText: true }]);
  const page = await goToInbox(member);
  let open = await openRow(page, "Friday");
  for (const day of ["Friday", "Saturday"]) {
    const name = (await option(open, day).getByText(day, { exact: true }).boundingBox())!;
    expect(name.width).toBeGreaterThan(30);
    expect(name.height).toBeGreaterThan(12);
  }
  await picture(page, info, "option-like-its-title");

  open = await openRow(page, "Which compiler?");
  await expect(open.getByText("Name a different compiler and version")).toBeVisible();
  await expect(open.getByText("With its number, as in 14.2")).toBeVisible();
  await press(open.getByRole("radio").first());
  await expect(open.locator(".fl-held b")).toHaveText("C#");
  await expect(page.locator(".fl-undo")).toContainText("C#");
  await expect.poll(async () => (await read(member, sharp.task.id, sharp.id)).status, { timeout: 30_000 }).toBe("answered");
  expect((await read(member, sharp.task.id, sharp.id)).result?.answers).toEqual([{ questionId: "q1", optionIds: ["sharp"] }]);
});

test("a heading in a choice or in one's own words can be read, also when it is the card's name", async ({ float }, info) => {
  const card = await askOne(float, "Friday", "Which day do we close?", [{ id: "f", label: "## Friday" }, { id: "s", label: "## Saturday" }]);
  await askOne(float, "Which tin?", "Which tin do we take?", [{ id: "r", label: "Round" }]);
  const page = await goToInbox(float.member);
  const readable = (line: Locator) => expect.poll(async () => { const box = (await line.boundingBox())!; return box.width > 30 && box.height > 12; }).toBe(true);
  let open = await openRow(page, "Friday");
  for (const day of ["Friday", "Saturday"]) await readable(option(open, day).getByText(day, { exact: true }));
  await picture(page, info, "choices-are-headings");

  await beginToWrite(open);
  await page.keyboard.type("## Friday");
  await openRow(page, "Which tin?");
  open = await openRow(page, "Friday");
  const draft = ownAnswer(open).getByRole("textbox");
  for (const written of ["Friday", "Friday noon"]) {
    await expect(draft).toHaveText(written);
    await readable(draft.getByText(written, { exact: true }));
    await readable(draft.locator("h2, p").first());
    if (written === "Friday") { await press(draft); await draft.press("End"); await page.keyboard.type(" noon"); }
  }
  await picture(page, info, "own-words-are-a-heading");
  await press(open.getByRole("button", { name: "Submit answers" }));
  await expect.poll(async () => (await read(float.member, card.task.id, card.id)).result?.answers?.[0]?.otherText, { timeout: 30_000 }).toBe("## Friday noon");
});

test("words of one's own can be read when the row is opened again, also when they are the card's name", async ({ float }) => {
  await askOne(float, "Friday", "Which day do we close?", [{ id: "s", label: "Saturday" }]);
  await askOne(float, "Which tin?", "Which tin do we take?", [{ id: "r", label: "Round" }]);
  const page = await goToInbox(float.member);
  let open = await openRow(page, "Friday");
  await beginToWrite(open);
  await page.keyboard.type("Friday");
  await openRow(page, "Which tin?");
  open = await openRow(page, "Friday");
  const draft = ownAnswer(open).getByRole("textbox");
  for (const written of ["Friday", "Friday noon"]) {
    await expect(draft).toHaveText(written);
    // The paragraph, not its letters: letters keep their size inside a paragraph that shows none of them.
    await expect.poll(async () => { const line = (await draft.locator("p").first().boundingBox())!; return line.width > 30 && line.height > 12; }).toBe(true);
    if (written === "Friday") { await draft.press("End"); await page.keyboard.type(" noon"); }
  }
});

/** The last letter of these words is on the screen once one has scrolled there, and nothing cuts or covers it. */
async function readToItsEnd(words: Locator) {
  await words.scrollIntoViewIfNeeded();
  return words.evaluate((element) => {
    const walk = document.createTreeWalker(element, NodeFilter.SHOW_TEXT);
    let last: Text | null = null;
    while (walk.nextNode()) if (walk.currentNode.textContent?.trim()) last = walk.currentNode as Text;
    const end = document.createRange();
    end.setStart(last!, last!.length - 1);
    end.setEnd(last!, last!.length);
    const { left, top, width, height } = [...end.getClientRects()].at(-1)!;
    return element.contains(document.elementFromPoint(left + width / 2, top + height / 2));
  });
}

test("a long question, a long request and what was decided on them can be read to the end", async ({ float }, info) => {
  const { owner, member, company } = float;
  const long = (what: string) => `${what} the Friday order to Thursday evening and cancel the early van from next month on, also for the market stall?`;
  const [asked, requested, decided] = [long("Should we move"), long("May I move"), long("Did we move")];
  await askAbout(float, owner, asked, oneQuestion("Which day suits the mill?"));
  await askAbout(float, owner, requested, { kind: "request_confirmation", payload: { version: 1, prompt: "Shall I?", acceptLabel: "Move it", rejectLabel: "Keep it" } });
  const summary = "Approve the new oven for 4,200 euros; the old one is sold for 300 and the shop stays closed on March 3.";
  await owner.ok("POST", `/api/companies/${company.id}/approvals`, { type: "request_board_approval", payload: { title: "Approve the new oven", summary } });
  const page = await goToInbox(owner);
  for (const title of [asked, requested]) {
    const open = await openRow(page, title);
    // Once, and whole: in the row, or else in the card.
    await expect.poll(() => readToItsEnd(rowButton(page, title).locator("b"))).toBe(true);
    await expect(open.getByRole("button").last()).toBeVisible();
  }
  await picture(page, info, "long-request");
  const oven = await openRow(page, "Approve the new oven");
  await expect.poll(() => readToItsEnd(oven.getByText(summary))).toBe(true);
  await picture(page, info, "request-with-its-summary");

  // What was decided stands under "To read", to the end as well.
  const card = await askAbout(float, member, decided, oneQuestion("Did we?"));
  await owner.ok("POST", `/api/issues/${card.task.id}/interactions/${card.id}/respond`, { answers: [{ questionId: "q1", optionIds: ["wheat"] }] });
  const theirs = await goToInbox(member);
  const update = inbox(theirs).locator(".fl-item").filter({ hasText: decided });
  await press(update.locator("button.fl-row"));
  await expect(update.getByRole("button", { name: "Dismiss" })).toBeVisible();
  await expect.poll(() => readToItsEnd(update.locator("button.fl-row b"))).toBe(true);
});

/** An agent's program that puts a decision before the owner, as an agent does in a run. No AI is called. */
const deciding = (decision: Record<string, unknown>) => `
const response = await fetch(process.env.PAPERCLIP_API_URL + "/api/companies/" + process.env.PAPERCLIP_COMPANY_ID + "/decisions", {
  method: "POST",
  headers: { authorization: "Bearer " + process.env.PAPERCLIP_API_KEY, "content-type": "application/json", "x-paperclip-run-id": process.env.PAPERCLIP_RUN_ID },
  body: ${JSON.stringify(JSON.stringify(decision))},
});
if (!response.ok) throw new Error(await response.text());`;

test("an agent's decision says its name once, also when its card gets its words later than the row", async ({ float }, info) => {
  const { owner, company } = float;
  const title = "Which wall gets the new shelves?";
  const agent = await owner.ok<{ id: string }>("POST", `/api/companies/${company.id}/agents`, {
    name: "Shelf planner", role: "general", adapterType: "process",
    adapterConfig: { command: process.execPath, args: ["--input-type=module", "-e", deciding({ title, body: "Both walls have room.", options: [{ id: "left", label: "Left", effects: [] }, { id: "right", label: "Right", effects: [] }] })] },
  });
  await owner.ok("POST", `/api/companies/${company.id}/issues`, { title: "Plan the shelves", status: "todo", assigneeAgentId: agent.id });
  const page = await goToInbox(owner);
  await expect(row(page, title)).toBeVisible(LONG);
  await page.waitForLoadState("networkidle").catch(() => {});
  // The server takes its time with the card, so nothing else draws the page when its words come.
  await page.route(/\/api\/decisions\/[^/?]+$/, async (route) => { await new Promise((resolve) => { setTimeout(resolve, 2_000); }); await route.continue(); });
  const open = await openRow(page, title);
  await expect(open.locator(".fl-in-card").getByText("Both walls have room.")).toBeVisible(LONG);
  // The heading is left to screen readers at once, because the row above says the same. Were it to go later, all below would jump.
  const name = open.getByRole("heading", { name: title });
  expect((await name.boundingBox())!.height).toBeLessThanOrEqual(1);
  await picture(page, info, "decision");
});

test("a question that takes only one's own words says what they should hold", async ({ float }, info) => {
  const sign = await askOne(float, "The sign", "What should the sign say?",
    [{ id: "own", label: "Include Saturday and Sunday separately", description: "Give the opening and closing time of each day", freeText: true }]);
  const page = await goToInbox(float.member);
  const open = await openRow(page, "The sign");
  for (const text of ["Include Saturday and Sunday separately", "Give the opening and closing time of each day"]) await expect(open.getByText(text)).toBeVisible();
  await picture(page, info, "own-words-only");
  const field = open.getByRole("textbox").first();
  await press(field);
  await expect(field).toBeFocused();
  await page.keyboard.type("Open nine to five");
  await press(open.getByRole("button", { name: "Submit answers" }));
  await expect.poll(async () => (await read(float.member, sign.task.id, sign.id)).status, { timeout: 30_000 }).toBe("answered");
  expect((await read(float.member, sign.task.id, sign.id)).result?.answers?.[0]?.otherText).toBe("Open nine to five");
});

test("what closes gives the keyboard back, and what is typed stays in its field", async ({ float }, info) => {
  const { owner, company } = float;
  const bread = "Which bread do we bake first?";
  const flour = "Which flour do we keep?";
  await askAbout(float, owner, bread, oneQuestion(bread));
  await askAbout(float, owner, flour, oneQuestion(flour));
  await owner.ok("POST", `/api/companies/${company.id}/approvals`, {
    type: "hire_agent", payload: { name: "Nils Numbers", role: "general", title: "Keeps the books", adapterType: "process", adapterConfig: { command: "true" } },
  });
  const page = await goToInbox(owner);

  // Somebody pressed into a card, then searches for something else. The card leaves the list; the letters stay.
  let open = await openRow(page, bread);
  await press(open.getByText("Answer questions"));
  const search = inbox(page).getByRole("button", { name: "Search decisions" });
  await press(search);
  const field = inbox(page).getByRole("searchbox", { name: "Search decisions" });
  await expect(field).toBeFocused();
  for (const letter of "flour") {
    await page.keyboard.type(letter);
    await page.waitForTimeout(150);
  }
  await expect(field).toBeFocused();
  await expect(field).toHaveValue("flour");
  await expect(row(page, bread)).toHaveCount(0);
  await page.keyboard.press("Escape");
  await expect(search).toBeFocused();

  // A card's menu keeps the page behind it, and the window it opens gives the keyboard back to the menu's button.
  open = await openRow(page, bread);
  const dots = open.locator("[data-attention-close-trigger]");
  await dots.focus();
  await page.keyboard.press("Enter");
  await expect(page.getByRole("menuitem", { name: "Withdraw request" })).toBeFocused();
  expect(await page.evaluate(() => getComputedStyle(document.body).pointerEvents)).toBe("none");
  await page.keyboard.press("Enter");
  await expect(page.getByRole("dialog").getByRole("textbox")).toBeFocused();
  await page.keyboard.press("Escape");
  await expect(page.getByRole("dialog")).toHaveCount(0);
  await expect(dots).toBeFocused();
  expect(await page.evaluate(() => getComputedStyle(document.body).pointerEvents)).toBe("auto");

  // On a phone a hire's configuration opens over the page; closing it goes back to what was pressed.
  if (info.project.use.hasTouch) {
    open = await openRow(page, "Keeps the books");
    const see = open.getByRole("button", { name: "View configuration" }).last();
    await see.focus();
    await page.keyboard.press("Enter");
    await expect(page.getByTestId("mobile-coordinator-review-sheet")).toBeVisible();
    await page.keyboard.press("Escape");
    await expect(page.getByTestId("mobile-coordinator-review-sheet")).toHaveCount(0);
    await expect(see).toBeFocused();
  }
});

test("at 320 px, with long names and large letters, everything can be read and pressed", async ({ float, playwright }, info) => {
  const { owner, company } = float;
  const title = "Which starter opens the shop?";
  const long = "Donaudampfschifffahrtsgesellschaftskapitaensmuetze";
  await askAbout(float, owner, title, {
    kind: "ask_user_questions",
    payload: { version: 1, questions: [{ id: "q1", prompt: title, selectionMode: "single", required: true, options: [{ id: "a", label: long, recommended: true }, { id: "b", label: "Rye" }] }] },
  });
  await askAbout(float, owner, "Send the newsletter?", { kind: "request_confirmation", payload: { version: 1, prompt: "Send it?", acceptLabel: "Send it to every single subscriber right now", rejectLabel: "Hold it" } });
  const task = await askAbout(float, owner, "Which tin do we use?", {
    kind: "ask_user_questions",
    payload: { version: 1, questions: [
      { id: "tin", prompt: "Which tin do we use?", selectionMode: "single", required: true, options: [{ id: "r", label: "Rye" }, { id: "w", label: "Wheat" }] },
      { id: "when", prompt: "When?", selectionMode: "single", required: true, options: [{ id: "8", label: "At eight" }, { id: "9", label: "At nine" }] },
    ] },
  });
  await askAbout(float, owner, "Which pages may go?", { kind: "request_checkbox_confirmation", payload: { version: 1, prompt: "Which pages may go?", options: [{ id: "a", label: "The old price list from the winter before last" }, { id: "b", label: "Summer" }] } });
  await owner.ok("POST", `/api/companies/${company.id}/approvals`, {
    type: "hire_agent", payload: { name: "Bartholomew Featherstonehaugh", role: "general", title: "Keeps the books", adapterType: "process", adapterConfig: { command: "true" } },
  });
  // On a phone a whole line, 44 px high, ticks a box of today's cards.
  const usual = await goToInbox(owner);
  const pages = await openRow(usual, "Which pages may go?");
  if (info.project.use.hasTouch) {
    expect((await pages.locator("label").filter({ hasText: "Summer" }).boundingBox())!.height).toBeGreaterThanOrEqual(43.5);
  }
  // On a task the card's letters are the card's ink too.
  await usual.goto(float.url(`/issues/${task.task.identifier}`));
  const rye = usual.getByRole("main").getByRole("radio", { name: /^Rye/ }).getByText("Rye");
  await expect(rye).toBeVisible(LONG);
  await usual.addStyleTag({ content: "[data-ui-float], [data-ui-float] .coordinator-workspace { --card-foreground: rgb(200, 0, 0) !important; }" });
  await expect.poll(() => rye.evaluate((element) => getComputedStyle(element).color)).toBe("rgb(200, 0, 0)");
  // Its buttons are no ovals either, which would cut words that need two lines.
  const next = usual.getByRole("main").getByRole("button", { name: "Next", exact: true });
  expect(await next.evaluate((button) => parseFloat(getComputedStyle(button).borderTopLeftRadius))).toBeLessThanOrEqual(24);

  // A browser of its own, whose smallest letters are set to 32 px.
  const { launchOptions, channel, baseURL, hasTouch, isMobile } = info.project.use;
  const signedIn = await (await owner.open("/issues")).context().storageState();
  const browser = await playwright.chromium.launch({ ...launchOptions, channel, args: [...(launchOptions?.args ?? []), "--blink-settings=minimumFontSize=32"] });
  try {
    const context = await browser.newContext({ storageState: signedIn, baseURL, hasTouch, isMobile, viewport: { width: 320, height: 700 } });
    const page = await context.newPage();
    await page.goto(float.url("/decisions"));
    const wide = async (target: Locator) => (await target.boundingBox())!.width;
    const cut = (target: Locator) => target.evaluate((element) => [element, ...element.querySelectorAll("*")].some((part) => part.getBoundingClientRect().right > element.getBoundingClientRect().right + 1));

    let open = await openRow(page, title);
    // The long name keeps a line of its own; "Suggested" goes below it.
    expect(await wide(option(open, long).getByText(long))).toBeGreaterThan(150);
    // What the card asks of you wraps instead of running out of it.
    expect(await cut(open.locator(".coordinator-decision-card > div:first-child"))).toBe(false);
    // Its letters are the card's ink, also where a theme sets that apart from the page's.
    await page.addStyleTag({ content: "[data-ui-float], [data-ui-float] .coordinator-workspace { --card-foreground: rgb(200, 0, 0) !important; }" });
    for (const text of [rowButton(page, title).locator("b"), option(open, "Rye").getByText("Rye")]) {
      await expect.poll(() => text.evaluate((element) => getComputedStyle(element).color)).toBe("rgb(200, 0, 0)");
    }

    const own = open.getByTestId("question-other-answer-composer");
    await press(own);
    await expect(own.getByRole("textbox")).toBeFocused();
    await page.keyboard.type("The one with Nora at the wheel, please");
    // No line of what one types lies on the next.
    expect(await own.locator("p").first().evaluate((line) => parseFloat(getComputedStyle(line).lineHeight) >= parseFloat(getComputedStyle(line).fontSize))).toBe(true);
    await picture(page, info, "large-own-answer");
    const submit = open.getByRole("button", { name: "Submit answers" });
    expect(await submit.evaluate((button) => parseFloat(getComputedStyle(button).borderTopLeftRadius))).toBeLessThanOrEqual(24);
    await press(submit);
    // Undo goes to a line of its own, and the words keep their width.
    expect(await wide(open.locator(".fl-held p"))).toBeGreaterThan(150);
    await press(undo(open).first());

    open = await openRow(page, "Send the newsletter?");
    const send = open.getByRole("button", { name: /^Send it to every/ });
    await expect(send).toBeVisible();
    // A button of several lines is no oval that cuts its own words.
    expect(await send.evaluate((button) => parseFloat(getComputedStyle(button).borderTopLeftRadius))).toBeLessThanOrEqual(24);
    await picture(page, info, "large-buttons");

    open = await openRow(page, "Which pages may go?");
    const tick = (await open.getByRole("checkbox").first().boundingBox())!;
    expect(Math.abs(tick.width - tick.height)).toBeLessThanOrEqual(1);
    if (hasTouch) {
      open = await openRow(page, "Keeps the books");
      // The line that names who is hired leads to the configuration too, and a finger finds it.
      const line = open.getByRole("link", { name: "View configuration" });
      await expect.poll(async () => (await line.boundingBox())!.height).toBeGreaterThanOrEqual(43.5);
    }
  } finally {
    await browser.close();
  }
});

test("a reader has nothing to answer, and the server refuses an answer of theirs", async ({ float }, info) => {
  const { member, reader } = float;
  const title = "Which cheese do we stock?";
  const card = await askAbout(float, member, title, oneQuestion(title));
  const inboxPage = await goToInbox(reader);
  await expect(inbox(inboxPage)).toContainText("Nothing waits for you", LONG);
  await expect(row(inboxPage, title)).toHaveCount(0);

  const answer = { answers: [{ questionId: "q1", optionIds: ["wheat"] }] };
  expect(await reader.status("POST", `/api/issues/${card.task.id}/interactions/${card.id}/respond`, answer)).toBe(403);

  // The task shows the card to whoever may read it. A reader who taps is told that it was not taken.
  const page = await reader.open(`/issues/${card.task.identifier}`);
  const main = page.getByRole("main");
  await expect(option(main, "Wheat")).toBeVisible(LONG);
  const refused = page.waitForResponse((response) => response.url().endsWith(`/interactions/${card.id}/respond`), { timeout: 30_000 });
  await press(option(main, "Wheat"));
  expect((await refused).status()).toBe(403);
  await expect(main.getByRole("status").filter({ hasText: "You answered" })).toHaveCount(0);
  await expect(option(main, "Wheat")).toBeVisible();
  await picture(page, info, "reader-refused");
  expect((await read(member, card.task.id, card.id)).status).toBe("pending");
});
