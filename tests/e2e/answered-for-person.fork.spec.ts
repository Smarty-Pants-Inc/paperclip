import fs from "node:fs";
import path from "node:path";
import { test, expect, type Browser, type BrowserContext, type Locator, type Page } from "@playwright/test";

// A person's primary agent answers a card and an approval about money. It needs that person's own words, and the pages say
// why it answered and with which words: to Ann with a link to what she wrote, to Bea, who may not open Ann's chat, without.
// So they do when the agent gave only some of a card's verdicts, and when the approval that it sent back came in again: while
// the item is open, and after Ann has decided it herself.
// Two made-up people on a throwaway authenticated server, each one's browser filmed. The agents are small real programs that
// the server starts: each calls the API with its own run's token, as any agent does.

const VIDEO_DIR = path.resolve("test-results/answered-for-person/videos");
const runId = Date.now();
const ann = { name: "Ann Archer", email: `ann-${runId}@example.test`, password: "answered-ann-password" };
const bea = { name: "Bea Burns", email: `bea-${runId}@example.test`, password: "answered-bea-password" };
const TASK = "Order the banner for the launch";
const WORDS = "Yes, please pay for the banner and approve what waits for me.";
const REASON = "The banner is in the launch budget.";
const OFFERS = "Order the posters for the launch";
const PART_REASONS = { paper: "The last launch had the same paper.", frames: "The plan for the launch names these frames.", approval: "The plan for the launch says twenty." };
const SWITCH = "My main agent may answer my cards and approvals for me";
/** What the switch says about these four kinds, and about cards that anyone may answer. */
const FOUR_KINDS = "If a card or an approval is about money, words that leave the org, access or deleting, your main agent answers it only after you have written to it since it came up. Any message from you in its chat counts, even one about something else; your main agent judges whether you meant this. It has to name the message, and the page links to it. The agent that asks has to say on the card that it's about one of these. If it marks one wrongly and your main agent misses it too, it can still be answered.";
const ANYONE_MAY = "So are cards that anyone may answer: any agent can answer those, whether this is on or off, unless the agent that asked marked the card as being about money, words that leave the org, access or deleting. The review of a task's plan stays open to other agents even then.";

/** The call with this run's own token, and the run itself. */
const CALL = `const api = process.env.PAPERCLIP_API_URL.replace(/\\/$/, "") + "/api";
const call = async (method, url, body) => {
  const res = await fetch(api + url, { method, headers: { authorization: "Bearer " + process.env.PAPERCLIP_API_KEY, "content-type": "application/json" },
    body: body === undefined ? undefined : JSON.stringify(body) });
  const text = await res.text();
  let json = null; try { json = JSON.parse(text); } catch {}
  return { status: res.status, body: json };
};
const run = (await call("GET", "/heartbeat-runs/" + process.env.PAPERCLIP_RUN_ID)).body;
const { issueId, wakeCommentId } = run.contextSnapshot;
`;
/**
 * Asks once on its task, each time about money: a confirmation and an approval, or a card with three items and an approval. When a
 * person writes on the task, it sends in again what came back to it, with another text.
 */
const ASKER = `${CALL}
const { title } = (await call("GET", "/issues/" + issueId)).body;
const asked = (await call("GET", "/issues/" + issueId + "/interactions")).body.length > 0;
if (!asked && title === ${JSON.stringify(OFFERS)}) {
  await call("POST", "/issues/" + issueId + "/interactions", { kind: "request_item_verdicts", idempotencyKey: "offers", title: "Paper and frames", touches: ["money"],
    continuationPolicy: "none", payload: { version: 1, prompt: "Which of these shall I order?", verdicts: ["approve", "reject"], items: [
      { id: "paper", label: "Thick paper, 20 euros" }, { id: "frames", label: "Wooden frames, 90 euros" }, { id: "tape", label: "Green tape, 5 euros" }] } });
  await call("POST", "/companies/" + process.env.PAPERCLIP_COMPANY_ID + "/approvals", { type: "request_board_approval", touches: ["money"], issueIds: [issueId],
    payload: { title: "Print the posters", summary: "200 posters, 300 euros." } });
} else if (asked && wakeCommentId) {
  for (const { id, status } of (await call("GET", "/issues/" + issueId + "/approvals")).body) if (status === "revision_requested") {
    await call("POST", "/approvals/" + id + "/resubmit", { touches: ["money"], payload: { title: "Print the posters", summary: "20 posters, 30 euros." } });
  }
} else if (!asked) {
  await call("POST", "/issues/" + issueId + "/interactions", { kind: "request_confirmation", idempotencyKey: "banner", title: "Pay for the banner", touches: ["money"],
    continuationPolicy: "none", payload: { version: 1, prompt: "Shall I pay 40 euros for the banner?", acceptLabel: "Pay", rejectLabel: "Not now" } });
  await call("POST", "/companies/" + process.env.PAPERCLIP_COMPANY_ID + "/approvals", { type: "request_board_approval", touches: ["money"], issueIds: [issueId],
    payload: { title: "Order the banner", summary: "One banner, 40 euros." } });
}
`;
/**
 * Answers both for its person: first without her words, then with the message that started this turn. On the other task each of
 * her messages gets her one more verdict, and the first one sends the approval back too. It writes down what it heard.
 */
const SMARTY = `${CALL}
const tasks = (await call("GET", "/companies/" + process.env.PAPERCLIP_COMPANY_ID + "/issues")).body;
const offers = tasks.find(({ title }) => title === ${JSON.stringify(OFFERS)});
if (wakeCommentId && offers) {
  const reasons = ${JSON.stringify(PART_REASONS)};
  const answer = async (url, why, body) => (await call("POST", url, { touches: ["money"], touchesReason: reasons[why], citedMessageId: wakeCommentId, ...body })).status;
  const [card] = (await call("GET", "/issues/" + offers.id + "/interactions")).body;
  const [approval] = (await call("GET", "/issues/" + offers.id + "/approvals")).body;
  const { id } = card.payload.items[card.result?.items.length ?? 0];
  const heard = [await answer("/issues/" + offers.id + "/interactions/" + card.id + "/verdicts", id, { verdicts: [{ id, verdict: "approve" }] })];
  if (approval.status === "pending") heard.push(await answer("/approvals/" + approval.id + "/request-revision", "approval", { decisionNote: "Twenty are enough." }));
  await call("POST", "/issues/" + issueId + "/comments", { body: "Done for " + id + ": " + heard.join(" ") });
} else if (wakeCommentId) {
  const said = { touches: ["money"], touchesReason: ${JSON.stringify(REASON)} };
  const task = tasks.find(({ title }) => title === ${JSON.stringify(TASK)});
  const [card] = (await call("GET", "/issues/" + task.id + "/interactions")).body;
  const [approval] = (await call("GET", "/issues/" + task.id + "/approvals")).body;
  const heard = [];
  for (const url of ["/issues/" + task.id + "/interactions/" + card.id + "/accept", "/approvals/" + approval.id + "/approve"]) {
    for (const words of [{}, { citedMessageId: wakeCommentId }]) heard.push((await call("POST", url, { ...said, ...words })).status);
  }
  await call("POST", "/issues/" + issueId + "/comments", { body: "Done: " + heard.join(" ") });
}
`;

type SignedIn = Awaited<ReturnType<BrowserContext["storageState"]>>;
async function filmedPage(browser: Browser, who: string, storageState: SignedIn, size = { width: 1280, height: 800 }): Promise<{ context: BrowserContext; page: Page }> {
  const dir = path.join(VIDEO_DIR, who);
  fs.mkdirSync(dir, { recursive: true });
  const context = await browser.newContext({ storageState, viewport: size, recordVideo: { dir, size } });
  return { context, page: await context.newPage() };
}

/** The person's own browser calls the product's API, as the app does. A failure names the route and the status only. */
async function call<T = unknown>(page: Page, method: string, url: string, data?: unknown) {
  const result = await page.evaluate(async ({ method, url, data }) => {
    const response = await fetch(url, { method, credentials: "include", headers: data === undefined ? undefined : { "Content-Type": "application/json" },
      body: data === undefined ? undefined : JSON.stringify(data) });
    return { status: response.status, text: await response.text() };
  }, { method, url, data });
  return { status: result.status, text: result.text, body: (result.text.startsWith("{") || result.text.startsWith("[") ? JSON.parse(result.text) : null) as T };
}
async function ok<T = unknown>(page: Page, method: string, url: string, data?: unknown) {
  const result = await call<T>(page, method, url, data);
  if (result.status >= 300) throw new Error(`${method} ${url.replace(/\/invites\/[^/]+/, "/invites/<token>")} answered ${result.status}`);
  return result.body;
}

async function signUp(page: Page, person: typeof ann) {
  await page.goto("/auth");
  await page.getByRole("button", { name: "Create one" }).click();
  await page.getByLabel("Name").fill(person.name);
  await page.getByLabel("Email").fill(person.email);
  await page.getByLabel("Password").fill(person.password);
  await page.getByRole("button", { name: "Create Account" }).click();
  await expect(page).not.toHaveURL(/\/auth/, { timeout: 30_000 });
}

type Card = { id: string; status: string; touches?: string[] };
type World = { company: { id: string; issuePrefix: string }; smarty: { id: string }; asker: { id: string }; signedIn: Record<"ann" | "bea", SignedIn> };
let world: World;

// One server, one org and the same two people for both journeys.
test.describe.configure({ mode: "serial" });
test.beforeAll(async ({ browser }) => {
  const programs = fs.mkdtempSync(path.join(process.env.TMPDIR ?? "/tmp", "answered-for-person-"));
  for (const [name, source] of [["asker", ASKER], ["smarty", SMARTY]] as const) fs.writeFileSync(path.join(programs, `${name}.mjs`), source);
  const [a, b] = [await browser.newContext(), await browser.newContext()];
  const [hers, beas] = [await a.newPage(), await b.newPage()];
  await signUp(hers, ann);
  await ok(hers, "POST", "/api/bootstrap/claim", {});
  const company = await ok<World["company"]>(hers, "POST", "/api/companies", { name: `TEST Answered for ${runId}` });
  await ok(hers, "PATCH", "/api/instance/settings/experimental", { enableAgentChat: true, enableClassicTaskInterface: false });
  const agent = (name: string, program: string) => ok<{ id: string }>(hers, "POST", `/api/companies/${company.id}/agents`, { name, adapterType: "process",
    adapterConfig: { command: process.execPath, args: [path.join(programs, `${program}.mjs`)], graceSec: 1 }, runtimeConfig: { heartbeat: { enabled: false, wakeOnDemand: true } } });
  const smarty = await agent("Ann's Smarty", "smarty");
  const asker = await agent("Print shop helper", "asker");
  expect(await ok(hers, "GET", `/api/companies/${company.id}/primary-agent/me`)).toMatchObject({ primaryAgentId: smarty.id });
  const invite = await ok<{ token: string }>(hers, "POST", `/api/companies/${company.id}/invites`, { allowedJoinTypes: "human", humanRole: "operator" });
  await signUp(beas, bea);
  await ok(beas, "POST", `/api/invites/${invite.token}/accept`, { requestType: "human" });
  world = { company, smarty, asker, signedIn: { ann: await a.storageState(), bea: await b.storageState() } };
  await a.close();
  await b.close();
});

test("the pages say why a person's agent answered for her, and only who may open her chat gets to her words", async ({ browser }) => {
  const { company, smarty, asker, signedIn } = world;
  const a = await filmedPage(browser, "1-ann", signedIn.ann);
  const b = await filmedPage(browser, "2-bea", signedIn.bea);
  try {
    // Ann turns her switch on, on her Smarty's page.
    await a.page.goto(`/${company.issuePrefix}/agents/${smarty.id}/instructions`);
    const answers = a.page.getByRole("switch", { name: SWITCH });
    await expect(answers).toBeVisible({ timeout: 45_000 });
    for (const text of [FOUR_KINDS, ANYONE_MAY]) await expect.soft(a.page.getByRole("region", { name: SWITCH })).toContainText(text);
    await answers.click();
    await expect(answers).toHaveAttribute("aria-checked", "true", { timeout: 20_000 });

    // Ann gives the helper a task; it asks on a card and with an approval, both about money.
    const task = await ok<{ id: string; identifier: string }>(a.page, "POST", `/api/companies/${company.id}/issues`, { title: TASK, status: "todo", assigneeAgentId: asker.id });
    await expect.poll(async () => (await ok<Card[]>(a.page, "GET", `/api/issues/${task.id}/approvals`)).length, { timeout: 60_000 }).toBe(1);
    const [card] = await ok<Card[]>(a.page, "GET", `/api/issues/${task.id}/interactions`);
    const [approval] = await ok<Card[]>(a.page, "GET", `/api/issues/${task.id}/approvals`);
    await a.page.goto(`/${company.issuePrefix}/issues/${task.identifier}`);
    await expect(a.page.getByText("Shall I pay 40 euros for the banner?").first()).toBeVisible({ timeout: 45_000 });

    // She writes to her Smarty, in a chat that only the two of them may open.
    const chat = await ok<{ id: string }>(a.page, "POST", `/api/companies/${company.id}/chats/${smarty.id}`);
    await ok(a.page, "PATCH", `/api/issues/${chat.id}`, { visibility: "private" });
    await a.page.goto(`/${company.issuePrefix}/issues/${chat.id}`);
    const sent = await ok<{ id: string }>(a.page, "POST", `/api/issues/${chat.id}/comments`, { body: WORDS, clientRequestId: crypto.randomUUID() });
    await expect(a.page.getByText(WORDS).first()).toBeVisible({ timeout: 45_000 });
    // Without her words it was refused, with them it was served, both times.
    await expect(a.page.getByText("Done: 403 200 403 200").first()).toBeVisible({ timeout: 60_000 });

    // Ann's page: who answered, for her, why, and the way to her own words.
    await a.page.goto(`/${company.issuePrefix}/issues/${task.identifier}`);
    const hers = a.page.getByTestId("answers-for-person");
    await expect(hers).toContainText(`Answered by Ann's Smarty, for you. ${REASON}`, { timeout: 45_000 });
    await expect(hers.getByRole("link", { name: "What you wrote" })).toBeVisible();
    await a.page.goto(`/${company.issuePrefix}/approvals/${approval!.id}`);
    await expect(hers).toContainText(`Answered by Ann's Smarty, for you. ${REASON}`, { timeout: 45_000 });
    await hers.getByRole("link", { name: "What you wrote" }).click();
    await expect(a.page).toHaveURL(new RegExp(`#comment-${sent.id}$`), { timeout: 30_000 });
    await expect(a.page.getByText(WORDS).first()).toBeVisible({ timeout: 45_000 });

    // Bea's page: the same reason, that there were words of Ann's, and no way to them, on the page or in what the server sends.
    for (const url of [`/${company.issuePrefix}/issues/${task.identifier}`, `/${company.issuePrefix}/approvals/${approval!.id}`]) {
      await b.page.goto(url);
      const seen = b.page.getByTestId("answers-for-person");
      await expect(seen).toContainText(REASON, { timeout: 45_000 });
      await expect.soft(seen).toContainText("They had written to their main agent since this came up.");
      await expect(seen.getByRole("link")).toHaveCount(0);
    }
    expect((await call(b.page, "GET", `/api/issues/${chat.id}`)).status).toBe(404);
    for (const url of [`/api/issues/${task.id}/interactions/${card!.id}/answers-for-person`, `/api/approvals/${approval!.id}/answers-for-person`,
      `/api/issues/${task.id}/interactions`, `/api/approvals/${approval!.id}`]) {
      const read = await call(b.page, "GET", url);
      expect([url, read.status, read.text.includes(sent.id)]).toEqual([url, 200, false]);
    }

    // Ann deletes her message. Her page still says that there was one, and offers no way to it.
    await ok(a.page, "DELETE", `/api/issues/${chat.id}/comments/${sent.id}`);
    for (const url of [`/${company.issuePrefix}/issues/${task.identifier}`, `/${company.issuePrefix}/approvals/${approval!.id}`]) {
      await a.page.goto(url);
      await expect(hers).toContainText(`Answered by Ann's Smarty, for you. ${REASON}`, { timeout: 45_000 });
      await expect.soft(hers).toContainText("You had written to your main agent since this came up.");
      await expect.soft(hers.getByRole("link")).toHaveCount(0);
    }
  } finally {
    await a.context.close();
    await b.context.close();
  }
});

test("they still say it when the agent gave only some of a card's verdicts, and when the approval that it sent back came in again", async ({ browser }) => {
  const { company, smarty, asker, signedIn } = world;
  const a = await filmedPage(browser, "3-ann-in-part", signedIn.ann);
  const b = await filmedPage(browser, "4-bea-in-part", signedIn.bea);
  const phone = await filmedPage(browser, "5-ann-phone", signedIn.ann, { width: 390, height: 844 });
  // A browser that has nothing saved reads a changed setting at once.
  const classic = await filmedPage(browser, "6-ann-classic", { cookies: signedIn.ann.cookies, origins: [] });
  try {
    await a.page.goto(`/${company.issuePrefix}/approvals/all`);
    await ok(a.page, "PUT", `/api/companies/${company.id}/primary-agent/me/answers`, { enabled: true });
    const task = await ok<{ id: string; identifier: string }>(a.page, "POST", `/api/companies/${company.id}/issues`, { title: OFFERS, status: "todo", assigneeAgentId: asker.id });
    await expect.poll(async () => (await ok<Card[]>(a.page, "GET", `/api/issues/${task.id}/approvals`)).length, { timeout: 60_000 }).toBe(1);
    const [approval] = await ok<Card[]>(a.page, "GET", `/api/issues/${task.id}/approvals`);
    const cardNow = async () => (await ok<Card[]>(a.page, "GET", `/api/issues/${task.id}/interactions`))[0]!.status;
    const approvalNow = async () => (await ok<Card>(a.page, "GET", `/api/approvals/${approval!.id}`)).status;
    const [onTask, onApproval] = [`/${company.issuePrefix}/issues/${task.identifier}`, `/${company.issuePrefix}/approvals/${approval!.id}`];
    const chat = await ok<{ id: string }>(a.page, "POST", `/api/companies/${company.id}/chats/${smarty.id}`);
    await ok(a.page, "PATCH", `/api/issues/${chat.id}`, { visibility: "private" });
    /** A message of hers to her Smarty, and what it did with it. */
    const writes = async (body: string, done: string) => {
      const { id } = await ok<{ id: string }>(a.page, "POST", `/api/issues/${chat.id}/comments`, { body, clientRequestId: crypto.randomUUID() });
      await expect.poll(async () => (await ok<Array<{ body: string }>>(a.page, "GET", `/api/issues/${chat.id}/comments`)).map((comment) => comment.body), { timeout: 60_000 }).toContain(done);
      return id;
    };

    // Where the page says it: in the open card above the message field, and everywhere else.
    const takeover = (page: Page) => page.getByTestId("task-chat-composer-takeover");
    const inCard = (page: Page) => takeover(page).getByTestId("answers-for-person");
    const onPage = (page: Page) => page.locator('[data-testid="answers-for-person"]:not([data-testid="task-chat-composer-takeover"] *)');
    /** One line for each answer: for Ann with the way to her words, for Bea that there were words. Every place is looked at, also after one that says nothing. */
    const says = async (page: Page, place: string, said: Locator, lines: Array<{ reason: string; words: string; stands?: boolean }>) => {
      const name = `${place}, ${page === b.page ? "Bea" : "Ann"}`;
      for (const [index, { reason, words, stands }] of lines.entries()) {
        const line = said.getByRole("listitem").nth(index);
        await expect.soft(line, name).toContainText(`Answered ${stands ? "" : "earlier "}by Ann's Smarty, for ${page === b.page ? ann.name : "you"}. ${reason}`, { timeout: index ? 1_000 : 10_000 });
        if (page === b.page) await expect.soft(line, name).toContainText("They had written to their main agent since this came up.", { timeout: 1_000 });
        else await expect.soft(line.getByRole("link", { name: "What you wrote" }), name).toHaveAttribute("href", new RegExp(`#comment-${words}$`), { timeout: 1_000 });
      }
      await expect.soft(said.getByRole("listitem"), name).toHaveCount(lines.length, { timeout: 1_000 });
      if (page === b.page) await expect.soft(page.getByRole("link", { name: /you wrote|they wrote/i }), name).toHaveCount(0);
    };

    // Ann has the card open while she writes to her Smarty. It gives the first verdict, and after her next message the second one.
    await a.page.goto(onTask);
    await expect(takeover(a.page)).toContainText("Thick paper, 20 euros", { timeout: 45_000 });
    const first = await writes(WORDS, "Done for paper: 200 200");
    expect([await cardNow(), await approvalNow()]).toEqual(["pending", "revision_requested"]);
    await expect(takeover(a.page)).toContainText("Wooden frames, 90 euros", { timeout: 20_000 });
    const paper = { reason: PART_REASONS.paper, words: first };
    await says(a.page, "the open card", inCard(a.page), [paper]);
    const second = await writes("Yes, the frames too.", "Done for frames: 200");
    await expect(takeover(a.page)).toContainText("Green tape, 5 euros", { timeout: 20_000 });
    const both = [paper, { reason: PART_REASONS.frames, words: second }];
    await says(a.page, "the open card, after the second verdict", inCard(a.page), both);
    await says(a.page, "the chat, while the card is open", onPage(a.page), both);
    await phone.page.goto(onTask);
    await expect(takeover(phone.page)).toContainText("Green tape, 5 euros", { timeout: 45_000 });
    await says(phone.page, "the open card on a phone", inCard(phone.page), both);
    await b.page.goto(onTask);
    await expect(b.page.getByText("Which of these shall I order?").first()).toBeVisible({ timeout: 45_000 });
    await says(b.page, "the chat, while the card is open", onPage(b.page), both);
    // The whole card, in her Inbox.
    await a.page.goto(`/${company.issuePrefix}/decisions`);
    await expect(a.page.getByText("2 of 3 decided").first()).toBeVisible({ timeout: 45_000 });
    await says(a.page, "the whole card, in her Inbox", onPage(a.page), both);

    // She gives the last verdict herself. Her agent's answers are no longer the last ones, and the page still has their reasons.
    await a.page.goto(onTask);
    await takeover(a.page).getByRole("button", { name: /^approve$/i }).click({ timeout: 45_000 });
    await takeover(a.page).getByRole("button", { name: "Apply 1" }).click();
    await expect.poll(cardNow, { timeout: 20_000 }).toBe("answered");
    await expect(takeover(a.page)).toHaveCount(0, { timeout: 20_000 });
    await says(a.page, "the chat, after she finished the card", onPage(a.page), both);
    for (const { page } of [a, b]) {
      await page.goto(onTask);
      await expect(page.getByText("3 decided").first()).toBeVisible({ timeout: 45_000 });
      await says(page, "the chat, loaded again", onPage(page), both);
    }
    // The whole card once more, in the classic view of the task.
    const classicView = async (on: boolean) => {
      await ok(a.page, "PATCH", "/api/instance/settings/experimental", { enableClassicTaskInterface: on });
      await ok(a.page, "PUT", `/api/companies/${company.id}/workspace-preferences/me`, { coordinatorWorkspaceEnabled: !on });
    };
    await classicView(true);
    try {
      await classic.page.goto(onTask);
      await expect(classic.page.getByTestId("interaction-resolved-footer")).toContainText("Resolved by", { timeout: 45_000 });
      await says(classic.page, "the whole card, after she finished it", onPage(classic.page), both);
    } finally {
      await classicView(false);
    }

    // The approval. Her agent sent it back for her, and the page says why.
    const sentBack = { reason: PART_REASONS.approval, words: first };
    await a.page.goto(onApproval);
    await expect(a.page.getByText("200 posters, 300 euros.").first()).toBeVisible({ timeout: 45_000 });
    await says(a.page, "the approval, sent back", onPage(a.page), [{ ...sentBack, stands: true }]);
    // She writes on the task, and the helper sends it in again with another text. Now it is open, and its own fields name nobody.
    await ok(a.page, "POST", `/api/issues/${task.id}/comments`, { body: "Please send the approval in again with twenty.", clientRequestId: crypto.randomUUID() });
    await expect.poll(approvalNow, { timeout: 60_000 }).toBe("pending");
    for (const { page } of [a, phone, b]) {
      await page.goto(onApproval);
      await expect(page.getByText("20 posters, 30 euros.").first()).toBeVisible({ timeout: 45_000 });
      await says(page, `the approval, sent in again${page === phone.page ? ", on a phone" : ""}`, onPage(page), [sentBack]);
    }
    await a.page.getByRole("button", { name: "Approve", exact: true }).click();
    await expect.poll(approvalNow, { timeout: 20_000 }).toBe("approved");
    for (const { page } of [a, b]) {
      await page.goto(onApproval);
      await expect(page.getByText("approved", { exact: true }).first()).toBeVisible({ timeout: 45_000 });
      await says(page, "the approval, after Ann approved it", onPage(page), [sentBack]);
    }
  } finally {
    for (const { context } of [a, b, phone, classic]) await context.close();
  }
});
