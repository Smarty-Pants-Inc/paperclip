import fs from "node:fs";
import path from "node:path";
import { test, expect, type Browser, type BrowserContext, type Page } from "@playwright/test";

// A person's primary agent answers a card and an approval about money. It needs that person's own words, and the pages say
// why it answered and with which words: to Ann with a link to what she wrote, to Bea, who may not open Ann's chat, without.
// Two made-up people on a throwaway authenticated server, each one's browser filmed. The agents are small real programs that
// the server starts: each calls the API with its own run's token, as any agent does.

const VIDEO_DIR = path.resolve("test-results/answered-for-person/videos");
const runId = Date.now();
const ann = { name: "Ann Archer", email: `ann-${runId}@example.test`, password: "answered-ann-password" };
const bea = { name: "Bea Burns", email: `bea-${runId}@example.test`, password: "answered-bea-password" };
const TASK = "Order the banner for the launch";
const WORDS = "Yes, please pay for the banner and approve what waits for me.";
const REASON = "The banner is in the launch budget.";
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
/** Asks once on its task: a confirmation and an approval, both about money. */
const ASKER = `${CALL}
if ((await call("GET", "/issues/" + issueId + "/interactions")).body.length === 0) {
  await call("POST", "/issues/" + issueId + "/interactions", { kind: "request_confirmation", idempotencyKey: "banner", title: "Pay for the banner", touches: ["money"],
    continuationPolicy: "none", payload: { version: 1, prompt: "Shall I pay 40 euros for the banner?", acceptLabel: "Pay", rejectLabel: "Not now" } });
  await call("POST", "/companies/" + process.env.PAPERCLIP_COMPANY_ID + "/approvals", { type: "request_board_approval", touches: ["money"], issueIds: [issueId],
    payload: { title: "Order the banner", summary: "One banner, 40 euros." } });
}
`;
/** Answers both for its person: first without her words, then with the message that started this turn. It writes down what it heard. */
const SMARTY = `${CALL}
if (wakeCommentId) {
  const said = { touches: ["money"], touchesReason: ${JSON.stringify(REASON)} };
  const task = (await call("GET", "/companies/" + process.env.PAPERCLIP_COMPANY_ID + "/issues")).body.find(({ title }) => title === ${JSON.stringify(TASK)});
  const [card] = (await call("GET", "/issues/" + task.id + "/interactions")).body;
  const [approval] = (await call("GET", "/issues/" + task.id + "/approvals")).body;
  const heard = [];
  for (const url of ["/issues/" + task.id + "/interactions/" + card.id + "/accept", "/approvals/" + approval.id + "/approve"]) {
    for (const words of [{}, { citedMessageId: wakeCommentId }]) heard.push((await call("POST", url, { ...said, ...words })).status);
  }
  await call("POST", "/issues/" + issueId + "/comments", { body: "Done: " + heard.join(" ") });
}
`;

async function filmedPage(browser: Browser, who: string): Promise<{ context: BrowserContext; page: Page }> {
  const dir = path.join(VIDEO_DIR, who);
  fs.mkdirSync(dir, { recursive: true });
  const context = await browser.newContext({ viewport: { width: 1280, height: 800 }, recordVideo: { dir, size: { width: 1280, height: 800 } } });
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

test("the pages say why a person's agent answered for her, and only who may open her chat gets to her words", async ({ browser }) => {
  const programs = fs.mkdtempSync(path.join(process.env.TMPDIR ?? "/tmp", "answered-for-person-"));
  for (const [name, source] of [["asker", ASKER], ["smarty", SMARTY]] as const) fs.writeFileSync(path.join(programs, `${name}.mjs`), source);
  const a = await filmedPage(browser, "1-ann");
  const b = await filmedPage(browser, "2-bea");
  try {
    await signUp(a.page, ann);
    await ok(a.page, "POST", "/api/bootstrap/claim", {});
    const company = await ok<{ id: string; issuePrefix: string }>(a.page, "POST", "/api/companies", { name: `TEST Answered for ${runId}` });
    await ok(a.page, "PATCH", "/api/instance/settings/experimental", { enableAgentChat: true, enableClassicTaskInterface: false });
    const agent = (name: string, program: string) => ok<{ id: string }>(a.page, "POST", `/api/companies/${company.id}/agents`, { name, adapterType: "process",
      adapterConfig: { command: process.execPath, args: [path.join(programs, `${program}.mjs`)], graceSec: 1 }, runtimeConfig: { heartbeat: { enabled: false, wakeOnDemand: true } } });
    const smarty = await agent("Ann's Smarty", "smarty");
    const asker = await agent("Print shop helper", "asker");
    expect(await ok(a.page, "GET", `/api/companies/${company.id}/primary-agent/me`)).toMatchObject({ primaryAgentId: smarty.id });
    const invite = await ok<{ token: string }>(a.page, "POST", `/api/companies/${company.id}/invites`, { allowedJoinTypes: "human", humanRole: "operator" });
    await signUp(b.page, bea);
    await ok(b.page, "POST", `/api/invites/${invite.token}/accept`, { requestType: "human" });

    // Ann turns her switch on, on her Smarty's page.
    await a.page.goto(`/${company.issuePrefix}/agents/${smarty.id}/instructions`);
    const answers = a.page.getByRole("switch", { name: SWITCH });
    await expect(answers).toBeVisible({ timeout: 45_000 });
    for (const text of [FOUR_KINDS, ANYONE_MAY]) await expect.soft(a.page.getByRole("region", { name: SWITCH })).toContainText(text);
    await answers.click();
    await expect(answers).toHaveAttribute("aria-checked", "true", { timeout: 20_000 });

    // Ann gives the helper a task; it asks on a card and with an approval, both about money.
    const task = await ok<{ id: string; identifier: string }>(a.page, "POST", `/api/companies/${company.id}/issues`, { title: TASK, status: "todo", assigneeAgentId: asker.id });
    type Card = { id: string; status: string; touches?: string[] };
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
