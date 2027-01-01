import { expect, test, type APIRequestContext, type Page, type TestInfo } from "@playwright/test";
import { json } from "./agent-chat.shared";

// A queue that fills itself never puts back a card that a person took out of it.
// Each test ends with something new for the queue: once that has come in, everything that adds cards has run again.
// One worker runs this file alone, because the classic view is a setting of the person, not of a company.
test.setTimeout(180_000);

const SIZES = [["computer", { width: 1280, height: 900 }], ["phone", { width: 390, height: 844 }]] as const;
type Company = { id: string; issuePrefix: string };
type Card = { id: string; title: string };

const company = async (request: APIRequestContext): Promise<Company> =>
  json(await request.post("/api/companies", { data: { name: `Queues ${Date.now()}` } }));
const task = async (request: APIRequestContext, { id }: Company, title: string): Promise<{ id: string }> =>
  json(await request.post(`/api/companies/${id}/issues`, { data: { title, status: "todo" } }));
const ask = async (request: APIRequestContext, of: Company, title: string): Promise<Card> => ({ title, id: (await
  json(await request.post(`/api/issues/${(await task(request, of, `Task for ${title}`)).id}/interactions`, { data: {
    kind: "ask_user_questions", title, continuationPolicy: "none",
    payload: { version: 1, questions: [{ id: "q", prompt: `${title}?`, selectionMode: "single", required: true, options: [{ id: "one", label: "One" }, { id: "two", label: "Two" }] }] },
  } }))).id });

const items = (of: Company, key: string) => `/api/companies/${of.id}/decision-queues/${key}/items`;
async function holds(request: APIRequestContext, of: Company, key: string, cards: Card[]) {
  await expect.poll(async () => {
    const response = await request.get(items(of, key));
    return response.ok() ? (await response.json()).map((item: { sourceId: string }) => item.sourceId).sort() : response.status();
  }, { message: `the queue "${key}" holds exactly these cards`, timeout: 60_000 }).toEqual(cards.map((card) => card.id).sort());
}
const row = (page: Page, { title }: Card) => page.locator("[data-attention-row]").filter({ hasText: title });
const picture = (page: Page, info: TestInfo, name: string) => page.screenshot({ path: info.outputPath(`${name}.png`) });

/** "Exclude" stands above its card, outside of it: the innermost box that holds both is theirs. */
async function exclude(page: Page, card: Card) {
  const box = page.locator("div").filter({ has: row(page, card) }).filter({ has: page.getByRole("button", { name: "Exclude", exact: true }) }).last();
  await box.getByRole("button", { name: "Exclude", exact: true }).click();
  await page.getByRole("dialog").getByRole("button", { name: "Exclude", exact: true }).click();
  await expect(page.getByText("Removed from queue").first()).toBeVisible();
}

for (const [size, viewport] of SIZES) {
  test(`a question excluded from its queue stays out, and comes back by hand, on a ${size}`, async ({ page, request }, info) => {
    await page.setViewportSize(viewport);
    const of = await company(request);
    const [badges, sizes] = [await ask(request, of, "Badges"), await ask(request, of, "Sizes")];
    await page.goto(`/${of.issuePrefix}/decisions`);
    await holds(request, of, "questions", [badges, sizes]);

    await page.goto(`/${of.issuePrefix}/decisions/queues/questions`);
    await expect(page.getByText("Auto-seeding is on")).toBeVisible();
    await expect(row(page, badges)).toBeVisible();
    await expect(row(page, sizes)).toBeVisible();
    await picture(page, info, `1-both-${size}`);

    await exclude(page, badges);
    await expect(row(page, badges)).toHaveCount(0);
    await expect(row(page, sizes)).toBeVisible();
    await picture(page, info, `2-excluded-${size}`);

    const colours = await ask(request, of, "Colours");
    await page.reload();
    await expect(row(page, colours)).toBeVisible();
    await expect(row(page, badges)).toHaveCount(0);
    await holds(request, of, "questions", [sizes, colours]);
    await picture(page, info, `3-still-out-${size}`);

    await json(await request.post(items(of, "questions"), { data: { sourceKind: "issue_thread_interaction", sourceId: badges.id } }));
    await page.reload();
    await expect(row(page, badges)).toBeVisible();
    await holds(request, of, "questions", [badges, sizes, colours]);
  });
}

test("an approval excluded from the queue PRs stays out", async ({ page, request }, info) => {
  const of = await company(request);
  const merge = await task(request, of, "Merge the leaflet");
  await json(await request.post(`/api/issues/${merge.id}/work-products`, { data: {
    type: "pull_request", provider: "github", externalId: "7", title: "Leaflet", url: "https://github.com/example/leaflet/pull/7",
  } }));
  const approve = async (title: string): Promise<Card> => ({ title, id: (await json(await request.post(`/api/companies/${of.id}/approvals`, { data: {
    type: "request_board_approval", payload: { title, summary: title }, issueIds: [merge.id],
  } }))).id });
  const [first, second] = [await approve("Merge it today"), await approve("Tell the printer")];
  await holds(request, of, "prs", [first, second]);

  await page.goto(`/${of.issuePrefix}/decisions/queues/prs`);
  await expect(row(page, first)).toBeVisible();
  await exclude(page, first);
  await expect(row(page, first)).toHaveCount(0);

  const third = await approve("Print it again");
  await holds(request, of, "prs", [second, third]);
  await page.reload();
  await expect(row(page, third)).toBeVisible();
  await expect(row(page, first)).toHaveCount(0);
  await picture(page, info, "prs-still-out");
});

test("a card taken out of its queue in the classic Inbox stays out", async ({ page, request }, info) => {
  const of = await company(request);
  const preference = `/api/companies/${of.id}/workspace-preferences/me`;
  const { coordinatorWorkspaceEnabled } = await json(await request.get("/api/workspace-preferences/me"));
  await json(await request.put(preference, { data: { coordinatorWorkspaceEnabled: false } }));
  try {
    const badges = await ask(request, of, "Badges");
    await page.goto(`/${of.issuePrefix}/decisions`);
    await holds(request, of, "questions", [badges]);
    await page.goto(`/${of.issuePrefix}/decisions?decisionId=${badges.id}`);
    const out = row(page, badges).getByRole("button", { name: "Remove from Questions" });
    await out.click();
    await expect(out).toHaveCount(0);

    const sizes = await ask(request, of, "Sizes");
    await page.reload();
    await expect(row(page, sizes)).toBeVisible();
    await expect(row(page, badges), "it still waits in the Inbox").toBeVisible();
    await holds(request, of, "questions", [sizes]);
    await expect(row(page, badges).getByRole("button", { name: "Remove from Questions" })).toHaveCount(0);
    await picture(page, info, "classic-inbox-still-out");
  } finally {
    await json(await request.put(preference, { data: { coordinatorWorkspaceEnabled } }));
  }
});
