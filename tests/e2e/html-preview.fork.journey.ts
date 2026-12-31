import { randomUUID } from "node:crypto";
import { expect, test, type APIRequestContext, type APIResponse, type Page } from "@playwright/test";

// A person opens an HTML file on a task and uses it, and watches a remote browser beside a task.
// Both run in frames of their own, under rules the server sends with each frame.
const DESKTOP = { width: 1440, height: 900 };
const PHONE = { width: 390, height: 844 };

const REPORT = `<!doctype html><html><head><title>Orders</title><meta name="viewport" content="width=device-width">
<link rel="stylesheet" href="https://fonts.example/none.css"><style>li{color:rgb(1, 2, 3)}</style></head><body>
<h1>Orders this week</h1><input id="q" placeholder="Search orders"><ul id="list"></ul><button id="b" onclick="document.getElementById('said').textContent='Late ones first'">Sort</button><p id="said"></p>
<iframe title="Label" srcdoc="<!doctype html><p id='p'>waiting</p><script>document.getElementById('p').textContent='Label for order 1042'</script>"></iframe>
<script>
const orders = ["1041, two boxes", "1042, late", "1043, no tracking"];
const draw = () => { document.getElementById("list").innerHTML = orders.filter(o => o.includes(document.getElementById("q").value)).map(o => "<li>" + o + "</li>").join(""); };
document.getElementById("q").addEventListener("input", draw); draw();
const second = document.createElement("iframe"); second.title = "Slip"; second.srcdoc = "<p>Slip for order 1043</p>"; document.body.append(second);
</script></body></html>`;

// A report that writes itself piece by piece, and one that keeps its slip in a variable.
const PIECES = `<h2>Order summary</h2><script>
document.write('<p id="total">Total: $'); document.write('12'); document.write('.50'); document.write('</p>');
document.write('<label>Invoice <input value="INV-'); document.write('1042'); document.write('"></label>');
for (const letter of '<p id="note">Sources, docs: a, b</p>') document.write(letter);
document.write('<ifr' + 'ame title="Written slip" src'); document.write('doc="<p>Pack 3 boxes</p>"></ifr' + 'ame>');
</script>`;
const VARIABLE = `<h2>Shipping</h2><iframe title="Slip"></iframe><p id="same"></p>
<script>
const srcdoc = "<p>Pack 2 boxes</p>";
document.querySelector("iframe").srcdoc = srcdoc;
document.getElementById("same").textContent = srcdoc === "<p>Pack 2 boxes</p>" ? "Slip is ready" : "Slip changed";
</script>`;

// A script that writes its page letter by letter and in pieces, with words and signs that also occur in tags.
const LETTERS = `<script>
for (const letter of "<h2>Directory</h2><ul><li>Lin</li><li>k, if a < b</li></ul>") document.write(letter);
document.write('<label>Surname <input value="'); document.write('Link'); document.write('"></label>');
document.write('<p id="word">The word srcdoc'); document.write(' stays</p><'); document.write('p id="end">5 <'); document.write(' 6</p>');
</script>`;

async function json(response: APIResponse) {
  expect(response.ok(), `${response.status()}: ${await response.text()}`).toBe(true);
  return response.json();
}

async function createTask(request: APIRequestContext) {
  const company = await json(await request.post("/api/companies", { data: { name: `HTML preview ${randomUUID().slice(0, 8)}` } }));
  const issue = await json(await request.post(`/api/companies/${company.id}/issues`, {
    data: { title: "Weekly orders", status: "backlog", assigneeAgentId: null, assigneeUserId: null },
  }));
  return { company, issue };
}

async function openReport(page: Page, request: APIRequestContext, html: string) {
  const { company, issue } = await createTask(request);
  const attachment = await json(await request.post(`/api/companies/${company.id}/issues/${issue.id}/attachments`, {
    multipart: { file: { name: "orders.html", mimeType: "text/html", buffer: Buffer.from(html) } },
  }));
  await page.goto(`/${company.issuePrefix}/issues/${issue.identifier}?attachmentId=${attachment.id}`);
  return page.frameLocator('iframe[title="orders.html rendered HTML"]');
}

for (const [form, viewport] of [["desktop", DESKTOP], ["phone", PHONE]] as const) {
  test(`an HTML file on a task opens and works (${form})`, async ({ page, request }, testInfo) => {
    await page.setViewportSize(viewport);
    const report = await openReport(page, request, REPORT);
    await expect(report.getByRole("heading", { name: "Orders this week" })).toBeVisible({ timeout: 30_000 });
    await expect(report.getByRole("listitem")).toHaveCount(3);
    await expect(report.getByRole("listitem").first(), "the file's own style").toHaveCSS("color", "rgb(1, 2, 3)");
    await report.getByPlaceholder("Search orders").fill("late");
    await expect(report.getByRole("listitem")).toHaveText(["1042, late"]);
    await report.getByRole("button", { name: "Sort" }).click();
    await expect(report.getByText("Late ones first")).toBeVisible();
    // Frames inside the file, one written in its markup and one made by its script.
    await expect(report.frameLocator('iframe[title="Label"]').getByText("Label for order 1042")).toBeVisible();
    await expect(report.frameLocator('iframe[title="Slip"]').getByText("Slip for order 1043")).toBeVisible();
    await page.screenshot({ path: testInfo.outputPath(`html-preview-${form}.png`) });
  });
}

for (const [form, viewport] of [["desktop", DESKTOP], ["phone", PHONE]] as const) {
  test(`a file that writes itself in pieces shows them unchanged (${form})`, async ({ page, request }) => {
    await page.setViewportSize(viewport);
    const report = await openReport(page, request, PIECES);
    await expect(report.locator("#total")).toHaveText("Total: $12.50", { timeout: 30_000 });
    expect(await report.locator("#total").textContent()).toBe("Total: $12.50");
    await expect(report.getByLabel("Invoice")).toHaveValue("INV-1042");
    expect(await report.locator("#note").textContent()).toBe("Sources, docs: a, b");
    await expect(report.frameLocator('iframe[title="Written slip"]').getByText("Pack 3 boxes")).toBeVisible();
  });

  test(`a file that writes itself letter by letter keeps its names (${form})`, async ({ page, request }) => {
    await page.setViewportSize(viewport);
    const report = await openReport(page, request, LETTERS);
    await expect(report.getByLabel("Surname")).toHaveValue("Link", { timeout: 30_000 });
    await expect(report.getByRole("heading", { name: "Directory" })).toBeVisible();
    await expect(report.getByRole("listitem")).toHaveText(["Lin", "k, if a < b"]);
    expect(await report.locator("#word").textContent()).toBe("The word srcdoc stays");
    expect(await report.locator("#end").textContent()).toBe("5 < 6");
  });

  test(`a file may keep an inner frame's page in a variable of that name (${form})`, async ({ page, request }) => {
    await page.setViewportSize(viewport);
    const report = await openReport(page, request, VARIABLE);
    await expect(report.frameLocator('iframe[title="Slip"]').getByText("Pack 2 boxes")).toBeVisible({ timeout: 30_000 });
    await expect(report.getByText("Slip is ready")).toBeVisible();
  });
}

test("an empty HTML file shows an empty page and no error", async ({ page, request }) => {
  await page.setViewportSize(DESKTOP);
  const report = await openReport(page, request, "<p></p>");
  await expect(report.locator("p")).toHaveCount(1, { timeout: 30_000 });
  await expect(page.getByRole("alert")).toHaveCount(0);
});

test("the remote browser shows beside its task", async ({ page, request }, testInfo) => {
  await page.setViewportSize(DESKTOP);
  const { company, issue } = await createTask(request);
  // Browser Use is an outside service: its session, its viewer's address and its page are made up here.
  const browser = {
    id: randomUUID(), sessionId: randomUUID(), issueId: issue.id, status: "running", runStatus: "running", progress: null,
    costCents: 0, idleDeadline: null, expiresAt: null, error: null, createdAt: new Date().toISOString(),
  };
  const refused: string[] = [];
  page.on("console", (message) => { if (/Content Security Policy|frame-src/i.test(message.text())) refused.push(message.text()); });
  await page.route(`**/api/issues/${issue.id}/browsers`, (route) => route.fulfill({ json: [browser] }));
  await page.route(`**/api/issues/${issue.id}/browsers/${browser.id}/viewer*`, (route) => route.fulfill({ json: { url: "https://live.browser-use.com/view?token=made-up", viewport: "fit" } }));
  await page.route(`**/api/issues/${issue.id}/browsers/${browser.id}/viewport*`, (route) => route.fulfill({ json: { preset: "fit" } }));
  await page.route("https://live.browser-use.com/**", (route) => route.fulfill({ contentType: "text/html", body: `<h1>Remote page</h1><p>${new URL(route.request().url()).search}</p>` }));
  await page.goto(`/${company.issuePrefix}/issues/${issue.identifier}`);
  const viewer = page.frameLocator('iframe[title="Live Browser Use browser"]').frameLocator("iframe");
  await expect(viewer.getByRole("heading", { name: "Remote page" })).toBeVisible({ timeout: 30_000 });
  await expect(viewer.getByText("?token=made-up")).toBeVisible();
  await expect(page.getByText("Connecting to browser…")).toHaveCount(0);
  expect(refused.filter((text) => text.includes("browser-use"))).toEqual([]);
  await page.screenshot({ path: testInfo.outputPath("remote-browser.png") });
});
