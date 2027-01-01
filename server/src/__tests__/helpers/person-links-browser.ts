import { chromium, type Page } from "@playwright/test";
import { randomUUID } from "node:crypto";
import assert from "node:assert/strict";
import { eq } from "drizzle-orm";
import { agentLinksOf, loseAnswers, offline } from "./person-link-requests.js";
import { agents, authSessions, authUsers, companies, companyMemberships, personLinks, userCompanyPreferences, type Db } from "@paperclipai/db";

// Run on the two disposable authenticated servers of the integration fixture
// with PERSON_LINK_BROWSER=<video directory>, after building the static UI.
type Server = { origin: string; db: Db; http: import("node:http").Server };
async function member(page: Page, server: Server, label: string, old: boolean, count = 2) {
  const password = randomUUID();
  const email = randomUUID() + "@example.test";
  const result = await page.request.post(server.origin + "/api/auth/sign-up/email", {
    headers: { origin: server.origin }, data: { email, name: label, password },
  });
  assert.equal(result.status(), 200);
  const { user } = await result.json();
  const userId = user.id;
  const db = server.db;
  if (old) await db.update(authSessions).set({ createdAt: new Date(Date.now() - 16 * 60_000) }).where(eq(authSessions.userId, userId));
  for (let n = 0; n < count; n++) {
    const suffix = count === 2 ? ["Studio","Workshop"][n] : "Company " + (n+1);
    const companyId = randomUUID(), agentId = randomUUID();
    await db.insert(companies).values({ id: companyId, name: label + " " + suffix, issuePrefix: "Q" + companyId.replaceAll("-", "") });
    await db.insert(companyMemberships).values({ companyId, principalType: "user", principalId: userId, membershipRole: "operator", status: "active" });
    await db.insert(agents).values({ companyId, id: agentId, name: "Main", role: "engineer", adapterType: "process", status: "idle" });
    await db.insert(userCompanyPreferences).values({ companyId, userId, primaryAgentId: agentId, primaryAgentInitialized: true });
  }
  return { password, userId, email };
}

/** Gives the account and its company the names that this server then tells the other one. */
async function rename({ db }: Server, userId: string, name: string, company: string, email?: string) {
  await db.update(authUsers).set({ name, ...(email && { email }) }).where(eq(authUsers.id, userId));
  const [{ companyId }] = await db.select({ companyId: companyMemberships.companyId }).from(companyMemberships).where(eq(companyMemberships.principalId, userId)) as [{ companyId: string }];
  await db.update(companies).set({ name: company }).where(eq(companies.id, companyId));
}

/** How far each line that begins with `text` is set in from the block it stands in. No line: an empty list. */
const setIn = (page: Page, text: string) => page.locator("main").evaluate((main, text) => {
  const found: number[] = [], walker = document.createTreeWalker(main, NodeFilter.SHOW_TEXT);
  while (walker.nextNode()) {
    const node = walker.currentNode, value = node.nodeValue!, range = document.createRange();
    let block = node.parentElement!;
    while (getComputedStyle(block).display === "inline") block = block.parentElement!;
    for (let at = value.indexOf(text); at >= 0; at = value.indexOf(text, at + 1)) {
      range.setStart(node, at);
      range.setEnd(node, at + 1);
      const style = getComputedStyle(block);
      found.push(range.getBoundingClientRect().left - block.getBoundingClientRect().left - parseFloat(style.borderLeftWidth) - parseFloat(style.paddingLeft) - parseFloat(style.textIndent));
    }
  }
  return found;
}, text);

/** A round of two people with one company each, up to the later page. */
async function twoAccounts(page: Page, sites: [Server, Server]) {
  const a = await member(page, sites[0], "Aster", false, 1), b = await member(page, sites[1], "Birch", false, 1);
  return { a, b, async press() {
    await page.goto(sites[0].origin + "/link-accounts");
    await page.getByLabel("Other server address").fill(sites[1].origin);
    const press = page.getByRole("button", { name: "Link", exact: true });
    await press.click();
    await page.getByText("Link these two accounts").waitFor();
    return press;
  }, async returned() {
    await page.getByRole("button", { name: "Unlink", exact: true }).waitFor();
    await page.locator("main > p").filter({ hasText: " ↔ " }).waitFor();
    assert.equal(new URL(page.url()).origin, sites[0].origin);
    return page.locator("main").innerText();
  } };
}

const claim = (label: string) => "http://" + label.toLowerCase() + ".third.example: Linked", wide = "\u2003".repeat(60);

/** A name or an address from another server stays on its own line. */
async function proveNames(page: Page, sites: [Server, Server]) {
  // The later page shows A's name before the press, the first one B's after it.
  const names = async (name: (label: string) => string, company: (label: string) => string, email?: (label: string) => string) => {
    const { a, b, press, returned } = await twoAccounts(page, sites);
    await rename(sites[0], a.userId, name("Aster"), company("Aster"), email?.("aster"));
    await rename(sites[1], b.userId, name("Birch"), company("Birch"), email?.("birch"));
    const link = await press(), before = await page.locator("main").innerText(), far = await setIn(page, "http://aster.third");
    await link.click();
    return { before, far, after: await returned(), near: await setIn(page, "http://birch.third") };
  };
  const filled = " " + "x".repeat(50) + " ";
  for (const gap of [wide, "\u202e\u0007\u2066\u200b" + "\u3164\u2800\n\u2028\u200b \u200d ".repeat(15), filled]) {
    const { before, after, far, near } = await names(label => label + gap + claim(label), label => label + " Studio" + gap + claim(label), label => label + gap + claim(label));
    const shown = gap === filled ? filled : " ";
    for (const [text, own, other] of [[before, "Birch", "Aster"], [after, "Aster", "Birch"]] as const) {
      assert.ok(text.split("\n").includes(other + shown + claim(other) + " · " + other.toLowerCase() + shown + claim(other.toLowerCase())), text);
      assert.ok(text.includes(own + " Studio") && text.includes(" ↔ " + other + " Studio" + shown + claim(other)), text);
    }
    // Each of them stands behind something else, or is set in where its line goes on.
    for (const lines of [far, near]) assert.ok(lines.length === 3 && lines.every(left => left > 12), JSON.stringify(lines));
  }
  const long = await names(label => label.padEnd(300, "y"), label => label.padEnd(300, "z"));
  for (const [text, label] of [[long.before, "Aster"], [long.after, "Birch"]] as const) {
    assert.ok(text.includes(label.padEnd(100, "y") + "… ·") && text.includes("↔ " + label.padEnd(100, "z") + "…"), text);
  }
  const marks = await names(label => label + "\u0301".repeat(90), label => label + "\u0301".repeat(90));
  for (const [text, label] of [[marks.before, "Aster"], [marks.after, "Birch"]] as const) {
    assert.ok(text.includes(label + "\u0301\u0301\u0301\u0301 · ") && new RegExp("↔ " + label + "\u0301{4}[\\s:]").test(text), text);
  }
  // Ordinary names stay as they are.
  for (const name of ["Łucja Müller-Østergård", "李小龍", "שירה כהן", "علی‌رضا رضایی", "ཚེ་རིང་སྒྲོལ་མ", "Ana ❤️ 👩‍👩‍👧 🏴󠁧󠁢󠁥󠁮󠁧󠁿"]) {
    const { before, after } = await names(label => name + " " + label, label => label + " " + name);
    for (const [text, label] of [[before, "Aster"], [after, "Birch"]] as const) {
      assert.ok(text.includes(name + " " + label + " · ") && text.includes("↔ " + label + " " + name), text);
    }
  }
  // The account's ID comes from there too.
  const read = sites[1].origin + "/api/person-links/read";
  await page.route(read, async route => {
    const answer = await route.fetch(), found = await answer.json();
    await route.fulfill({ response: answer, json: { ...found, other: { ...found.other, id: "one" + wide + claim("Aster") } } });
  });
  await (await twoAccounts(page, sites)).press();
  const text = await page.locator("main").innerText();
  assert.ok(text.split("\n").includes(sites[0].origin + " · one " + claim("Aster")), text);
  await page.unroute(read);
}

/** A reason is a code. For one that it knows the page has its own sentence. */
async function proveReasons(page: Page, sites: [Server, Server]) {
  let given = "";
  await page.context().exposeFunction("givenReason", () => given);
  await page.addInitScript(async origin => {
    if (location.origin !== origin) return;
    const plain = window.encodeURIComponent, reason = await (window as unknown as { givenReason: () => Promise<string> }).givenReason();
    window.encodeURIComponent = value => {
      const hop = String(value).startsWith("{") ? JSON.parse(String(value)) : {};
      return plain(hop.step === "return" ? JSON.stringify({ ...hop, tickets: hop.tickets.map(({ local, remote }: Record<string, string>) => ({ local, remote, reason })) }) : value);
    };
  }, sites[1].origin);
  for (const [reason, sentence] of [["Linked" + wide + claim("Birch"), "Not linked."], ["Linked", "Not linked."], ["constructor", "Not linked."], ["paused", "Company links are paused."]] as const) {
    given = reason;
    const { press, returned } = await twoAccounts(page, sites), link = await press();
    await link.click();
    const text = await returned();
    assert.ok(text.split("\n").includes("Aster Company 1 ↔ Birch Company 1: " + sentence), text);
    assert.ok(!text.includes("third.example"), text);
  }
}

const companyLinks = async ({ db }: Server, userId: string) => (await agentLinksOf(db, userId)).filter(half => !half.endedReason).length;

/** The other server can't be reached at the press. The accounts are linked a little later, and so are the companies. */
async function proveLate(page: Page, sites: [Server, Server]) {
  const open = (server: Server) => page.goto(server.origin + "/link-accounts");
  const late = async (stays: boolean, firstLookIsLate = false) => {
    const { a, b, press } = await twoAccounts(page, sites), link = await press();
    const settled = async () => (await Promise.all(sites.map((site, n) =>
      site.db.select().from(personLinks).where(eq(personLinks.userId, [a, b][n]!.userId))))).every(([row]) => row?.state === "linked");
    const wait = async () => {
      for (const end = Date.now() + 60_000; !await settled(); await new Promise(next => setTimeout(next, 500))) assert.ok(Date.now() < end, "The servers settle the link by themselves");
    };
    // The list that the page reads right after the press arrives only when both servers have confirmed.
    if (firstLookIsLate) await page.route(sites[1].origin + "/api/person-links", async route => { await wait(); await route.continue(); }, { times: 1 });
    await offline(sites[0], async () => {
      await link.click();
      await page.getByText("Waiting for confirmation. This page goes on by itself.").waitFor();
      if (!stays) await page.goto("about:blank");
    });
    if (!stays) await wait();
    return { a, b, links: () => Promise.all([companyLinks(sites[0], a.userId), companyLinks(sites[1], b.userId)]) };
  };
  const left = page.getByText("These companies aren’t linked:"), finish = page.getByRole("button", { name: "Finish linking the companies" });
  const linked = page.locator("main > p").filter({ hasText: /: Linked$/ });

  // He leaves the page open: it goes on by itself, also when its first look already finds both servers settled.
  for (const firstLookIsLate of [false, true]) {
    const stayed = await late(true, firstLookIsLate);
    await linked.waitFor({ timeout: 60_000 });
    assert.equal(new URL(page.url()).origin, sites[0].origin);
    assert.deepEqual(await linked.allInnerTexts(), ["Aster Company 1 ↔ Birch Company 1: Linked"]);
    assert.deepEqual([await left.count(), await stayed.links()], [0, [1, 1]]);
  }

  // He closed it: the list on either server says what is missing, and one press there links it.
  for (const [from, to, own, other] of [[sites[1], sites[0], "Birch", "Aster"], [sites[0], sites[1], "Aster", "Birch"]] as const) {
    const closed = await late(false);
    assert.deepEqual(await closed.links(), [0, 0]);
    await open(from);
    await left.waitFor();
    await page.getByText(own + " Company 1 ↔ ").waitFor();
    assert.equal(await page.evaluate(() => document.documentElement.scrollWidth <= innerWidth), true);
    await finish.click();
    await linked.waitFor();
    assert.equal(new URL(page.url()).origin, to.origin);
    assert.deepEqual(await linked.allInnerTexts(), [other + " Company 1 ↔ " + own + " Company 1: Linked"]);
    assert.deepEqual(await closed.links(), [1, 1]);
    for (const site of sites) {
      await open(site);
      await page.getByRole("button", { name: "Unlink", exact: true }).waitFor();
      assert.equal(await left.count(), 0);
    }
  }

  // After the 15 minutes: no button, but the way that is left, and it works.
  const over = await late(false);
  for (const [n, site] of sites.entries()) await site.db.update(personLinks).set({ deadline: new Date(Date.now() - 1_000) }).where(eq(personLinks.userId, [over.a, over.b][n]!.userId));
  await open(sites[1]);
  await page.getByText("To link them, press Unlink. Then link the accounts again.").waitFor();
  assert.equal(await finish.count(), 0);
  await page.getByRole("button", { name: "Unlink", exact: true }).click();
  await page.getByText(/Unlinked here/).waitFor();
  for (const end = Date.now() + 60_000; (await sites[0].db.select().from(personLinks).where(eq(personLinks.userId, over.a.userId)))[0]!.state !== "ended";) {
    assert.ok(Date.now() < end, "Unlink arrives");
    await page.waitForTimeout(500);
  }
  await open(sites[0]);
  await page.getByLabel("Other server address").fill(sites[1].origin);
  const again = page.getByRole("button", { name: "Link", exact: true });
  await again.click();
  await page.getByText("Link these two accounts").waitFor();
  await again.click();
  await linked.waitFor();
  assert.deepEqual(await over.links(), [1, 1]);
}

/** Companies with the same name can be told apart, on both pages and in the result, also when he takes only one of them. */
async function proveSameNames(page: Page, sites: [Server, Server]) {
  const people = [await member(page, sites[0], "Aster", false, 4), await member(page, sites[1], "Birch", false, 2)];
  const mark = async (server: Server, userId: string, names: string[], prefix: (n: number) => string) => {
    const mine = await server.db.select({ id: companyMemberships.companyId }).from(companyMemberships).where(eq(companyMemberships.principalId, userId));
    for (const [n, { id }] of mine.entries()) await server.db.update(companies).set({ name: names[n]!, issuePrefix: prefix(n) }).where(eq(companies.id, id));
    return mine.map(({ id }) => id);
  };
  const run = randomUUID().slice(0, 8).toUpperCase();
  await mark(sites[0], people[0]!.userId, ["Example", "Example ", `Example (A${run}0)`, "Other"], n => "A" + run + n);
  // Two names without a blank that differ only after what the other server shows of them. Their prefixes do so too: a server
  // tells equal beginnings apart by one more letter at the end.
  const name = (n: number) => "N".repeat(120) + n;
  const second = await mark(sites[1], people[1]!.userId, [name(1), name(2)], n => "B" + run + "A".repeat(100 + n));
  const sign = (n: number) => `(B${run}${"A".repeat(15)}… no. ${n})`, there = (n: number) => `${name(n)} ${sign(n)}`, seen = (n: number) => `${"N".repeat(100)}… ${sign(n)}`;
  const line = (text: string) => text.replace("(left out)", "").replace(/\s+/g, " ").trim();
  // Every page has to fit into the window. A phone shows a wider one shrunk, and a press then misses the button.
  const fits = async () => assert.ok(await page.evaluate(() => document.documentElement.scrollWidth) <= page.viewportSize()!.width, "the page is wider than the window");
  const lines = async () => {
    await fits();
    return (await page.locator("fieldset label").allInnerTexts()).map(line).sort();
  };
  const address = page.getByLabel("Other server address");
  await page.goto(sites[1].origin + "/link-accounts");
  await address.waitFor();
  assert.deepEqual(await lines(), [there(1), there(2)]);
  await page.goto(sites[0].origin + "/link-accounts");
  await address.fill(sites[1].origin);
  // One of them is named as another one reads with its mark.
  assert.deepEqual(await lines(), [`Example (A${run}0)`, `Example (A${run}0) (A${run}2)`, `Example (A${run}1)`, `Other (A${run}3)`]);
  for (const n of [1, 2]) await page.locator("fieldset label").filter({ hasText: `(A${run}${n})` }).getByRole("checkbox").uncheck();
  const link = page.getByRole("button", { name: "Link", exact: true });
  await link.click();
  await page.getByText("Link these two accounts").waitFor();
  assert.deepEqual(await lines(), [1, 2].flatMap(n => [`${there(n)} ↔ Example (A${run}0)`, `${there(n)} ↔ Other (A${run}3)`]));
  const other = page.locator("fieldset label").filter({ hasText: sign(2) }).getByRole("checkbox");
  for (const n of [0, 1]) await other.nth(n).uncheck();
  await link.click();
  const results = page.locator("main > p").filter({ hasText: " ↔ " });
  await results.nth(1).waitFor();
  await fits();
  assert.deepEqual((await results.allInnerTexts()).map(line).sort(), [`Example (A${run}0) ↔ ${seen(1)}: Linked`, `Other (A${run}3) ↔ ${seen(1)}: Linked`]);
  // The line that was left ticked is the company that is linked.
  assert.deepEqual((await agentLinksOf(sites[1].db, people[1]!.userId)).map(half => half.companyId), [second[0], second[0]]);
  // The same accent, stored in two ways: nobody sees a difference between the names, so each has its mark.
  const accents = await member(page, sites[0], "Cedar", false, 2);
  await mark(sites[0], accents.userId, ["Caf\u00e9", "Cafe\u0301"], n => "C" + run + n);
  await page.goto(sites[0].origin + "/link-accounts");
  await address.waitFor();
  assert.deepEqual((await lines()).map(text => text.normalize("NFC")).sort(), [`Caf\u00e9 (C${run}0)`, `Caf\u00e9 (C${run}1)`]);
}

/** What the list says about the companies is true on both servers, also in a second round after Unlink. */
async function proveLeft(page: Page, sites: [Server, Server]) {
  const open = async (server: Server) => {
    await page.goto(server.origin + "/link-accounts");
    await page.getByRole("button", { name: "Unlink", exact: true }).waitFor();
  };
  const left = page.getByText("These companies aren’t linked:"), finish = page.getByRole("button", { name: "Finish linking the companies" });
  const link = page.getByRole("button", { name: "Link", exact: true }), results = page.locator("main > p").filter({ hasText: " ↔ " });
  const again = async () => {
    await page.goto(sites[0].origin + "/link-accounts");
    await page.getByLabel("Other server address").fill(sites[1].origin);
    await link.click();
    await page.getByText("Link these two accounts").waitFor();
    await link.click();
    await results.first().waitFor();
  };
  const unlink = async (other: string) => {
    await open(sites[0]);
    await page.getByRole("button", { name: "Unlink", exact: true }).click();
    await page.getByText(/Unlinked here/).waitFor();
    for (const end = Date.now() + 60_000; (await sites[1].db.select().from(personLinks).where(eq(personLinks.userId, other))).some(row => row.state !== "ended"); await page.waitForTimeout(300)) {
      assert.ok(Date.now() < end, "Unlink arrives");
    }
  };

  // In the second round the other server takes the code, but its answer is lost. Both lists say that the company is left.
  const { a, b } = await twoAccounts(page, sites);
  await again();
  await unlink(b.userId);
  const cut = loseAnswers(sites[1], "account_link");
  try { await again(); } finally { cut.off(); }
  assert.equal(cut.lost(), 1);
  for (const site of sites) {
    await open(site);
    await left.waitFor();
    assert.equal(await finish.count(), 1);
  }
  await finish.click();
  await results.waitFor();
  assert.deepEqual(await results.allInnerTexts(), ["Aster Company 1 ↔ Birch Company 1: Linked"]);
  for (const site of sites) {
    await open(site);
    assert.equal(await left.count(), 0);
  }

  // He stopped the link on the first server before the next Unlink. The Stop stays, and both servers call the company linked.
  const [half] = (await agentLinksOf(sites[0].db, a.userId)).filter(row => !row.endedReason);
  const stopped = await page.request.post(`${sites[0].origin}/api/companies/${half!.companyId}/primary-agent-links/me/${half!.id}/stop`, { headers: { origin: sites[0].origin }, data: {} });
  assert.equal(stopped.status(), 200);
  await unlink(b.userId);
  await again();
  for (const site of sites) {
    await open(site);
    assert.equal(await left.count(), 0);
  }

  // One of two companies is linked. What links the other one also names the first by its name.
  await member(page, sites[0], "Maple", false, 2);
  await member(page, sites[1], "Cedar", false, 1);
  let redeemed = 0;
  await page.route(sites[0].origin + "/api/person-links/redeem", route => ++redeemed === 2 ? route.abort() : route.continue());
  await again();
  await left.waitFor();
  await page.unroute(sites[0].origin + "/api/person-links/redeem");
  await finish.click();
  await page.waitForURL(sites[1].origin + "/**");
  await results.nth(1).waitFor();
  assert.deepEqual((await results.allInnerTexts()).sort(), ["Cedar Company 1 ↔ Maple Studio: Linked", "Cedar Company 1 ↔ Maple Workshop: Linked"]);

  // He signs out in another tab while the page waits. It says so, and asks no more.
  const gone = await twoAccounts(page, sites), press = await gone.press();
  await offline(sites[0], async () => {
    await press.click();
    await page.getByText("Waiting for confirmation. This page goes on by itself.").waitFor();
    const out = await page.request.post(sites[1].origin + "/api/auth/sign-out", { headers: { origin: sites[1].origin }, data: {} });
    assert.equal(out.status(), 200);
    await page.getByText("You’re no longer signed in here with that account.").waitFor();
    await page.getByRole("link", { name: "Sign in here" }).waitFor();
    let looks = 0;
    page.on("request", request => { if (request.url().endsWith("/api/person-links")) looks++; });
    await page.waitForTimeout(7_000);
    assert.equal(looks, 0);
  });
}

export async function provePersonLinks(sites: [Server,Server], dir: string) {
  const browser = await chromium.launch({ executablePath: process.env.CHROME_BIN, headless: true });
  try {
    // A large selection must be understandable before the second press.
    const large = await browser.newContext({ recordVideo: { dir } });
    try {
      const page = await large.newPage();
      await member(page, sites[0], "Nine", false, 9);
      await member(page, sites[1], "Eight", false, 8);
      await page.goto(sites[0].origin + "/link-accounts");
      await page.getByLabel("Other server address").fill(sites[1].origin);
      const press = page.getByRole("button", { name:"Link", exact:true });
      await press.click();
      await page.getByText("Link these two accounts").waitFor();
      const boxes = page.locator("input[name=company]");
      assert.equal(await boxes.count(),72);
      assert.equal(await page.locator("input[name=company]:checked").count(),64,"P24: show the first 64 selected");
      assert.equal(await page.locator("input[name=company]:not(:checked)").count(),8);
      await page.getByText(/64 selected.*8 left out/).waitFor();
      const extra = boxes.last();
      await extra.check();
      assert.ok(await press.isDisabled());
      await extra.uncheck();
      assert.ok(await press.isEnabled());
    } finally { await large.close(); }

    const named = await browser.newContext({ recordVideo: { dir } });
    try {
      const page = await named.newPage();
      await proveNames(page, sites);
      await proveReasons(page, sites);
    } finally { await named.close(); }

    const personal = await browser.newContext({ recordVideo: { dir } });
    try {
      const page = await personal.newPage();
      const early = await member(page, sites[0], "Maple", false, 0);
      await member(page, sites[1], "Cedar", false, 0);
      await page.goto(sites[0].origin + "/link-accounts");
      await page.getByLabel("Other server address").fill(sites[1].origin);
      const press = page.getByRole("button", { name:"Link", exact:true });
      await press.click();
      await page.getByText("Link these two accounts").waitFor();
      // Without the accounts ticked, the same press links nothing and ends the round.
      await page.getByLabel("Link these two accounts").uncheck();
      await press.click();
      await page.getByText("Cancelled. This server made no link in this round.").waitFor();
      for (const site of sites) assert.ok((await site.db.select().from(personLinks)).every(row => row.state !== "linked" || row.userId !== early.userId));
      await page.goto(sites[0].origin + "/link-accounts");
      await page.getByLabel("Other server address").fill(sites[1].origin);
      await press.click();
      await page.getByText("Link these two accounts").waitFor();
      await press.click();
      const unlink = page.getByRole("button", { name:"Unlink", exact:true });
      await unlink.waitFor();
      for (const site of sites) {
        await page.goto(site.origin + "/");
        await page.getByText("Your accounts were linked.").waitFor();
        await page.getByRole("button",{name:"Dismiss account notice"}).click();
        await page.getByText("Your accounts were linked.").waitFor({state:"detached"});
      }
      await sites[0].db.update(authSessions).set({createdAt:new Date(Date.now()-960_000)}).where(eq(authSessions.userId,early.userId));
      await page.goto(sites[0].origin + "/link-accounts");
      await unlink.click();
      await page.getByText(/Unlinked here/).waitFor();
      await page.goto(sites[0].origin + "/");
      await page.getByText("Your accounts were unlinked.").waitFor();
      await page.getByRole("link",{name:"Review account links"}).click();
      await page.getByLabel("Other server address").waitFor();
      await sites[0].db.insert(personLinks).values({id:randomUUID(),userId:early.userId,peer:sites[1].origin,
        otherId:randomUUID(),otherName:"Example",otherEmail:"waiting@example.test",state:"waiting",deciding:false,
        deadline:new Date(Date.now()-86_400_000)});
      await page.reload();
      await unlink.click();
      await page.getByText(/Unlinked here/).waitFor();
    } finally { await personal.close(); }
    for (const scenario of ["fresh", "old", "untick"] as const) {
      const old = scenario === "old";
      const [left,right] = old ? [sites[1],sites[0]] : sites;
      const context = await browser.newContext({ recordVideo: { dir }, viewport: { width: 1120, height: 900 } });
      try {
        const page = await context.newPage();
        const a = await member(page, left, "Aster", old);
        const b = await member(page, right, "Birch", old);
        const acts = { openings: 0, addresses: 0, passwords: 0, presses: 0, unticks: 0 };
        const press = async (password: string) => {
          if (old) {
            await page.locator("input[type=password]").fill(password);
            acts.passwords++;
          }
          await page.getByRole("button", { name: old ? "Sign in and link" : "Link", exact: true }).click();
          acts.presses++;
        };
        await page.goto(left.origin + "/link-accounts");
        acts.openings++;
        await page.getByLabel("Other server address").fill(right.origin);
        acts.addresses++;
        await press(a.password);
        await page.getByText("Link these two accounts").waitFor();
        assert.equal(new URL(page.url()).origin, right.origin);
        const text = await page.locator("main").innerText();
        for (const part of [a.email,b.email,left.origin,right.origin]) assert.ok(text.includes(part));
        const choices = page.locator("input[name=company]");
        assert.equal(await choices.count(),4);
        if (scenario === "untick") {
          await choices.last().uncheck();
          acts.unticks++;
        }
        await press(b.password);
        await page.getByRole("button", { name: "Unlink", exact: true }).waitFor();
        assert.equal(new URL(page.url()).origin, left.origin);
        const expected = scenario === "untick" ? 3 : 4;
        await page.locator("main p").filter({ hasText: /: Linked$/ }).nth(expected - 1).waitFor();
        for (const [site, person] of [[left, a], [right, b]] as const) {
          const rows = await agentLinksOf(site.db, person.userId);
          assert.equal(rows.length, expected);
          assert.ok(rows.every(row => row.peerGeneration !== null && row.confirmedGeneration === row.stopGeneration));
        }
        assert.deepEqual(acts, { openings: 1, addresses: 1, passwords: old ? 2 : 0, presses: 2, unticks: scenario === "untick" ? 1 : 0 });
        console.info("PASS person-links/browser", scenario, acts);
      } finally { await context.close(); }
    }
  } finally { await browser.close(); }
}

export const journeys = { "a late confirmation": proveLate, "companies with the same name": proveSameNames, "companies that are left": proveLeft };
export const devices = { computer: { viewport: { width: 1120, height: 900 } }, phone: { viewport: { width: 390, height: 844 }, isMobile: true, hasTouch: true } };
export async function proveJourney(sites: [Server, Server], dir: string, journey: keyof typeof journeys, device: keyof typeof devices) {
  const browser = await chromium.launch({ executablePath: process.env.CHROME_BIN, headless: true });
  try {
    const context = await browser.newContext({ recordVideo: { dir }, ...devices[device] });
    await journeys[journey](await context.newPage(), sites);
    await context.close();
  } finally { await browser.close(); }
}
