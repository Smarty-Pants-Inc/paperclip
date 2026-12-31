import { chromium, type Page } from "@playwright/test";
import { randomUUID } from "node:crypto";
import assert from "node:assert/strict";
import { eq } from "drizzle-orm";
import { agents, authSessions, authUsers, companies, companyMemberships, personLinks, primaryAgentLinks, userCompanyPreferences, type Db } from "@paperclipai/db";

// Run on the two disposable authenticated servers of the integration fixture
// with PERSON_LINK_BROWSER=<video directory>, after building the static UI.
type Server = { origin: string; db: Db };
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
          const rows = await site.db.select().from(primaryAgentLinks).where(eq(primaryAgentLinks.userId, person.userId));
          assert.equal(rows.length, expected);
          assert.ok(rows.every(row => row.peerGeneration !== null && row.confirmedGeneration === row.stopGeneration));
        }
        assert.deepEqual(acts, { openings: 1, addresses: 1, passwords: old ? 2 : 0, presses: 2, unticks: scenario === "untick" ? 1 : 0 });
        console.info("PASS person-links/browser", scenario, acts);
      } finally { await context.close(); }
    }
  } finally { await browser.close(); }
}
