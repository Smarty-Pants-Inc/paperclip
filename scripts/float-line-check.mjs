#!/usr/bin/env node
// Straight lines, cut-off parts and touch sizes of the Float look, measured in a real browser at six sizes.
//
//   node scripts/float-line-check.mjs <list.json> [--base http://127.0.0.1:3100] [--out <folder>] [--state <storageState.json>]
//                                     [--sizes desktop,phone] [--modes light,dark]
//   node scripts/float-line-check.mjs /inbox /projects --base http://127.0.0.1:3100
//
// list.json is an array of addresses, or of objects:
//   { "address": "/chats/a", "name": "chat",
//     "heading": "Chat",                     expected visible page heading (h1); name is only the report label
//     "wait": "textarea",                     a selector that has to be on the screen first
//     "press": ["More for this project"],     pressed one after the other, by accessible name, before measuring
//     "on": "phone",                          only there; also "computer"
//     "ownEdge": true,                        its page does not begin where the other pages do
//     "lines": [{ "edge": "bottom", "of": [".me", ".composer"], "on": "computer" }] }
// edge: left, right, top, bottom, middle (the height of its center), center (across), height, width.
//
// It fails (exit 1) on: a line that is off by more than 1 px, something cut off at the side, text or a button that a box
// cuts (a text that its own box shortens, with dots and at least four letters' width left, is fine), an unreadably narrow
// field, a touch target of which a finger reaches less than 44 px on a phone, more than three blurred surfaces, text with
// no room, an empty run, an unexpected address, heading or color mode, and an error on the page. It also names near
// misses: neighbours in a row whose middles differ by 1 to 6 px. Those are for a person to look at.
import { mkdirSync, readFileSync, writeFileSync } from "node:fs";
import path from "node:path";
import { chromium } from "@playwright/test";

const SIZES = [["desktop", 1440, 900], ["laptop", 1280, 720], ["narrow", 900, 800], ["phone", 390, 844], ["small-phone", 360, 640], ["old-phone", 320, 568]];
const args = process.argv.slice(2);
const options = { base: "http://127.0.0.1:3100", out: "", state: "", sizes: "", modes: "light" };
const given = [];
for (let i = 0; i < args.length; i += 1) {
  if (!args[i].startsWith("--")) { given.push(args[i]); continue; }
  const name = args[i].slice(2);
  if (!(name in options) || args[i + 1] === undefined) { console.error(`Unknown or empty option ${args[i]}`); process.exit(2); }
  options[name] = args[i += 1];
}
const pages = given.flatMap((entry) => (entry.endsWith(".json") ? JSON.parse(readFileSync(entry, "utf8")) : [entry]))
  .map((entry) => (typeof entry === "string" ? { address: entry } : entry));
if (!pages.length) { console.error("Give a list.json or at least one address."); process.exit(2); }
const wanted = options.sizes ? options.sizes.split(",") : SIZES.map(([name]) => name);
const sizes = SIZES.filter(([name]) => wanted.includes(name));
if (sizes.length !== wanted.length) { console.error(`Sizes are ${SIZES.map(([name]) => name).join(", ")}.`); process.exit(2); }
const modes = options.modes.split(",");
if (modes.some((mode) => mode !== "light" && mode !== "dark")) { console.error("Modes are light, dark."); process.exit(2); }
if (options.out) mkdirSync(options.out, { recursive: true });

/** Runs in the page. */
function measure({ phone, lines, address, mode, heading }) {
  const W = document.documentElement.clientWidth;
  const H = window.innerHeight;
  const box = (e) => e.getBoundingClientRect();
  const rendered = (e) => !e.closest("[inert]") && e.checkVisibility({ opacityProperty: true, visibilityProperty: true, contentVisibilityAuto: true });
  const seen = (e) => {
    const r = box(e);
    return r.width > 0 && r.height > 0 && rendered(e);
  };
  const name = (e) => {
    const label = (e.getAttribute("aria-label") || e.innerText || e.getAttribute("placeholder") || "").trim().split("\n")[0].slice(0, 32);
    const cls = typeof e.className === "string" ? e.className.trim().split(/\s+/)[0] : "";
    return `${e.tagName.toLowerCase()}${cls ? `.${cls}` : ""}${label ? ` "${label}"` : ""}`;
  };
  const px = (n) => Math.round(n * 10) / 10;
  const every = [...document.body.querySelectorAll("*")].filter((e) => !e.closest("svg") || e.tagName === "svg");
  const shown = every.filter(seen);
  // An open window or menu lies over the page: what is under it cannot be pressed and is not measured for touch.
  const over = [...document.querySelectorAll('[role="dialog"],[role="menu"]')].filter(seen).pop();
  const wrong = [];
  const near = [];

  if (location.href !== address) wrong.push("address: the page ended at another URL");
  const root = document.documentElement;
  const applied = root.classList.contains("dark") ? "dark" : "light";
  const scheme = getComputedStyle(root).colorScheme;
  if (applied !== mode || (["light", "dark"].includes(scheme) && scheme !== mode)) {
    wrong.push(`mode: asked for ${mode}, page is ${applied} (color-scheme: ${scheme})`);
  }

  // A fallback page can have both the requested URL and a 200 response. Don't match a sidebar,
  // a subheading or a hidden copy of the expected title instead of the page's actual heading.
  if (heading !== undefined) {
    const scope = shown.find((e) => e.matches('main, [role="main"]')) ?? document.body;
    const title = [...scope.querySelectorAll('h1, [role="heading"][aria-level="1"]')].find((e) => seen(e) && !e.closest(".sr-only"));
    const normalize = (s) => s.trim().replace(/\s+/g, " ");
    const actual = normalize(title?.innerText ?? "");
    if (!actual || actual !== normalize(heading)) wrong.push(`heading: expected ${JSON.stringify(heading)}, got ${actual ? JSON.stringify(actual) : "no visible page heading"}`);
  }

  // 1. The page's one left edge.
  let edge = null;
  for (const page of [...document.querySelectorAll(".fl-page")].filter(seen)) {
    const style = getComputedStyle(page);
    const left = box(page).left + parseFloat(style.paddingLeft);
    const right = box(page).right - parseFloat(style.paddingRight);
    edge ??= left;
    for (const e of page.querySelectorAll(".fl-title, .fl-h, .fl-foot, .fl-bar, .fl-seg, .fl-group, [data-fl-edge]")) {
      if (!seen(e) || e.parentElement.closest(".fl-group, .fl-fold")) continue;
      const r = box(e);
      if (Math.abs(r.left - left) > 1) wrong.push(`line: ${name(e)} begins at ${px(r.left)}, the page at ${px(left)}`);
      if (r.right > right + 1) wrong.push(`line: ${name(e)} ends at ${px(r.right)}, the page at ${px(right)}`);
    }
  }

  // 2. The lines the list asks for.
  const at = { left: (r) => r.left, right: (r) => r.right, top: (r) => r.top, bottom: (r) => r.bottom, middle: (r) => (r.top + r.bottom) / 2, center: (r) => (r.left + r.right) / 2, height: (r) => r.height, width: (r) => r.width };
  for (const { edge: side, of } of lines) {
    const found = of.map((selector) => [selector, [...document.querySelectorAll(selector)].find(seen)]);
    for (const [selector, e] of found) if (!e) wrong.push(`line: nothing on the screen is ${selector}`);
    const values = found.filter(([, e]) => e).map(([selector, e]) => [selector, at[side](box(e))]);
    for (const [selector, value] of values.slice(1)) {
      if (Math.abs(value - values[0][1]) > 1) wrong.push(`line: ${side} of ${selector} is ${px(value)}, of ${values[0][0]} ${px(values[0][1])}`);
    }
  }

  // 3. Near misses: what stands side by side in one parent and shares a middle almost, but not quite.
  const pressable = 'button, a[href], input, select, textarea, summary, [role="button"], [role="switch"], [role="tab"], [role="menuitem"], [role="menuitemcheckbox"], [role="menuitemradio"], [role="checkbox"], [role="radio"]';
  for (const parent of new Set(shown.filter((e) => e.matches(pressable) || e.tagName === "IMG" || e.tagName === "svg").map((e) => e.parentElement))) {
    const row = [...parent.children].filter((e) => seen(e) && box(e).height <= 64 && !["absolute", "fixed"].includes(getComputedStyle(e).position));
    for (let i = 1; i < row.length; i += 1) {
      const a = box(row[i - 1]);
      const b = box(row[i]);
      if (b.left < a.right - 1 || Math.min(a.bottom, b.bottom) - Math.max(a.top, b.top) < Math.min(a.height, b.height) / 2) continue;
      const off = Math.abs(at.middle(a) - at.middle(b));
      if (off > 1 && off <= 6) near.push(`${name(row[i - 1])} and ${name(row[i])}: middles ${px(off)} px apart`);
    }
  }

  // 4. Cut off. What can be scrolled sideways, or lies wholly outside like a closed drawer, is not cut off.
  const scrollsAway = (e) => {
    for (let p = e.parentElement; p && p !== document.body; p = p.parentElement) {
      const x = getComputedStyle(p).overflowX;
      if ((x === "auto" || x === "scroll") && p.scrollWidth > p.clientWidth + 1) return true;
      if (x !== "visible" && box(p).left >= -1 && box(p).right <= W + 1) return true; // its own window shows it whole or clips it: see the text test
    }
    return false;
  };
  const wide = shown.filter((e) => { const r = box(e); return (r.right > W + 1 || r.left < -1) && r.left < W && r.right > 0 && getComputedStyle(e).pointerEvents !== "none" && !scrollsAway(e); });
  for (const e of wide.filter((x) => !wide.includes(x.parentElement))) wrong.push(`cut off: ${name(e)} reaches from ${px(box(e).left)} to ${px(box(e).right)} of ${W}`);
  if (document.scrollingElement.scrollWidth > W + 1) wrong.push(`cut off: the page itself is ${document.scrollingElement.scrollWidth} wide, the screen ${W}`);
  // Measure the letters, not just their parent's scrollWidth. A flex child can have no width at all,
  // or paint at full width and lose part of a line several boxes up. Check each line on both axes.
  // A scrolling pane can bring its text into view. Test where that line can be seen inside the
  // pane, rather than blaming an outer card for clipping the lines currently below the fold.
  const reachable = (a, b, start, end) => {
    const size = Math.min(b - a, end - start);
    const first = Math.max(start, Math.min(a, end - size));
    return [first, first + size];
  };
  const walk = document.createTreeWalker(document.body, NodeFilter.SHOW_TEXT);
  const range = document.createRange();
  const clips = (overflow) => overflow === "hidden" || overflow === "clip";
  const linesOf = (what) => { range.selectNodeContents(what); return [...range.getClientRects()].filter((r) => r.width > 0.5 && r.height > 0); };
  const middleOf = (r) => (r.top + r.bottom) / 2;
  // What a box shows of something in it, now or once it is scrolled there.
  const within = (p, { left, right, top, bottom }) => {
    const s = getComputedStyle(p);
    if ((s.overflowX === "visible" && s.overflowY === "visible") || s.display === "inline") return { left, right, top, bottom };
    const x = box(p).left + p.clientLeft, y = box(p).top + p.clientTop;
    if (clips(s.overflowX)) [left, right] = [Math.max(left, x), Math.min(right, x + p.clientWidth)];
    else if (p.scrollWidth > p.clientWidth) [left, right] = reachable(left, right, x, x + p.clientWidth);
    if (clips(s.overflowY)) [top, bottom] = [Math.max(top, y), Math.min(bottom, y + p.clientHeight)];
    else if (p.scrollHeight > p.clientHeight) [top, bottom] = reachable(top, bottom, y, y + p.clientHeight);
    return { left, right, top, bottom };
  };
  // What is left of a button after every box around it, and the first box that cuts it. A box that a button is not
  // placed in, because the button is absolute or fixed, does not cut it.
  const leftOf = (e) => {
    let part = box(e), by = null, place = getComputedStyle(e).position;
    for (let p = e.parentElement; p && p !== document.body; p = p.parentElement) {
      const s = getComputedStyle(p);
      const holds = s.transform !== "none" || (place !== "fixed" && s.position !== "static");
      if ((place === "absolute" || place === "fixed") && !holds) continue;
      const next = within(p, part);
      if (next.right - next.left < part.right - part.left - 1 || next.bottom - next.top < part.bottom - part.top - 1) by ??= p;
      [part, place] = [next, s.position];
    }
    return { width: Math.max(0, part.right - part.left), height: Math.max(0, part.bottom - part.top), by };
  };
  // Shortened on purpose, with dots: only by the box that lays out the text itself. The browser draws no dots for a
  // block inside such a box, nor in a flex or grid box, so there the text is simply cut.
  const dotted = (e) => {
    for (let p = e; p && p !== document.body; p = p.parentElement) {
      const s = getComputedStyle(p);
      if (s.textOverflow === "ellipsis" && clips(s.overflowX) && !/^inline$|flex|grid/.test(s.display)) return p;
      if (!s.display.startsWith("inline")) return null;
    }
    return null;
  };
  // The same for a text that ends after a number of lines. Fewer lines than that on the screen: something else cuts it.
  const clamped = (e) => {
    for (let p = e; p && p !== document.body; p = p.parentElement) {
      const s = getComputedStyle(p);
      if (s.webkitLineClamp !== "none" && clips(s.overflowY)) {
        const bottom = box(p).top + p.clientTop + p.clientHeight;
        const lines = [];
        for (const r of linesOf(p).sort((a, b) => a.bottom - b.bottom)) if (!lines.length || middleOf(r) > lines.at(-1).bottom) lines.push(r);
        const whole = lines.filter((r) => r.bottom <= bottom + 0.2 * r.height).length;
        return whole >= Math.min(Number(s.webkitLineClamp), lines.length) ? p : null;
      }
      if (/flex|grid/.test(s.display)) return null;
    }
    return null;
  };
  const judged = new Set();
  for (let node; (node = walk.nextNode());) {
    const e = node.parentElement;
    if (!node.data.trim() || !e || e.closest("script, style, svg, option, select, textarea, .sr-only") || !rendered(e)) continue;
    const style = getComputedStyle(e);
    if (style.clipPath !== "none" || style.clip !== "auto") continue; // visually hidden labels
    const rects = linesOf(node);
    const dots = dotted(e);
    const clamp = clamped(e);
    const minimum = Math.min(4 * parseFloat(style.fontSize), Math.max(0, ...rects.map((r) => r.width)));
    let widest = 0;
    for (const line of rects) {
      let { left, right, top, bottom } = line;
      if (clamp && middleOf(line) > box(clamp).bottom) continue; // left out behind the dots
      for (let p = e; p && p !== document.body; p = p.parentElement) {
        const s = getComputedStyle(p);
        const before = right - left;
        ({ left, right, top, bottom } = within(p, { left, right, top, bottom }));
        // The dots excuse their own box alone, not another one that clips what is left.
        const lostWidth = clips(s.overflowX) && before - (right - left) > 1.5 && p !== dots;
        const lostHeight = clips(s.overflowY) && bottom - top < line.height * 0.8;
        if (lostWidth || lostHeight) wrong.push(`cut off: text of ${name(e)} by ${name(p)}`);
      }
      if (bottom > top) widest = Math.max(widest, right - left);
    }
    // Of a shortened text enough has to be left to read. That counts for the whole of it: its last words may be gone.
    const short = dots ?? clamp;
    if (short && judged.has(short)) continue;
    if (short) {
      const x = box(short).left + short.clientLeft, y = box(short).top + short.clientTop, all = linesOf(short);
      const inside = all.filter((line) => middleOf(line) > y && middleOf(line) < y + short.clientHeight);
      if (inside.length < all.length || all.some((line) => line.right > x + short.clientWidth + 1.5)) {
        judged.add(short);
        const left = Math.max(0, ...inside.map((line) => {
          const beside = inside.filter((other) => Math.abs(middleOf(other) - middleOf(line)) < line.height / 2);
          const from = Math.max(x, Math.min(...beside.map((other) => other.left)));
          return Math.min(x + short.clientWidth, Math.max(...beside.map((other) => other.right))) - from;
        }));
        if (left < 4 * parseFloat(getComputedStyle(short).fontSize) - 1) wrong.push(`text: ${name(short)} has only ${px(left)} px`);
        continue;
      }
    }
    const room = Math.min(box(e).width, widest);
    if (!rects.length || room < 1 || room < minimum - 1) wrong.push(`text: ${name(e)} has only ${px(room)} px`);
  }
  for (const e of shown.filter((x) => x.matches("button, a[href]") && box(x).bottom > 0 && box(x).top < H)) {
    const { width, height, by } = leftOf(e);
    if (by && width > 0 && height > 0) wrong.push(`cut off: ${name(e)} by ${name(by)}`); // one that is wholly out of sight waits there, as in a closed drawer
  }

  // 'shown' excludes zero-width boxes. Count those here too: a tall, clickable label is not room to type.
  for (const e of every) {
    if (!e.matches("input, textarea, select, [role=textbox]") || !rendered(e)) continue;
    if (e instanceof HTMLInputElement && ["hidden", "checkbox", "radio", "range", "color", "image", "submit", "reset", "button", "file"].includes(e.type)) continue;
    const style = getComputedStyle(e);
    if (style.clipPath !== "none" || style.clip !== "auto") continue;
    const room = e.clientWidth - parseFloat(style.paddingLeft) - parseFloat(style.paddingRight);
    const minimum = Math.max(44, Math.min(120, 6 * parseFloat(style.fontSize)));
    if (room < minimum) wrong.push(`field: ${name(e)} has ${px(room)} px for text; needs ${px(minimum)}`);
  }

  // 5. Touch. A larger area around a small mark counts, so the four sides are tried with the page's own hit test.
  if (phone) {
    for (const e of (over ? [...over.querySelectorAll("*")].filter(seen) : shown).filter((x) => x.matches(pressable) && !x.disabled)) {
      const r = box(e);
      const left = leftOf(e); // a finger reaches only what no box cuts off
      if ((left.height >= 43.5 && left.width >= 43.5) || r.width < 4 || !left.width || !left.height || getComputedStyle(e).pointerEvents === "none") continue;
      if (e.tagName === "A" && getComputedStyle(e).display === "inline" && e.closest("p, li, td, dd")) continue; // a link inside a sentence
      const label = e.closest("label") ?? (e.id ? document.querySelector(`label[for="${CSS.escape(e.id)}"]`) : null);
      if (label && leftOf(label).height >= 43.5 && leftOf(label).width >= 43.5) continue;
      const x = (r.left + r.right) / 2;
      const y = (r.top + r.bottom) / 2;
      const hits = (dx, dy) => { const t = document.elementFromPoint(x + dx, y + dy); return !!t && (e.contains(t) || !!label?.contains(t)); };
      if (y > 22 && y < H - 22 && hits(0, 0) && (left.height >= 43.5 || (hits(0, -21) && hits(0, 21))) && (left.width >= 43.5 || (hits(-21, 0) && hits(21, 0)))) continue;
      wrong.push(`touch: ${name(e)} is ${px(left.width)} x ${px(left.height)}`);
    }
  }

  // 6. Blur is slow on a phone.
  const blurred = shown.filter((e) => /blur/.test(getComputedStyle(e).backdropFilter));
  if (blurred.length > 3) wrong.push(`blur: ${blurred.length} surfaces, at most 3`);
  return { edge, wrong: [...new Set(wrong)], near: [...new Set(near)] };
}

/** Runs in the page: ready once nothing has changed for half a second, or after eight seconds on a page that never rests. */
const settled = () => new Promise((done) => {
  let quiet;
  const finish = () => { observer.disconnect(); clearTimeout(quiet); clearTimeout(limit); done(); };
  const again = () => { clearTimeout(quiet); quiet = setTimeout(finish, 500); };
  const observer = new MutationObserver(again);
  const limit = setTimeout(finish, 8_000);
  observer.observe(document.body, { subtree: true, childList: true, attributes: true, characterData: true });
  again();
});

const browser = await chromium.launch({ channel: process.env.PAPERCLIP_PLAYWRIGHT_CHANNEL || undefined });
const report = [];
let failed = 0;
try {
  for (const [size, width, height] of sizes) {
    const phone = width < 700;
    for (const mode of modes) {
      const context = await browser.newContext({
        baseURL: options.base, viewport: { width, height }, colorScheme: mode === "dark" ? "dark" : "light", reducedMotion: "reduce",
        isMobile: phone, hasTouch: phone, deviceScaleFactor: phone ? 2 : 1, ...(options.state ? { storageState: options.state } : {}),
      });
      let firstEdge = null;
      for (const page of pages) {
        const here = (on) => !on || (on === "phone") === phone;
        if (!here(page.on)) continue;
        const label = page.name ?? page.address;
        const tab = await context.newPage();
        const errors = [];
        tab.on("pageerror", (error) => errors.push(`error: ${error.message.split("\n")[0]}`));
        let result = { edge: null, wrong: [], near: [] };
        try {
          const address = new URL(page.address, options.base).href;
          const response = await tab.goto(address, { waitUntil: "load" });
          if (response && !response.ok()) throw new Error(`HTTP ${response.status()}`);
          await tab.locator(page.wait ?? "h1, main, [role=main]").first().waitFor({ state: "visible", timeout: 30_000 });
          await tab.evaluate(settled);
          for (const press of page.press ?? []) {
            const pressed = tab.locator("button, a, [role=button], [role=menuitem], [role=menuitemcheckbox], [role=menuitemradio], [role=tab], summary");
            const text = tab.getByText(press, { exact: true });
            await pressed.and(tab.getByLabel(press, { exact: true }).or(text)).or(pressed.filter({ has: text })).first().click();
          }
          if (page.press?.length) await tab.evaluate(settled);
          await tab.evaluate(async () => {
            await document.fonts.ready;
            await Promise.allSettled(document.getAnimations().filter((a) => a.effect?.getTiming().iterations !== Infinity).map((a) => a.finished));
            await new Promise((done) => requestAnimationFrame(() => requestAnimationFrame(done)));
          });
          result = await tab.evaluate(measure, { phone, address, mode, heading: page.heading, lines: (page.lines ?? []).filter((line) => here(line.on)) });
          if (result.edge !== null && !page.ownEdge) {
            firstEdge ??= { at: result.edge, label };
            if (Math.abs(result.edge - firstEdge.at) > 1) result.wrong.push(`line: the page begins at ${result.edge}, ${firstEdge.label} at ${firstEdge.at}`);
          }
          if (options.out) await tab.screenshot({ path: path.join(options.out, `${label.replace(/[^a-z0-9]+/gi, "-").replace(/^-|-$/g, "") || "page"}-${size}-${mode}.png`) });
        } catch (error) {
          result.wrong.push(`error: could not measure it: ${error.message.split("\n")[0]}`);
        }
        result.wrong.push(...errors);
        failed += result.wrong.length;
        report.push({ page: label, size, mode, ...result });
        console.log(`${result.wrong.length ? "FAIL" : "ok  "} ${size} ${mode} ${label}`);
        for (const line of result.wrong) console.log(`       ${line}`);
        for (const line of result.near) console.log(`       look at: ${line}`);
        await tab.close();
      }
      await context.close();
    }
  }
} finally {
  await browser.close();
}
if (!report.length) {
  console.error("FAIL no page matched the requested sizes. Nothing was measured.");
  failed += 1;
}
if (options.out) writeFileSync(path.join(options.out, "report.json"), `${JSON.stringify(report, null, 2)}\n`);
console.log(`${report.length} looks, ${failed} faults, ${report.reduce((n, r) => n + r.near.length, 0)} near misses`);
process.exit(failed ? 1 : 0);
