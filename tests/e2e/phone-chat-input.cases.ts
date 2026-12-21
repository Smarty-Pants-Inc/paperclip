import { writeFile } from "node:fs/promises";
import { test, expect } from "@playwright/test";
import { setup, json } from "./agent-chat.shared";
import {
  openChat, card, editor, add, selector, sendButton, stop, rect, settle, capture,
  measure, visibleTextLines, assertStatus, assertRow, hold, model,
} from "./phone-chat-input.shared";

// The phone cases of the former phone-chat-input.spec.ts, unchanged, for one
// viewport and theme. Each phone-chat-input-<width>-<theme>.spec.ts file calls
// this once, so every file stays under the per-file CI budget.
export function phoneChatInputCases(viewport: { width: number; height: number }, theme: "light" | "dark") {
  test.describe(`${viewport.width} ${theme}`, () => {
    test.use({ viewport, isMobile: true, hasTouch: true, deviceScaleFactor: 3, colorScheme: theme });
    test.setTimeout(120_000);
    let fixture: Awaited<ReturnType<typeof setup>>;
    test.beforeEach(async ({ page, request }) => {
      fixture = await setup(request);
      await openChat(page, request, theme, fixture);
    });
    test.afterEach(async ({ page, request }) => {
      // Unmount query observers before draining intercepted metadata requests.
      // Otherwise cleanup competes with fresh background refetches from the
      // still-mounted conversation. Keep all handler errors observable.
      await page.goto("about:blank");
      await page.unrouteAll({ behavior: "wait" });
      if (fixture) {
        await fixture.restore();
        await json(await request.patch(`/api/companies/${fixture.company.id}`, { data: { status: "archived" } }));
      }
    });

    test("measurements: empty, one line, three lines, working", async ({ page, request }, info) => {
      const rows = [];
      for (const [state, text] of [["empty", ""], ["one-line", "One line"], ["three-lines", "One\nTwo\nThree"]]) {
        await editor(page).fill(text!);
        rows.push(await measure(page, state!));
        await capture(page, info, state!);
      }
      await editor(page).fill("");
      await hold(page, request, fixture);
      rows.push(await measure(page, "working"));
      await capture(page, info, "working");
      const heightsPath = info.outputPath("heights.json");
      await writeFile(heightsPath, JSON.stringify(rows, null, 2));
      await info.attach("heights", { path: heightsPath, contentType: "application/json" });
    });

    test("contracts: rest, tap targets, two-line selector and idle status", async ({ page }, info) => {
      await capture(page, info, "rest");
      expect.soft((await rect(card(page))).height).toBeLessThanOrEqual(53);
      await assertRow(page, sendButton(page), true);
      await expect(page.getByTestId("task-chat-status-line")).toHaveCount(0);
      const first = page.getByTestId("task-chat-composer-model-label").last();
      const second = page.getByTestId("task-chat-composer-level-label").last();
      expect.soft(await first.innerText()).not.toContain("/");
      expect.soft(await second.count(), "C3 reasoning label").toBe(1);
      if (await second.count()) {
        expect.soft(await second.innerText()).toBe("High");
        const top = await rect(first), bottom = await rect(second);
        expect.soft(top.bottom).toBeLessThanOrEqual(bottom.y);
        const trigger = await rect(selector(page));
        expect.soft(top.y).toBeGreaterThanOrEqual(trigger.y);
        expect.soft(bottom.bottom).toBeLessThanOrEqual(trigger.bottom);
      }
      if (viewport.width === 375) {
        // A real preferred catalog label, long enough to exercise the wider
        // trigger, without ever exposing its provider path in the row.
        await page.route(`**/api/companies/${fixture.company.id}/adapters/pi_local/models*`, route =>
          route.fulfill({ json: [{ ...model, label: "Claude Fable 5.2" }] }));
        await page.reload();
        await expect(first).toHaveText("Claude Fable 5.2", { timeout: 30_000 });
        await expect(second).toHaveText("High");
        await assertRow(page, sendButton(page), true);
        const labelFits = await first.evaluate(e => e.scrollWidth <= e.clientWidth);
        expect(labelFits, "long model label is readable at 375").toBe(true);
        await capture(page, info, "long-model-label");
      }
    });

    test("contracts: grows through five lines then scrolls", async ({ page }, info) => {
      const heights = [];
      for (let lines = 1; lines <= 7; lines++) {
        await editor(page).fill(Array.from({ length: lines }, (_, i) => `Line ${i + 1}`).join("\n"));
        await settle(page);
        if (lines > 5) await expect.poll(() => editor(page).evaluate(element => {
          const line = Number.parseFloat(getComputedStyle(element).lineHeight);
          return Math.abs(element.scrollTop / line - Math.round(element.scrollTop / line));
        }), { message: "caret scrolling settles on a whole line" }).toBeLessThan(0.01);
        heights.push({ card: (await rect(card(page))).height, field: (await rect(editor(page))).height });
        await capture(page, info, `lines-${lines}`);
        if (lines >= 5) {
          const visibleLines = await visibleTextLines(page);
          await info.attach(`visible-lines-${lines}`, {
            body: Buffer.from(JSON.stringify(visibleLines)), contentType: "application/json",
          });
          expect.soft(visibleLines.count, `no part of a sixth visible line at ${lines}`).toBe(5);
        }
        if (lines > 1 && lines <= 5) expect.soft(heights[lines - 1]!.field, `field grows at line ${lines}`).toBeGreaterThan(heights[lines - 2]!.field);
        if (lines >= 6) {
          expect.soft(Math.abs(heights[lines - 1]!.card - heights[4]!.card), `card capped at line ${lines}`).toBeLessThanOrEqual(1);
          expect.soft(await editor(page).evaluate(e => e.scrollHeight > e.clientHeight), `field scrolls at line ${lines}`).toBe(true);
        }
        // Other controls align with the bottom line, not the growing field's centre.
        if (lines > 1) {
          const r = await Promise.all([add(page), selector(page), sendButton(page)].map(rect));
          const centers = r.map(b => b.y + b.height / 2);
          expect.soft(Math.max(...centers) - Math.min(...centers)).toBeLessThanOrEqual(4);
          const field = await rect(editor(page));
          expect.soft(Math.abs(r[0]!.bottom - field.bottom)).toBeLessThanOrEqual(8);
        }
      }
      // A small wheel delta must be allowed during the gesture, then settle
      // at five lines; snapping every scroll event would trap small deltas.
      await editor(page).hover();
      await page.mouse.wheel(0, -13);
      await expect.poll(async () => (await visibleTextLines(page)).scrollTop).toBe(24);
      expect((await visibleTextLines(page)).count).toBe(5);
      await capture(page, info, "lines-7-wheel-settled");
      await editor(page).press("ControlOrMeta+End");
      await editor(page).press("Shift+Enter");
      await page.keyboard.insertText("Line 8");
      await expect(editor(page)).toContainText("Line 8");
      await expect.poll(async () => (await visibleTextLines(page)).count).toBe(5);
      await capture(page, info, "lines-8-keyboard");
      await info.attach("growth-heights", { body: Buffer.from(JSON.stringify(heights)), contentType: "application/json" });
    });

    test("contracts: attached file is inside card above the row", async ({ page }, info) => {
      await card(page).locator('input[type="file"]').setInputFiles({
        name: "phone-note.txt", mimeType: "text/plain", buffer: Buffer.from("Owned phone composer fixture\n"),
      });
      const attachment = page.getByTestId("task-chat-composer-attachments").last();
      await expect(attachment).toContainText("phone-note.txt");
      await expect(attachment).not.toContainText("Uploading");
      await capture(page, info, "attached");
      const file = await rect(attachment), outer = await rect(card(page));
      expect.soft(file.y).toBeGreaterThanOrEqual(outer.y);
      expect.soft(file.bottom).toBeLessThanOrEqual(outer.bottom);
      expect.soft(file.x).toBeGreaterThanOrEqual(outer.x);
      expect.soft(file.right).toBeLessThanOrEqual(outer.right);
      const controls = await Promise.all([add(page), editor(page), selector(page), sendButton(page)].map(rect));
      expect.soft(file.bottom).toBeLessThanOrEqual(Math.min(...controls.map(r => r.y)));
      await assertRow(page, sendButton(page), true);
    });

    test("contracts: Stop replaces send, working status, queued strip above card", async ({ page, request }, info) => {
      const before = await rect(sendButton(page));
      await hold(page, request, fixture);
      await capture(page, info, "working");
      const after = await rect(stop(page));
      expect.soft(Math.abs(after.x - before.x)).toBeLessThanOrEqual(2);
      expect.soft(Math.abs(after.y - before.y)).toBeLessThanOrEqual(2);
      await assertRow(page, stop(page), true);
      await assertStatus(page);
      await selector(page).tap();
      await expect.soft(page.getByTestId("composer-mobile-dialog")).toContainText("Applies from your next message.", { timeout: 500 });
      await page.keyboard.press("Escape");
      // Legacy conversation sends appear directly in history, not in the task
      // queue strip. Exercise that shared-composer state on a real owned task,
      // following composer-stop.spec.ts, rather than mocking a queue response.
      const live = await json(await request.get(`/api/companies/${fixture.company.id}/live-runs`));
      for (const run of live) await json(await request.post(`/api/heartbeat-runs/${run.id}/cancel`));
      await json(await request.patch(`/api/agents/${fixture.agent.id}`, { data: {
        adapterConfig: {
          command: process.execPath,
          args: ["-e", "setInterval(() => console.log('Phone queue fixture working'), 250)"],
          env: { NODE_OPTIONS: "" }, graceSec: 1,
        }, replaceAdapterConfig: true,
      } }));
      const queuedTask = await json(await request.post(`/api/companies/${fixture.company.id}/issues`, { data: {
        title: "TEST phone composer queue", status: "todo", assigneeAgentId: fixture.agent.id,
      } }));
      await page.goto(`/${fixture.company.issuePrefix}/issues/${queuedTask.identifier}`);
      await expect(stop(page)).toBeVisible({ timeout: 30_000 });
      // Ordinary user sends are intentionally echoed inline on this base
      // (IssueDetail.tsx); a saved interaction answer is the real tray entry.
      const interaction = await json(await request.post(`/api/issues/${queuedTask.id}/interactions`, { data: {
        kind: "request_confirmation", continuationPolicy: "wake_assignee",
        payload: { version: 1, prompt: "TEST queued phone response", acceptLabel: "Accept test" },
      } }));
      await json(await request.post(`/api/issues/${queuedTask.id}/interactions/${interaction.id}/accept`, { data: {} }));
      const queued = page.getByTestId("task-chat-queued-messages").last();
      // Accept is persisted before the browser's queued-comments refresh.
      // In the constrained full matrix the first refresh can consume the 5 s
      // default by itself; await real tray readiness, then keep geometry strict.
      await expect(queued).toBeVisible({ timeout: 30_000 });
      await capture(page, info, "queued");
      // The strip is fused onto the card: its bottom edge tucks under the card's top edge by at most 1 px
      // (TaskChatComposerBar's -mb-px). The reply's status line sits above the strip, never between it and the card.
      const queuedBox = await rect(queued);
      expect.soft(queuedBox.bottom).toBeLessThanOrEqual((await rect(card(page))).y + 1);
      expect.soft((await rect(page.getByTestId("task-chat-status-line").last())).bottom).toBeLessThanOrEqual(queuedBox.y);
      expect.soft(await card(page).locator('[data-testid="task-chat-queued-messages"]').count()).toBe(0);
    });

    test("contracts: slider touch, keys, names, Default and Escape", async ({ page }, info) => {
      await selector(page).tap();
      const sheet = page.getByTestId("composer-mobile-dialog");
      const slider = sheet.locator("#composer-run-effort");
      await expect(slider).toBeVisible();
      await expect.poll(() => sheet.evaluate(e => [...e.getAnimations({ subtree: true })].every(a => a.playState !== "running"))).toBe(true);
      const track = await rect(slider);
      expect.soft(track.height, "slider has a 52 px touch target").toBeGreaterThanOrEqual(52);
      await page.touchscreen.tap(track.right - 2, track.y + track.height / 2);
      const max = Number(await slider.getAttribute("max"));
      expect.soft(Number(await slider.inputValue())).toBe(max);
      const highest = await slider.getAttribute("aria-valuetext");
      expect.soft(highest).toBe("Extra High");
      await capture(page, info, "slider-highest");
      const markColors = await sheet.locator('.composer-run-effort-marks > span[data-selected="true"]').evaluateAll(marks =>
        marks.map(mark => getComputedStyle(mark).backgroundColor));
      expect(markColors.length, "selected stop marks exist").toBeGreaterThan(1);
      // Resolve the rail's foreground token in the same color serialization
      // as a mark; visual screenshots additionally establish actual contrast.
      const filledColor = await slider.evaluate(element => {
        const probe = document.createElement('span');
        probe.style.backgroundColor = 'var(--foreground)';
        element.parentElement!.append(probe);
        const color = getComputedStyle(probe).backgroundColor;
        probe.remove();
        return color;
      });
      for (const color of markColors) expect.soft(color, "filled marks must differ from filled rail").not.toBe(filledColor);
      await slider.focus();
      await slider.press("ArrowLeft");
      await slider.press("ArrowLeft");
      expect.soft(Number(await slider.inputValue())).toBe(max - 2);
      expect.soft(await slider.getAttribute("aria-valuetext")).toBe("Medium");
      await capture(page, info, "slider-two-left");
      await slider.press("Home");
      expect.soft(await slider.inputValue()).toBe("0");
      expect.soft(await slider.getAttribute("aria-valuetext")).toBe("Default");
      await capture(page, info, "slider-default");
      await expect.soft(sheet).toContainText("Applies from your next message.", { timeout: 500 });
      await slider.press("Escape");
      await expect(sheet).toBeHidden();
      const level = page.getByTestId("task-chat-composer-level-label").last();
      expect.soft(await level.count()).toBe(1);
      if (await level.count()) expect.soft(await level.innerText()).toBe("High");
      // Reopen and change a non-default value; the second line must follow it.
      await selector(page).tap();
      await slider.focus();
      await slider.press("End");
      await slider.press("ArrowLeft");
      const chosen = await slider.getAttribute("aria-valuetext");
      await slider.press("Escape");
      if (await level.count()) expect.soft(await level.innerText()).toBe(chosen);
      await capture(page, info, "selector-chosen-level");
      // Supplemental pointer drag: release between stops and retain a named,
      // integral stop. The native step=1 range must not rest between marks.
      await selector(page).tap();
      await slider.focus();
      await slider.press("Home");
      await slider.press("ArrowRight");
      expect(await slider.inputValue()).toBe("1");
      await expect.poll(() => sheet.evaluate(e => [...e.getAnimations({ subtree: true })].every(a => a.playState !== "running"))).toBe(true);
      const dragTrack = await rect(slider);
      const y = dragTrack.y + dragTrack.height / 2;
      const usable = dragTrack.width - 28;
      await page.mouse.move(dragTrack.x + 14 + usable / max, y);
      await page.mouse.down();
      await page.mouse.move(dragTrack.x + 14 + usable * (2.4 / max), y, { steps: 12 });
      await page.mouse.up();
      expect(await slider.inputValue()).toBe("2");
      expect(await slider.getAttribute("aria-valuetext")).toBe("Minimal");
      await capture(page, info, "slider-drag-snapped");
      await slider.press("Escape");
      await expect(sheet).toBeHidden();
    });

    test("contracts: Tab order and Enter sends", async ({ page, request }, info) => {
      await editor(page).fill("Keyboard fixture message");
      await add(page).focus();
      await expect(add(page)).toBeFocused();
      for (const control of [editor(page), selector(page), sendButton(page)]) {
        await page.keyboard.press("Tab");
        await expect.soft(control).toBeFocused({ timeout: 500 });
      }
      await capture(page, info, "keyboard-tab");
      await editor(page).focus();
      await editor(page).press("Enter");
      await expect.poll(async () => {
        const chat = await json(await request.get(fixture.chatPath));
        if (!chat) return false;
        const comments = await json(await request.get(`/api/issues/${chat.id}/comments`));
        return comments.some((c: any) => c.body === "Keyboard fixture message");
      }).toBe(true);
      await expect(editor(page)).toHaveText("");
      await capture(page, info, "keyboard-sent");
    });
  });
}
