import { mkdirSync, writeFileSync } from "node:fs";
import { expect, test, type Page } from "@playwright/test";
import {
  NOTES, SONG, PICTURE, expectNeverSteered, expectWaitsForNextRun, openBusyTask, openTask, shot, type Scene,
} from "./helpers/waiting-file";

// Ours. A person sends a file to a task while its agent is in the middle of a reply. Steering carries text alone, so the
// file waits for the next run: the page says so, offers Interrupt and never tries to steer it.
// Each case makes its own company, agent and task on the throwaway server, and leaves its reply ended.
//   pnpm exec playwright test --config tests/e2e/playwright-waiting-file.config.ts

const DEVICES = {
  desktop: { viewport: { width: 1280, height: 900 } },
  phone: { viewport: { width: 390, height: 844 }, hasTouch: true, isMobile: true },
};
// Two server processes (the hosted form) send a text behind a file into the running reply themselves; one does not.
const TWO_PROCESSES = process.env.PAPERCLIP_CROSS_PROCESS_WORK === "true";

/** The reply ends by itself, and the run after it opens with the message, once. */
async function endsAndDelivers(page: Page, scene: Scene, id: string, name: string) {
  scene.endReply();
  await expect.poll(async () => (await scene.openedWith(id)).length, { timeout: 90_000 }).toBe(1);
  await scene.quiet();
  expect(await scene.openedWith(id), "runs that opened with the file").toHaveLength(1);
  await expect(scene.row(id)).toHaveCount(0);
  await shot(page, `${name}-next-run-done`);
}

for (const [device, use] of Object.entries(DEVICES)) {
  test.describe(device, () => {
    test.use(use);
    test.afterEach(async ({ page }) => {
      // A case that failed leaves its reply running: end it, so that it does not stand in the next case's way.
      mkdirSync(test.info().outputPath("provider"), { recursive: true });
      writeFileSync(test.info().outputPath("provider", "end"), "");
      const seen = await page.evaluate(() => (window as any).__waiting).catch(() => null);
      console.log(`painted [${test.info().title}] ${JSON.stringify(seen)}`);
    });

    for (const [name, message] of [
      ["a ZIP without a word", () => ({ files: [SONG()] })],
      ["a text with a picture", () => ({ files: [PICTURE()], text: "Use this cover." })],
    ] as const) {
      test(`${device}: ${name} waits for the next run`, async ({ page, request }) => {
        const scene = await openTask(page, request);
        await shot(page, `${device}-working`);
        const file = await scene.send(message());
        await expect.poll(scene.queued).toContain(file);
        await expectWaitsForNextRun(page, scene, file);
        await shot(page, `${device}-waits`);
        await endsAndDelivers(page, scene, file, device);
        await expectNeverSteered(scene, file);
      });
    }

    for (const [when, seenFirst] of [["right behind a file", false], ["behind a file that is seen waiting", true]] as const) {
      test(`${device}: a text ${when} is never said to wait if it joins`, async ({ page, request }) => {
        const scene = await openTask(page, request);
        const file = await scene.send({ files: [SONG()] });
        if (seenFirst) await expectWaitsForNextRun(page, scene, file);
        const later = await scene.send({ text: "LATER: also sort them by year." });
        await expectWaitsForNextRun(page, scene, file);
        await shot(page, `${device}-text-sent`);
        if (TWO_PROCESSES) {
          await expect.poll(scene.queued, { timeout: 30_000 }).not.toContain(later);
          await expect(scene.row(later)).toHaveCount(0);
          expect(scene.providerLog()).toContain("turn/steer LATER");
        } else {
          await expect.poll(scene.queued).toEqual([file, later]);
          await expect(scene.row(later)).toContainText("Queued");
          await expect(scene.row(later).getByRole("button", { name: /^Steer/ })).toHaveCount(0);
        }
        await shot(page, `${device}-text-settled`);
        await endsAndDelivers(page, scene, file, device);
        expect(await scene.openedWith(later), "runs that opened with the text").toHaveLength(TWO_PROCESSES ? 0 : 1);
        if (!TWO_PROCESSES) expect(scene.providerLog()).not.toContain("turn/steer");
        const painted = Object.values((await scene.seen()).rows).flat();
        expect(painted.filter((look) => look.words.includes("LATER") && look.words.includes("Queued for next run")),
          "the text is never said to wait for the next run").toEqual([]);
        await expectNeverSteered(scene, file);
        await expectNeverSteered(scene, later);
      });
    }

    test(`${device}: Interrupt on a waiting file ends the reply and the next run opens with the file`, async ({ page, request }) => {
      const scene = await openTask(page, request);
      const file = await scene.send({ files: [SONG()] });
      await expectWaitsForNextRun(page, scene, file);
      const [first] = await scene.runs();
      await shot(page, `${device}-before-interrupt`);
      await scene.row(file).getByRole("button", { name: "Interrupt" }).click();
      await shot(page, `${device}-interrupted`);
      await expect.poll(async () => (await scene.openedWith(file)).length, { timeout: 90_000 }).toBe(1);
      await scene.quiet();
      expect(await scene.openedWith(file), "runs that opened with the file").toHaveLength(1);
      expect((await scene.runs()).find((run) => run.id === first.id)!.status).toBe("cancelled");
      expect(scene.providerLog()).toContain("turn/interrupt");
      // The person ended it: the reply says so in the words of a Stop, also after a reload.
      for (const again of [false, true]) {
        if (again) {
          await page.reload();
          await page.getByRole("button", { name: "More messages" }).click();
        }
        await expect(page.getByText(/^Stopped after \d+s$/)).toBeVisible({ timeout: 30_000 });
        await expect(page.getByText(/^Run cancelled/)).toHaveCount(0);
      }
      await expect(scene.row(file)).toHaveCount(0);
      await expectNeverSteered(scene, file);
      await shot(page, `${device}-next-run-done`);
    });

    test(`${device}: the words stay after a reload and the next run opens with the file`, async ({ page, request }) => {
      const scene = await openTask(page, request);
      const file = await scene.send({ files: [SONG()] });
      await expectWaitsForNextRun(page, scene, file);
      await shot(page, `${device}-before-reload`);
      await page.reload();
      await expectWaitsForNextRun(page, scene, file);
      await shot(page, `${device}-after-reload`);
      await endsAndDelivers(page, scene, file, device);
      await expectNeverSteered(scene, file);
    });
  });
}

test.describe("desktop", () => {
  test.use(DEVICES.desktop);
  // The page draws another agent's message in the conversation, never in the box above the composer, so it has no
  // words or buttons of a waiting message to get wrong. It must stay that way.
  test("another agent's message with a file offers no Steer", async ({ page, request }) => {
    const scene = await openTask(page, request);
    const theirs = await scene.otherAgentSends();
    await expect.poll(scene.queued).toContain(theirs);
    await expect(page.getByText("Here is the cover I made.")).toBeVisible();
    await expect(scene.row(theirs)).toHaveCount(0);
    await expect(page.getByRole("button", { name: /^Steer/ })).toHaveCount(0);
    await shot(page, "desktop-agent-file-waits");
    scene.endReply();
    await scene.quiet();
    await expectNeverSteered(scene, theirs);
  });

  test("an agent that takes nothing into its run: the file says it waits, and Interrupt stays on both", async ({ page, request }) => {
    const release = test.info().outputPath("release");
    const scene = await openBusyTask(page, request, release);
    try {
      const file = await scene.send({ files: [NOTES()] });
      const later = await scene.send({ text: "LATER: also sort them by year." });
      await expectWaitsForNextRun(page, scene, file);
      await expect(scene.row(later)).toContainText("Queued");
      await expect(scene.row(later)).not.toContainText("Queued for next run");
      await expect(scene.row(later).getByRole("button", { name: "Interrupt" })).toBeEnabled();
      await expect(page.getByRole("button", { name: /^Steer/ })).toHaveCount(0);
      await shot(page, "desktop-busy-agent-waits");
    } finally {
      writeFileSync(release, "");
    }
  });
});
