import fs from "node:fs";
import path from "node:path";
import { expect, test } from "@playwright/test";

const outDir = process.env.QUESTION_ANSWER_RECEIPTS_OUT;

test("plain saved answers render as plain text in the chat receipt", async ({ page }, testInfo) => {
  const errors: string[] = [];
  page.on("pageerror", (error) => errors.push(error.message));
  await page.route((url) => url.pathname.startsWith("/api/"), (route) => route.fulfill({ json: [] }));
  await page.goto("/tests/question-answer-receipts.html");
  await expect(page.getByTestId("question-answer-receipt")).toHaveCount(16);
  await page.evaluate(() => document.fonts.ready);

  const metrics = await page.evaluate(() => {
    const receipts = Array.from(document.querySelectorAll<HTMLElement>('[data-testid="question-answer-receipt"]'));
    const snapshots = receipts.map((receipt, index) => {
      const bold = receipt.querySelector("dd strong")?.closest<HTMLElement>("dd") ?? null;
      const link = receipt.querySelector<HTMLElement>('dd a[href="https://example.com/launch-plan"]')?.closest<HTMLElement>("dd") ?? null;
      const mention = receipt.querySelector<HTMLElement>('dd a[data-mention-kind="agent"]')?.closest<HTMLElement>("dd") ?? null;
      const rich = bold ?? link ?? mention;
      const richWrapper = rich?.querySelector<HTMLElement>(".paperclip-markdown") ?? null;
      const richInner = bold?.querySelector("strong")
        ?? link?.querySelector("a")
        ?? mention?.querySelector("a")
        ?? null;
      const rect = richInner?.getBoundingClientRect();
      const style = richInner ? getComputedStyle(richInner) : null;
      return {
        index,
        elements: receipt.querySelectorAll("*").length + 1,
        descendants: receipt.querySelectorAll("*").length,
        markdownBodies: receipt.querySelectorAll(".paperclip-markdown").length,
        richMarkdownBodies: receipt.querySelectorAll('.paperclip-markdown:not([data-body-format="plain"])').length,
        plainBodies: receipt.querySelectorAll('[data-body-format="plain"]').length,
        paragraphs: receipt.querySelectorAll("dl p").length,
        inlineSpans: receipt.querySelectorAll("span.inline").length,
        text: receipt.innerText,
        textContent: receipt.textContent,
        richKind: bold ? "bold" : link ? "link" : mention ? "mention" : null,
        richSnapshot: rich && richWrapper && richInner ? {
          ddHtml: rich.innerHTML,
          wrapperClass: richWrapper.className,
          innerHtml: richInner.outerHTML,
          text: richInner.textContent,
          rect: rect ? { x: rect.x, y: rect.y, width: rect.width, height: rect.height } : null,
          font: style ? {
            fontSize: style.fontSize,
            lineHeight: style.lineHeight,
            fontWeight: style.fontWeight,
            color: style.color,
          } : null,
        } : null,
      };
    });
    return {
      totalReceipts: receipts.length,
      plainReceipts: snapshots.filter((item) => item.richKind === null),
      richReceipts: snapshots.filter((item) => item.richKind !== null),
      totals: {
        elements: snapshots.reduce((sum, item) => sum + item.elements, 0),
        markdownBodies: snapshots.reduce((sum, item) => sum + item.markdownBodies, 0),
        richMarkdownBodies: snapshots.reduce((sum, item) => sum + item.richMarkdownBodies, 0),
        plainBodies: snapshots.reduce((sum, item) => sum + item.plainBodies, 0),
      },
    };
  });

  const screenshot = await page.screenshot({ fullPage: true });
  if (outDir) {
    fs.mkdirSync(outDir, { recursive: true });
    fs.writeFileSync(path.join(outDir, "metrics.json"), JSON.stringify(metrics, null, 2));
    fs.writeFileSync(path.join(outDir, "receipts.png"), screenshot);
  }
  await testInfo.attach("question-answer-receipts-metrics.json", {
    body: JSON.stringify(metrics, null, 2),
    contentType: "application/json",
  });
  await testInfo.attach("question-answer-receipts.png", {
    body: screenshot,
    contentType: "image/png",
  });

  console.log(JSON.stringify({
    totalReceipts: metrics.totalReceipts,
    plainElements: metrics.plainReceipts.map((item) => item.elements),
    plainMarkdownBodies: metrics.plainReceipts.map((item) => item.markdownBodies),
    plainRichMarkdownBodies: metrics.plainReceipts.map((item) => item.richMarkdownBodies),
    plainParagraphs: metrics.plainReceipts.map((item) => item.paragraphs),
    plainInlineSpans: metrics.plainReceipts.map((item) => item.inlineSpans),
    totals: metrics.totals,
  }));

  for (const receipt of metrics.plainReceipts) {
    expect(receipt.elements, `receipt ${receipt.index} plain element count`).toBeLessThan(29);
    expect(receipt.markdownBodies, `receipt ${receipt.index} markdown wrappers`).toBe(6);
    expect(receipt.richMarkdownBodies, `receipt ${receipt.index} rich markdown renders`).toBe(2);
    expect(receipt.inlineSpans, `receipt ${receipt.index} inline span wrappers`).toBe(0);
    expect(receipt.paragraphs, `receipt ${receipt.index} rendered prompt paragraphs`).toBe(2);
  }

  const richKinds = metrics.richReceipts.map((item) => item.richKind).sort();
  expect(richKinds).toEqual(["bold", "link", "mention"]);
  for (const receipt of metrics.richReceipts) {
    expect(receipt.richSnapshot, `receipt ${receipt.index} rich answer snapshot`).not.toBeNull();
    expect(receipt.richSnapshot!.ddHtml).not.toBe("");
  }
  expect(errors).toEqual([]);
});
