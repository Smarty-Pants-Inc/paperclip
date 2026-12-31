import { expect, test } from "@playwright/test";
import { json, setup } from "./agent-chat.shared";

// A 1px PNG and a solid green 16px HEIC. The latter has no browser MIME hint.
const png = "iVBORw0KGgoAAAANSUhEUgAAAAEAAAABCAQAAAC1HAwCAAAAC0lEQVR42mP8/x8AAwMCAO+ip1sAAAAASUVORK5CYII=";
const heic = "AAAAHGZ0eXBoZWljAAAAAG1pZjFoZWljbWlhZgAAAXxtZXRhAAAAAAAAACFoZGxyAAAAAAAAAABwaWN0AAAAAAAAAAAAAAAAAAAAACJpbG9jAAAAAERAAAEAAQAAAAABoAABAAAAAAAAADMAAAAjaWluZgAAAAAAAQAAABVpbmZlAgAAAAABAABodmMxAAAAAA5waXRtAAAAAAABAAAA/GlwcnAAAADcaXBjbwAAAHVodmNDAQNwAAAAkAAAAAAAHvAA/P34+AAADwNgAAEAGEABDAH//wNwAAADAJAAAAMAAAMAHroCQGEAAQApQgEBA3AAAAMAkAAAAwAAAwAeoCCBBZbqrprm4CGgwIAAAAyAAAADAIRiAAEABkQBwXPBiQAAABNjb2xybmNseAABAA0ABoAAAAAUaXNwZQAAAAAAAABAAAAAQAAAAChjbGFwAAAAEAAAAAEAAAAQAAAAAf///9AAAAAC////0AAAAAIAAAAQcGl4aQAAAAADCAgIAAAAGGlwbWEAAAAAAAAAAQABBYECAwWEAAAAO21kYXQAAAAvKAGvEyFkY0D1JyL//3TSn/yHwf8XdlhZ3K6AwVvy+sD2ZJvA86qRnoCHaacwFXg=";

for (const phone of [false, true]) test.describe(phone ? "phone" : "desktop", () => {
  test.use({ viewport: phone ? { width: 390, height: 844 } : { width: 1280, height: 880 }, isMobile: phone, hasTouch: phone });

  for (const [name, type, bytes] of [
    // macOS puts a narrow no-break space before AM/PM in screenshot names.
    ["Screenshot 2026-12-31 at 1.20.05\u202fPM.png", "image/png", png],
    ["Prüfung Straße.png", "image/png", png],
    ["IMG_0001.heic", "", heic],
  ] as const) test(`new task keeps the original picture: ${name}`, async ({ page, request }) => {
    const f = await setup(request);
    try {
      await page.goto(f.route);
      await page.getByRole("button", { name: "New task", exact: true }).first().click();
      const dialog = page.getByRole("dialog", { name: "New task" });
      const editor = dialog.getByRole("textbox", { name: "editable markdown", exact: true });
      await expect(editor).toBeEditable();
      // Build the File in the browser so the automation driver cannot infer a MIME type.
      await dialog.locator('input[type="file"]').evaluate((el: HTMLInputElement, file) => {
        const picked = new DataTransfer();
        picked.items.add(new File([Uint8Array.from(atob(file.bytes), c => c.charCodeAt(0))], file.name, { type: file.type }));
        el.files = picked.files;
        el.dispatchEvent(new Event("change", { bubbles: true }));
      }, { bytes, name, type });
      await expect(dialog.getByLabel(`Remove ${name}`, { exact: true })).toBeVisible();
      await editor.fill("Look at the picture");
      await editor.press("Enter");
      await expect(dialog).toHaveCount(0);
      const tasks = () => request.get(`/api/companies/${f.company.id}/issues`).then(json)
        .then(items => items.filter((item: { description: string }) => item.description?.startsWith("Look at the picture")));
      await expect.poll(tasks).toHaveLength(1);
      const id = (await tasks())[0].id;
      const attachments = () => request.get(`/api/issues/${id}/attachments`).then(json);
      await expect.poll(attachments).toEqual([
        expect.objectContaining({ originalFilename: name, contentType: type || "image/heic" }),
      ]);
      const content = await request.get((await attachments())[0].contentPath);
      expect(content.ok()).toBe(true);
      expect(await content.body()).toEqual(Buffer.from(bytes, "base64"));
    } finally {
      await f.restore();
    }
  });
});
