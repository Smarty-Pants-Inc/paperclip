// This case uses a stand-in, not the real plug-in. It shows that the page gives a plug-in the place at the top left, that its
// menu lists organizations on other servers, and that a click goes there. It does not show that the real plug-in works, or that
// a person's list of organizations is right.
import fs from "node:fs";
import path from "node:path";
import { expect, test, type Page } from "@playwright/test";
import { json, setup } from "./agent-chat.shared";

test.setTimeout(150_000);

// Installing the menu changes every page of the instance, so this file runs in the serial project.
const ELSEWHERE = [
  { name: "Harbor Bakery", url: "https://harbor.example.test/" },
  { name: "Night Ferry", url: "https://ferry.example.test/" },
];

/** A plug-in as an operator installs it from a folder: a manifest, a worker that only answers the host, and the menu. */
function writePlugin(folder: string) {
  const write = (name: string, text: string) => {
    fs.mkdirSync(path.dirname(path.join(folder, name)), { recursive: true });
    fs.writeFileSync(path.join(folder, name), text);
  };
  write("package.json", JSON.stringify({ name: "organization-menu-stand-in", version: "1.0.0", type: "module",
    paperclipPlugin: { manifest: "./dist/manifest.js", worker: "./dist/worker.js", ui: "./dist/ui/" } }));
  write("dist/manifest.js", `export default ${JSON.stringify({
    id: "example.organization-menu", apiVersion: 1, version: "1.0.0", displayName: "Organization menu", author: "Example",
    description: "Lists organizations on other servers.", categories: ["ui"], capabilities: ["ui.sidebar.register"],
    entrypoints: { worker: "./dist/worker.js", ui: "./dist/ui" },
    ui: { slots: [{ type: "organizationSwitcher", id: "organizations", displayName: "Organizations", exportName: "Menu" }] },
  })};`);
  write("dist/worker.js", `import { createInterface } from "node:readline";
    createInterface({ input: process.stdin }).on("line", line => {
      const { id, method } = JSON.parse(line);
      if (id === undefined) return;
      const result = method === "initialize" ? { ok: true, supportedMethods: [] } : method === "health" ? { status: "ok" } : null;
      process.stdout.write(JSON.stringify({ jsonrpc: "2.0", id, result }) + "\\n", () => { if (method === "shutdown") process.exit(0); });
    });`);
  write("dist/ui/index.js", `import { createElement as h } from "react";
    export function Menu({ organizationSwitcher: host }) {
      const here = host.currentCompany?.name ?? "";
      return h("div", null,
        h("button", { type: "button", "aria-label": "Open " + here + " organization switcher", onClick: () => host.onOpenChange(!host.open) },
          host.renderIcon(here, host.currentCompany?.logoUrl ?? null, false), here),
        host.open && h("ul", { "aria-label": "Organizations", style: { position: "fixed", top: 56, left: 12, zIndex: 100, background: "white" } }, h("li", { key: "here" }, here),
          ${JSON.stringify(ELSEWHERE)}.map(o => h("li", { key: o.url }, h("a", { href: o.url, onClick: event => {
            event.preventDefault();
            host.onNavigate();
            location.assign(o.url);
          } }, o.name)))));
    }`);
}

for (const [size, viewport] of [["desktop", { width: 1280, height: 800 }], ["phone", { width: 393, height: 852 }]] as const) {
  test(`the menu at the top left lists the person's organizations on other servers, with a stand-in plug-in (${size})`, async ({ page, browser, request }, info) => {
    await page.setViewportSize(viewport);
    const f = await setup(request);
    let plugin: string | undefined;
    const openMenu = async (tab: Page) => {
      const menu = tab.getByRole("button", { name: `Open ${f.company.name} organization switcher` }).first();
      if (size === "phone" && !await menu.isVisible()) await tab.getByRole("button", { name: "Open sidebar" }).first().click();
      await menu.click({ timeout: 30_000 });
    };
    try {
      const folder = info.outputPath("organization-menu");
      writePlugin(folder);
      await page.goto(`/${f.company.issuePrefix}/issues`);
      // What the person met: the menu knows only this server.
      await openMenu(page);
      await expect(page.getByRole("menuitem").filter({ hasText: f.company.name })).toBeVisible();
      for (const { name } of ELSEWHERE) await expect(page.getByText(name)).toHaveCount(0);

      plugin = (await json(await request.post("/api/plugins/install", { data: { packageName: folder, isLocalPath: true } }))).id;
      expect(plugin).toEqual(expect.any(String));
      // A browser that has not asked for the plug-ins yet: one that has keeps its answer for five minutes, over a reload too.
      const after = await browser.newPage({ viewport });
      await after.goto(new URL(`/${f.company.issuePrefix}/issues`, page.url()).href);
      await openMenu(after);
      const list = after.getByRole("list", { name: "Organizations" });
      await expect(list.getByRole("listitem")).toHaveText([f.company.name, ...ELSEWHERE.map(({ name }) => name)]);
      await after.screenshot({ path: info.outputPath("menu.png") });
      await after.route(ELSEWHERE[1]!.url, route => route.fulfill({ contentType: "text/html", body: "<h1>Night Ferry signs in here</h1>" }));
      await list.getByRole("link", { name: ELSEWHERE[1]!.name }).click();
      await expect(after).toHaveURL(ELSEWHERE[1]!.url);
      await after.close();
    } finally {
      try {
        if (plugin) {
          const removed = await json(await request.delete(`/api/plugins/${plugin}?purge=true`));
          expect(removed.id).toBe(plugin);
          expect((await request.get(`/api/plugins/${plugin}`)).status()).toBe(404);
        }
      } finally {
        await f.restore();
      }
    }
  });
}
