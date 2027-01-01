// Turns units into the tool's tests, each in a browser of its own. Each thing the person does is a step, so a red names flow, role,
// window size and step.
import fs from 'node:fs';
import path from 'node:path';
import { test } from '@e2e-dev/web';
import { OPEN, OTHER } from './names.ts';
import { anew, atRest, images, mouse, still, watch } from './rest.ts';
import type { Flow, Made, Product, Stage, Unit } from './types.ts';

// As a press on a link does: the page stays, only the address changes.
// for the proof only: what of the three things stands in the window
const seen = () => {
  const main = document.querySelector('main'), on = (e: Element) => { const b = e.getBoundingClientRect(); return b.width > 0 && b.bottom > 0 && b.top < innerHeight && b.right > 0 && b.left < innerWidth && getComputedStyle(e).visibility === 'visible'; }, any = (sel: string, t?: RegExp) => [...(main?.querySelectorAll(sel) ?? [])].some((e) => on(e) && (!t || t.test((e.textContent ?? '').trim())));
  return { word: any('h2', /^Who (has|owns) it$/), button: any('button', /^New Task$/), colour: any('.empty-state-logo') };
};
const press = `(to) => { history.pushState({}, '', to); return dispatchEvent(new PopStateEvent('popstate', { state: {} })); }`;

export function register<W, X>(product: Product<W, X>, flows: Map<string, Flow<X>>, made: Made<W>, units: Unit[]) {
  for (const unit of units) test(unit.id, async ({ app, screen, browser }) => {
    const world = made.worlds[unit.id], does = flows.get(unit.flow)?.roles[unit.role];
    if (!world || !does) throw new Error(`nothing was made for "${unit.id}"`);
    let n = 0, here = false;
    const until = async (look: (arg: any) => Promise<string>, arg: any) => {
      const t0 = Date.now();
      for (let wrong = await browser.evaluate(look, arg); wrong; wrong = await browser.evaluate(look, arg)) if (Date.now() - t0 > 90_000) throw new Error(wrong);
    };
    const arrive = (path: string) => until(...product.arrived(world, path));
    const go = async (path: string, as?: 'nobody') => {
      // somebody whose sign-in is gone gets another page than the one asked for
      if (here && as) { await browser.clearCookies(); await browser.goto(made.base + path); return; }
      if (here) { await browser.evaluate(press, path); return arrive(path); }
      await test.step(OPEN, async () => {
        await browser.setViewport(product.sizes[unit.size]);
        if (!as) await browser.setCookies(made.people[unit.person].map((c) => ({ ...c, url: made.base })));
        await browser.addInitScript(watch);
        await browser.goto(made.base + path);
        if (!as) await arrive(path);
      });
      here = true;
    };
    const step = async (what: string, act: () => Promise<unknown>, chance?: string) => {
      n += 1;
      await test.step(`${n} ${what}`, async () => {
        await act();
        if (!here) throw new Error('this step is on no page: the flow has not gone anywhere yet');
        await until(atRest, product.rest);
        // what lies under the mouse has changed: a browser notices that by itself only a while later
        const at = await browser.evaluate(mouse);
        if (at) { await browser.mouse.move(at[0] + 1, at[1]); await browser.mouse.move(at[0], at[1]); await until(atRest, product.rest); }
        await browser.evaluate(still, { moving: product.moving, hidden: [product.passing, chance].filter(Boolean).join() });
        await browser.evaluate(anew);
        await app.screenshot(`${n} ${what}`);
        if (product.other) { await browser.evaluate(product.other); await until(images, null); await app.screenshot(`${n} ${what}, ${OTHER}`); await browser.evaluate(product.other); }
        const to = path.join(path.dirname(process.env.FLOWS_GIVEN!), 'pictures'); fs.mkdirSync(to, { recursive: true });
        fs.appendFileSync(path.join(to, `seen.${unit.letters}.txt`), JSON.stringify({ flow: unit.id, step: `${n} ${what}`, ...await browser.evaluate(seen) }) + '\n');
        await browser.evaluate(still);
      });
    };
    const kit: Stage = { app, screen, browser, role: unit.role, size: unit.size, person: unit.person, go, step };
    await does(product.stage(made, world, kit));
    if (!n) throw new Error('this flow has no step');
  });
}
