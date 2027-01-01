// Turns units into the tool's tests, each in a browser of its own. Each thing the person does is a step, so a red names flow, role,
// window size and step.
import { test } from '@e2e-dev/web';
import { OPEN, OTHER } from './names.ts';
import { atRest, watch } from './rest.ts';
import type { Flow, Made, Product, Stage, Unit } from './types.ts';

// As a press on a link does: the page stays, only the address changes.
const press = `(to) => { history.pushState({}, '', to); return dispatchEvent(new PopStateEvent('popstate', { state: {} })); }`;

export function register<W, X>(product: Product<W, X>, flows: Map<string, Flow<X>>, made: Made<W>, units: Unit[],
  measure?: (id: string) => Promise<() => Promise<void>>) {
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
    const step = async (what: string, act: () => Promise<unknown>) => {
      n += 1;
      await test.step(`${n} ${what}`, async () => {
        await act();
        if (!here) throw new Error('this step is on no page: the flow has not gone anywhere yet');
        await until(atRest, product.rest);
        await app.screenshot(`${n} ${what}`);
        if (product.other) { await browser.evaluate(product.other); await app.screenshot(`${n} ${what}, ${OTHER}`); await browser.evaluate(product.other); }
      });
    };
    const kit: Stage = { app, screen, browser, role: unit.role, size: unit.size, person: unit.person, go, step };
    // Open a blank page before starting coverage so the first navigation counts, too.
    if (measure) await browser.goto('about:blank');
    const finish = await measure?.(unit.id);
    await does(product.stage(made, world, kit));
    await finish?.();
    if (!n) throw new Error('this flow has no step');
  });
}
