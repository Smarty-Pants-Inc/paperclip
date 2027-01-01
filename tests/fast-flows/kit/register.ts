// Turns units into the tool's tests, each in a browser of its own. Each thing the person does is a step, so a red names flow, role,
// window size and step.
import { test } from '@e2e-dev/web';
import { OPEN, OTHER } from './names.ts';
import { anew, atRest, images, still, watch } from './rest.ts';
import type { Flow, Made, Product, Stage, Unit } from './types.ts';

// As a press on a link does: the page stays, only the address changes.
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
        if (enabled) await browser.addInitScript(() => {
          const fail = () => { (window as any).__pageFault = true; };
          window.addEventListener('error', fail);
          window.addEventListener('unhandledrejection', fail);
        });
        await browser.goto(made.base + path);
        if (!as) await arrive(path);
      });
      here = true;
    };
    const enabled = !!process.env.ACTION_SAMPLE && !unit.id.endsWith(' | warm');
    let action = 0, mask: string | undefined;
    const capture = async (label: string) => {
      if (!here) throw new Error('this step is on no page: the flow has not gone anywhere yet');
      await browser.mouse.move(0, 0);
      if (enabled) {
        const wrong = await browser.evaluate(atRest, { ...product.rest });
        if (wrong) throw new Error(wrong);
        const error = await browser.evaluate(() => {
          const visible = document.body.innerText;
          return /something went wrong|page not found|application error|unexpected error|failed to (load|fetch|save)|internal server error/i.test(visible)
            || [...document.querySelectorAll<HTMLElement>('[role=alert],[data-slot=alert][data-variant=destructive]')]
              .some(e => e.checkVisibility() && !!e.innerText.trim())
            || !!(window as any).__pageFault;
        });
        if (error) throw new Error('page error at ' + label);
      } else await until(atRest, product.rest);
      await browser.evaluate(still, { moving: product.moving, hidden: [product.passing, mask].filter(Boolean).join() });
      const seeded = enabled && process.env.ACTION_SAMPLE === 'changes';
      if (seeded) {
        const change = await browser.evaluate(() => {
          const w = window as any;
          const button = (text: string) => [...document.querySelectorAll('button')].find(b => b.innerText.trim() === text && b.checkVisibility());
          const item = button('Add subtask'), goal = button('Create goal'), submit = button('Submit answers');
          if (item) {
            const walker = document.createTreeWalker(item, NodeFilter.SHOW_TEXT);
            for (let n = walker.nextNode(); n; n = walker.nextNode()) if (n.textContent?.includes('subtask')) {
              const text = n.textContent;
              w.__restore = () => { n!.textContent = text; };
              n.textContent = text.replace('subtask', 'note'); return 'word';
            }
          }
          if (goal && !goal.disabled) {
            const css = goal.style.cssText;
            w.__restore = () => { goal.style.cssText = css; };
            goal.style.setProperty('translate', '-18px 0', 'important'); return 'move';
          }
          if (submit && document.querySelector('[role=radio][aria-checked=true],input[type=radio]:checked')) {
            const css = submit.style.cssText;
            w.__restore = () => { submit.style.cssText = css; };
            submit.style.setProperty('background-color', '#e11982', 'important'); return 'colour';
          }
          return '';
        });
        if (change) console.log('seed', unit.id, label, change);
      }
      await browser.evaluate(anew);
      await app.screenshot(label);
      if (product.other) {
        await browser.evaluate(product.other);
        const wrong = await browser.evaluate(images);
        if (wrong) throw new Error(wrong);
        await app.screenshot(label + ', ' + OTHER);
        await browser.evaluate(product.other);
      }
      if (seeded) await browser.evaluate(() => { const w = window as any; w.__restore?.(); delete w.__restore; return null; });
      await browser.evaluate(still);
    };
    const after = async (verb: string) => {
      const label = '0 action ' + (++action) + ' ' + verb;
      await test.step(label, () => capture(label));
    };
    const step = async (what: string, act: () => Promise<unknown>, chance?: string) => {
      const label = (++n) + ' ' + what;
      mask = chance;
      await test.step(label, async () => { await act(); await capture(label); });
      mask = undefined;
    };
    const kit: Stage = { app, screen, browser, role: unit.role, size: unit.size, person: unit.person, go, step };
    if (enabled) {
      // The pinned engine sends all locator actions through this per-attempt recorder.
      // Keep locator identity intact for expect(), filters, and composed locators.
      const steps = (screen as any).context.steps, run = steps.run.bind(steps);
      steps.run = async (kind: string, api: string, ...args: any[]) => {
        const value = await run(kind, api, ...args);
        if (/^locator\.(click|dblclick|tap|check|uncheck|fill|clear|press|type|selectOption|setInputFiles|hover)$/.test(api)) await after(api);
        return value;
      };
      const observe = (obj: any, names: string[]) => {
        const wrapped = Object.create(obj);
        for (const name of names) Object.defineProperty(wrapped, name, { value: async (...a: any[]) => {
          const result = await obj[name](...a);
          await after(name);
          return result;
        } });
        return wrapped;
      };
      kit.browser = observe(browser, ['reload', 'back', 'forward', 'goto']);
      Object.defineProperty(kit.browser, 'keyboard', { value: observe(browser.keyboard, ['press', 'type', 'insertText']) });
      kit.go = async (...args) => { await go(...args); await after('go'); };
    }
    await does(product.stage(made, world, kit));
    if (!n) throw new Error('this flow has no step');
  });
}
