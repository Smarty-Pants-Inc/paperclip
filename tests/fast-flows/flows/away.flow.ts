// Lose a page's download, not the browser's copy of the app. No substitute responses.
import { expect } from 'e2e';
import { button, visible, type PaperclipFlow, type Steps } from '../product.ts';

const NAME = { add: /Add Goal|New Goal/, reload: 'Reload page', back: 'We’ll be right back' };
const page = '**/assets/Goals-*.js', health = '**/api/health';
const away: Steps = async (x) => {
  await x.browser.clock.install();
  await x.go('/dashboard');
  let reloads = 0;
  await x.browser.route(`**/${x.prefix}/goals`, r => { reloads++; return r.fallback(); });
  await x.browser.route(page, r => r.abort());
  await x.browser.route(health, r => r.abort());
  const checked = x.browser.waitForRequest(health);
  await x.go('/goals');
  await x.step('a brief interruption, then a notice', async () => {
    await checked;
    await expect(x.main).not.toContainText(NAME.back);
    await x.see(NAME.back);
    await x.see('This page opens again by itself. You don’t need to reload it.');
    await x.see('Your messages are saved, and so is the one you were typing.');
  });
  await x.step('still here after two minutes', async () => {
    await x.browser.clock.fastForward(120_000);
    await x.see('This is taking longer than usual. We keep trying, and this page opens as soon as we’re back.');
    await expect(button(x.main, NAME.reload)).toHaveCount(0);
  });
  await x.step('it reopens by itself', async () => {
    await x.browser.unroute(page);
    await x.browser.unroute(health);
    await x.see('No goals yet.');
    expect(reloads).toBe(1);
    expect(await x.mine(`/api/companies/${x.company.id}/goals`)).toEqual([]);
  });
};
const outside: Steps = async (x) => {
  const chunk = '**/assets/Auth-*.js';
  await x.browser.clock.install();
  await x.browser.route(chunk, r => r.abort());
  await x.browser.route(health, r => r.abort());
  await x.out('/auth', 'nobody');
  await x.step('the whole page waits for the server', async () => {
    await expect(x.screen.getByText(NAME.back, visible)).toBeVisible();
    await expect(x.screen.getByText(/Your messages are saved/, visible)).toBeVisible();
    await x.browser.clock.fastForward(120_000);
    await expect(x.screen.getByText(/taking longer than usual/, visible)).toBeVisible();
  });
  await x.step('when the server answers but the download still fails', async () => {
    await x.browser.unroute(health);
    await expect(x.screen.getByText('Paperclip hit an error', visible)).toBeVisible();
    await expect(button(x.screen, NAME.reload)).toBeVisible();
  });
  await x.step('the sign-in page can be opened again', async () => {
    await x.browser.unroute(chunk);
    await button(x.screen, NAME.reload).click();
    await expect(x.screen.getByLabel('Email')).toBeVisible();
    expect(await x.browser.evaluate(async () => (await fetch('/api/auth/get-session')).status)).toBe(401);
  });
};
const closed: Steps = async (x) => {
  await x.browser.clock.install();
  await x.go('/goals');
  let reloads = 0;
  await x.browser.route(`**/${x.prefix}/goals`, r => { reloads++; return r.fallback(); });
  const add = button(x.main, NAME.add).first();
  const dialog = '**/assets/NewGoalDialog-*.js';
  await x.browser.route(dialog, r => r.abort());
  let probes = 0;
  await x.browser.route(health, r => { probes++; return r.abort(); });
  await x.step('the new goal window cannot open', async () => {
    await Promise.all([x.browser.waitForRequest(health), add.click()]);
    await expect(x.screen.getByText(/Loading new goal/, visible)).toBeVisible();
  });
  await x.step('close it while it is checking for the server', async () => {
    // The first request may just be a preload. Wait for the open window's own check.
    await x.browser.waitForRequest(health);
    await x.browser.keyboard.press('Escape');
    await expect(x.screen.getByRole('dialog')).toHaveCount(0);
  });
  const before = probes;
  await x.step('closing it cancels the reload', async () => {
    await x.browser.clock.fastForward(300_000);
    await x.see('No goals yet.');
  });
  expect(probes).toBe(before);
  await x.browser.unroute(health);
  await x.step('the server is back, still on the same page', async () => {
    await x.browser.clock.fastForward(300_000);
    await expect(add).toBeVisible();
    expect(await x.mine(`/api/companies/${x.company.id}/goals`)).toEqual([]);
  });
  expect(reloads).toBe(0);
};

const stillMissing: Steps = async (x) => {
  await x.go('/dashboard');
  let reloads = 0;
  await x.browser.route(`**/${x.prefix}/goals`, r => { reloads++; return r.fallback(); });
  await x.browser.route(page, r => r.abort());
  await x.go('/goals');
  await x.step('three automatic reloads, then a way to reload by hand', async () => {
    await x.see('This page hit an error');
    await expect(button(x.main, NAME.reload)).toBeVisible();
    expect(reloads).toBe(3);
  });
  await x.step('the download works now', async () => {
    await x.browser.unroute(page);
    await button(x.main, NAME.reload).click();
    await x.see('No goals yet.');
    expect(reloads).toBe(4);
    expect(await x.mine(`/api/companies/${x.company.id}/goals`)).toEqual([]);
  });
};

export default [
  { name: 'server away: whole page', covers: ['components/AppErrorBoundary.tsx', 'components/ServerAwayNotice.tsx'], roles: { owner: outside } },
  { name: 'server away: repeated missing page', covers: ['components/RouteErrorBoundary.tsx', 'lib/chunk-load-recovery.ts'], roles: { owner: stillMissing } },
  { name: 'server away: wait with the menu', covers: ['components/RouteErrorBoundary.tsx', 'components/ServerAwayNotice.tsx'], roles: { owner: away } },
  { name: 'server away: close a window', covers: ['components/DeferredOverlay.tsx'], roles: { owner: closed } },
] satisfies PaperclipFlow[];
