// Around every page: the menu on the computer, the bar on the phone, the search window.
import { expect } from 'e2e';
import { button, signIn, signedOut, visible, type Make, type PaperclipFlow, type Steps, type X } from '../product.ts';

const NAME = {
  menu: 'Workspace navigation', bar: 'Mobile navigation', openMenu: 'Open sidebar', more: 'More workspace pages', recents: 'Recents', hide: '[', foldSmarties: 'Collapse Smarties', unfoldSmarties: 'Expand Smarties',
  pin: (what: string) => `Pin ${what}`, unpin: (what: string) => `Unpin ${what}`, reorder: (what: string) => `Reorder pinned ${what}`,
  search: 'Global search', palette: 'Command Palette', searchAll: /^Search all for/, newTask: 'New task',
};
const COVERS = { menu: ['components/Layout.tsx', 'components/CoordinatorSidebar.tsx', 'components/SidebarNavItem.tsx'], phone: ['components/Layout.tsx', 'components/MobileBottomNav.tsx'], search: ['components/CommandPalette.tsx', 'components/DeferredCommandPalette.tsx'] };
const menu = (x: X) => x.screen.getByRole('navigation', { name: NAME.menu });
const bar = (x: X) => x.screen.getByRole('navigation', { name: NAME.bar });
const entry = (x: X, name: string) => menu(x).getByRole('link', { name: new RegExp(`^${name}`) }).first();
const marked = (x: X, where: string) => x.browser.evaluate((name: string) => [...document.querySelectorAll(`nav[aria-label="${name}"] [aria-current=page]`)].map((e) => (e.textContent ?? '').replace(/\d+$/, '').trim()), where);
const kept = async (x: X) => JSON.stringify(await x.mine(`/api/companies/${x.company.id}/sidebar-preferences/me`));

// ---- the menu
const pages: Steps = async (x) => {
  await x.go('/dashboard');
  await x.step('first', () => expect(entry(x, 'Tasks')).toBeVisible());
  for (const [name, url, shows] of [['Tasks', /\/issues/, x.task.title], ['Inbox', /\/decisions/, "You're caught up."], ['Plugins', /\/apps/, /plugin/i]] as [string, RegExp, string | RegExp][])
    await x.step(name, async () => { await entry(x, name).click(); await x.browser.waitForURL(url); await x.see(shows); await expect.poll(() => marked(x, NAME.menu)).toEqual([name]); });
};
const pinTask: Steps = async (x) => {
  const pinned = () => x.browser.evaluate((name: string) => [...document.querySelectorAll(`nav[aria-label="${name}"] button[aria-label^="Reorder pinned"]`)].map((b) => b.getAttribute('aria-label')!.slice('Reorder pinned '.length)), NAME.menu);
  await x.go(`/issues/${x.task.identifier}`);
  await x.step('under Recents', () => expect(x.screen.getByRole('region', { name: NAME.recents }).getByRole('link', { name: new RegExp(x.task.title) })).toBeVisible());
  await x.step('pinned', async () => { await menu(x).getByRole('link', { name: new RegExp(x.task.title) }).hover(); await menu(x).getByRole('button', { name: NAME.pin(x.task.title) }).click(); await expect.poll(async () => (await pinned()).at(-1)).toBe(x.task.title); await expect.poll(async () => (await kept(x)).includes(x.task.id)).toBe(true); });
  await x.step('moved up with the keys', async () => {
    const before = await pinned(), handle = menu(x).getByRole('button', { name: NAME.reorder(x.task.title) });
    // the page says each step aloud; the next key comes after that, as from a person who listens
    const said = () => x.browser.evaluate(() => {
      const words = [...document.querySelectorAll('[id^=DndLiveRegion]')].map((e) => e.textContent).join(' '), over = /item (\S+) was moved over droppable area (\S+)\./.exec(words);
      return /dropped/.test(words) ? 'dropped' : !over ? words : over[1] === over[2] ? 'over its own place' : 'over another place';
    });
    await handle.focus(); await handle.press('Space'); await expect.poll(said).toBe('over its own place');
    // it listens for the next key only from a timer that the first one has started; a timer started now comes after that one
    await x.browser.evaluate(() => new Promise<null>((go) => setTimeout(() => go(null))));
    await handle.press('ArrowUp'); await expect.poll(said).toBe('over another place');
    await handle.press('Space'); await expect.poll(said).toBe('dropped');
    await expect.poll(async () => (await pinned()).indexOf(x.task.title)).toBe(before.length - 2);
  });
  await x.step('the same after a reload', async () => { await x.browser.reload(); await expect.poll(async () => { const p = await pinned(); return p.length - p.indexOf(x.task.title); }).toBe(2); });
};
const intoMore: Steps = async (x) => {
  const inMore = (name: string) => x.screen.getByRole('dialog', { name: NAME.more }).getByRole('button', { name });
  await x.go('/dashboard');
  await x.step('pinned', () => expect(entry(x, 'Plugins')).toBeVisible());
  await x.step('taken off', async () => { await entry(x, 'Plugins').hover(); await menu(x).getByRole('button', { name: NAME.unpin('Plugins') }).click(); await expect(entry(x, 'Plugins')).toHaveCount(0); await expect.poll(async () => (await kept(x)).includes('/apps')).toBe(false); });
  await x.step('More holds it', async () => { await menu(x).getByRole('button', { name: NAME.more }).click(); await expect(inMore(NAME.pin('Plugins'))).toBeVisible(); });
  await x.step('pinned again', async () => { await x.screen.getByRole('dialog', { name: NAME.more }).getByRole('link', { name: 'Plugins' }).hover(); await inMore(NAME.pin('Plugins')).click(); await x.browser.keyboard.press('Escape'); await expect(entry(x, 'Plugins')).toBeVisible(); await expect.poll(async () => (await kept(x)).includes('/apps')).toBe(true); });
};
const hide: Steps = async (x) => {
  const width = async () => (await x.main.boundingBox())!.width;
  await x.go('/issues?view=all');
  await x.step('shown', async () => { await x.see(x.task.title); expect(await width()).toBeLessThan(1100); });
  await x.step('hidden, the page is wider', async () => { await x.browser.keyboard.press(NAME.hide); await expect.poll(width).toBeGreaterThan(1200); });
  await x.step('the search window still opens', async () => { await x.browser.keyboard.press('Control+k'); await expect(x.screen.getByRole('dialog', { name: NAME.palette })).toBeVisible(); await x.browser.keyboard.press('Escape'); });
  await x.step('shown again', async () => { await x.browser.keyboard.press(NAME.hide); await expect.poll(width).toBeLessThan(1100); await expect(entry(x, 'Tasks')).toBeVisible(); });
};
// one's own agent opens its chat; somebody else's says that one can only read
const smarties: Steps = async (x) => {
  const own = x.role === 'owner', agent = own ? menu(x).getByRole('link', { name: x.agent.name }) : menu(x).getByRole('button', { name: new RegExp(`^${x.agent.name}.*read only`) });
  await x.go('/dashboard');
  await x.step('unfolded', () => expect(agent).toBeVisible());
  await x.step('folded', async () => { await button(menu(x), NAME.foldSmarties).click(); await expect(agent).toHaveCount(0); });
  await x.step('unfolded again', async () => { await button(menu(x), NAME.unfoldSmarties).click(); await expect(agent).toBeVisible(); });
  if (own) await x.step('its chat', async () => { await agent.click(); await x.browser.waitForURL(/\/chats\//); await x.see('No messages yet.'); });
  expect((await x.mine(`/api/companies/${x.company.id}/agents`)).map((a: any) => a.name)).toContain(x.agent.name);
};
const backToTheTask: Steps = async (x) => {
  await x.go(`/issues/${x.task.identifier}`);
  await x.step('signed in', () => x.see(x.task.title));
  await signedOut(x, `/${x.prefix}/issues/${x.other.identifier}`);
  await signIn(x);
  await x.step('the task of the link', async () => { await x.browser.waitForURL(new RegExp(`^https?://[^/]+/${x.prefix}/issues/${x.other.identifier}`)); await expect(x.main.getByRole('heading', { name: x.other.title })).toBeVisible(); });
  // the browser itself says who is signed in; `mine` would ask with the sign-in from before
  const who = await x.browser.evaluate(async () => {
    const { user } = await (await fetch('/api/auth/get-session', { cache: 'no-store' })).json();
    return { id: user?.id, email: user?.email };
  });
  expect(who).toEqual({ id: x.me.id, email: x.me.email });
};

// ---- the phone
const phoneBar: Steps = async (x) => {
  await x.go('/dashboard');
  await x.step('first', () => expect(bar(x)).toBeVisible());
  await x.step('Tasks', async () => { await bar(x).getByRole('link', { name: 'Tasks' }).click(); await x.browser.waitForURL(/\/issues/); await x.see(x.task.title); await expect.poll(() => marked(x, NAME.bar)).toEqual(['Tasks']); });
  await x.step('Inbox', async () => { await bar(x).getByRole('link', { name: /^Inbox/ }).click(); await x.browser.waitForURL(/\/decisions/); await x.see("You're caught up."); await expect.poll(() => marked(x, NAME.bar)).toEqual(['Inbox']); });
  await x.step('New task', async () => { await button(bar(x), NAME.newTask).click(); await expect(x.screen.getByRole('dialog', { name: NAME.newTask })).toBeVisible(); });
};
const phoneMenu: Steps = async (x) => {
  await x.go('/dashboard');
  await x.step('first', () => expect(bar(x)).toBeVisible());
  await x.step('the menu', async () => { await button(x.screen, NAME.openMenu).click(); await expect(entry(x, 'Tasks')).toBeVisible(); });
  await x.step('all other pages', async () => { await menu(x).getByRole('button', { name: NAME.more }).click(); await expect(x.screen.getByRole('dialog', { name: NAME.more }).getByRole('link', { name: 'Projects' })).toBeVisible(); });
  await x.step('one of them', async () => { await x.screen.getByRole('dialog', { name: NAME.more }).getByRole('link', { name: 'Projects' }).click(); await x.browser.waitForURL(/\/projects/); await x.see(x.project.name); await expect(x.screen.getByRole('dialog')).toHaveCount(0); });
};

// ---- the search window
const palette = (x: X) => x.screen.getByRole('dialog', { name: NAME.palette });
const type = (x: X, words: string) => palette(x).getByRole('combobox').fill(words);
const find: Steps = async (x) => {
  await x.go('/dashboard');
  await x.step('opened with the keys', async () => { await expect(x.main).toContainText(x.agent.name); await x.browser.keyboard.press('Control+k'); await expect(palette(x)).toBeVisible(); });
  await x.step('a task by a word', async () => { await type(x, 'printer'); await expect(palette(x).getByRole('option', { name: new RegExp(x.other.title) })).toBeVisible(); await expect(palette(x).getByRole('option', { name: new RegExp(x.task.title) })).toHaveCount(0); });
  await x.step('a project by a word', async () => { await type(x, 'onboarding'); await expect(palette(x).getByRole('option', { name: x.project.name })).toBeVisible(); });
  await x.step('nothing found', async () => { await type(x, 'zzz'); await expect(palette(x).getByRole('option')).toHaveCount(1); await expect(palette(x).getByRole('option', { name: NAME.searchAll })).toBeVisible(); });
  await x.step('closed', async () => { await x.browser.keyboard.press('Escape'); await expect(palette(x)).toHaveCount(0); });
};
const openFound: Steps = async (x) => {
  await x.go('/dashboard');
  await x.step('opened with the button', async () => { if (x.size === 'phone') await button(x.screen, NAME.openMenu).click(); await button(x.screen, NAME.search).click(); await expect(palette(x)).toBeVisible(); });
  await x.step('found and marked', async () => { await type(x, 'printer'); const task = palette(x).getByRole('option', { name: new RegExp(x.other.title) }); await expect(task).toBeVisible(); await x.browser.keyboard.press('ArrowDown'); await expect(palette(x).getByRole('option', { name: new RegExp(x.other.title), selected: true })).toBeVisible(); });
  await x.step('opened with Return', async () => { await x.browser.keyboard.press('Enter'); await x.browser.waitForURL(new RegExp(x.other.identifier)); await x.see(x.other.title); await expect(palette(x)).toHaveCount(0); });
  expect(await x.stored(`/api/issues/${x.other.id}/comments`)).toEqual([]);
};
const HIDDEN = 'Onboarding salaries';
const notFound: Steps = async (x) => {
  await x.go('/dashboard');
  // both projects have this word in their name: once the one is there, the other would be, too
  await x.step('by a word of both, only the public project', async () => {
    await expect(x.main).toContainText(x.agent.name); await x.browser.keyboard.press('Control+k'); await type(x, 'onboarding');
    await expect(palette(x).getByRole('option', { name: x.project.name })).toBeVisible(); await expect(palette(x).getByRole('option', { name: new RegExp(HIDDEN) })).toHaveCount(0);
  });
  for (const query of ['salaries', HIDDEN]) await x.step(`nothing for ${query}`, async () => {
    await type(x, query);
    await expect(palette(x).getByRole('option')).toHaveCount(1); await expect(palette(x).getByRole('option', { name: NAME.searchAll })).toBeVisible();
  });
  await x.step('closed', async () => { await x.browser.keyboard.press('Escape'); await expect(palette(x)).toHaveCount(0); });
  expect((await x.stored(`/api/projects/${x.extra.hidden.id}`)).name).toBe(HIDDEN);
  expect((await x.mine(`/api/companies/${x.company.id}/projects`)).map((p: any) => p.id)).toEqual([x.project.id]);
};

const all = (does: Steps) => ({ owner: does, operator: does, viewer: does }), computer = ['computer'], phone = ['phone'];
export default [
  { name: 'menu: each page opens and is marked', covers: COVERS.menu, sizes: computer, roles: all(pages) },
  { name: 'menu: pin a task and move it up', covers: [...COVERS.menu, 'components/SortablePinnedDnd.tsx', 'hooks/usePinnedNavigation.ts'], sizes: computer, roles: { owner: pinTask, operator: pinTask } },
  { name: 'menu: take a page off and put it back', covers: [...COVERS.menu, 'components/NavigationPinButton.tsx', 'hooks/usePinnedNavigation.ts'], sizes: computer, roles: all(intoMore) },
  { name: 'menu: hide it and show it again', covers: COVERS.menu, sizes: computer, roles: all(hide) },
  { name: 'menu: fold and unfold the agents', covers: [...COVERS.menu, 'components/SidebarPrimaryAgents.tsx'], sizes: computer, roles: all(smarties) },
  { name: 'sign in: a link to a task leads to that task', covers: ['pages/Auth.tsx', 'components/CloudAccessGate.tsx'], roles: all(backToTheTask) },
  { name: "phone: the bar's pages", covers: COVERS.phone, sizes: phone, roles: all(phoneBar) },
  { name: 'phone: all other pages in the menu', covers: [...COVERS.phone, 'components/CoordinatorSidebar.tsx'], sizes: phone, roles: all(phoneMenu) },
  { name: 'search window: find by a word', covers: COVERS.search, roles: all(find) },
  { name: 'search window: open what is marked', covers: COVERS.search, roles: all(openFound) },
  { name: "search window: somebody else's private project", covers: COVERS.search, roles: { operator: notFound, viewer: notFound }, prepare: async ({ admin, world }: Make) => ({ hidden: await admin.post(`/api/companies/${world.company.id}/projects`, { name: HIDDEN, visibility: 'private' }) }) },
] satisfies PaperclipFlow[];
