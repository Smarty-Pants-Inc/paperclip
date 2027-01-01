// The pages that a plug-in brings along, and its settings. The two plug-ins are made up and lie in plugins/.
import { expect } from 'e2e';
import { PLUGINS, button, pluginId, visible, type Make, type PaperclipFlow, type Steps, type X } from '../product.ts';

const NAME = {
  page: '200 leaflets counted', rules: 'How to count leaflets', entry: 'Leaflet rules', menu: 'Settings', noPage: 'Page not found',
  printer: 'Printer', copies: 'Copies', save: 'Save Configuration', saved: 'Configuration saved.', required: 'This field is required', mayNot: 'Instance admin access required', nothing: 'This plugin does not require any settings.',
  status: 'Status', running: 'running', runs: 'Recent Job Runs', job: 'count',
};
const title = (x: X, name: string) => expect(x.main.getByRole('heading', { name, exact: true })).toBeVisible();

// ---- its pages
const itsPage: Steps = async (x) => {
  await x.go('/leaflet-counter');
  await x.step('its content', async () => { await title(x, NAME.page); await x.see(`Counted for ${x.prefix}`); });
  await x.go(`/plugins/${x.extra.id}`);
  await x.step('the same by its number', async () => { await title(x, NAME.page); await x.see(`Counted for ${x.prefix}`); });
};
const itsRules: Steps = async (x) => {
  await x.go(x.size === 'phone' ? '/company/settings/leaflet-counter' : '/company/settings');
  if (x.size !== 'phone') { await expect(x.main.getByRole('heading').first()).toBeVisible(); await x.screen.getByRole('navigation', { name: NAME.menu }).getByRole('link', { name: NAME.entry, exact: true }).click(); await x.browser.waitForURL(/\/company\/settings\/leaflet-counter/); }
  await x.step('its content', async () => { await title(x, NAME.rules); await x.see(`The rules of ${x.prefix}`); });
};
const noRules: Steps = async (x) => {
  await x.go('/company/settings/leaflets-of-2020');
  await x.step('no such page', () => title(x, NAME.noPage));
};

// ---- its settings
const settings = async (x: X) => { await x.go(`/company/settings/instance/plugins/${x.extra.id}`); };
const printer = (x: X) => x.main.getByRole('textbox', { name: NAME.printer });
const stored = async (x: X) => (await x.stored(`/api/plugins/${x.extra.id}/config?companyId=${x.company.id}`))?.configJson ?? null;
const change: Steps = async (x) => {
  await settings(x);
  await x.step('empty', () => expect(printer(x)).toHaveValue(''));
  await x.step('saved', async () => { await printer(x).fill('The old press'); await x.main.getByRole('spinbutton', { name: NAME.copies }).fill('300'); await button(x.main, NAME.save).click(); await x.see(NAME.saved); });
  expect(await stored(x)).toEqual({ printer: 'The old press', copies: 300 });
  await x.step('still so after a reload', async () => { await x.browser.reload(); await expect(printer(x)).toHaveValue('The old press'); await expect(x.main.getByRole('spinbutton', { name: NAME.copies })).toHaveValue('300'); });
};
const required: Steps = async (x) => {
  await settings(x);
  await x.step('says what is missing', async () => { await x.main.getByRole('spinbutton', { name: NAME.copies }).fill('300'); await button(x.main, NAME.save).click(); await x.see(NAME.required); await expect(x.main.getByText(NAME.saved)).toHaveCount(0); });
  expect(await stored(x)).toBe(null);
};
const refused: Steps = async (x) => {
  await settings(x);
  await x.step('refused, and says why', async () => { await printer(x).fill('My press'); await button(x.main, NAME.save).click(); await x.see(NAME.mayNot); await expect(x.main.getByText(NAME.saved)).toHaveCount(0); });
  expect(await stored(x)).toBe(null);
};
const status: Steps = async (x) => {
  await settings(x);
  await x.step('its state and its last job', async () => {
    await x.main.getByRole('tab', { name: NAME.status }).click(); await x.see(NAME.running);
    await expect(x.main.getByRole('heading', { name: NAME.runs })).toBeVisible(); await expect(x.main.getByText(NAME.job, { exact: true, ...visible }).first()).toBeVisible();
  });
};
const nothing: Steps = async (x) => {
  await settings(x);
  await x.step('nothing to set', async () => { await x.see(NAME.nothing); await expect(button(x.main, NAME.save)).toHaveCount(0); });
};

const leaflets = async ({ admin }: Make) => ({ id: await pluginId(admin, PLUGINS.leaflets) });
// one run of the job is enough for all, and the server refuses a second one at the same time
let run: Promise<{ id: string }> | undefined;
const counted = (m: Make) => run ??= count(m);
const count = async (m: Make) => {
  const { id } = await leaflets(m), [job] = await m.admin.get(`/api/plugins/${id}/jobs`), { runId } = await m.admin.post(`/api/plugins/${id}/jobs/${job.id}/trigger`);
  const done = async () => (await m.admin.get(`/api/plugins/${id}/jobs/${job.id}/runs`)).find((r: any) => r.id === runId)?.status === 'succeeded';
  for (const t0 = Date.now(); !await done(); await new Promise((go) => setTimeout(go, 100))) if (Date.now() - t0 > 60_000) throw new Error('the job of the plug-in does not come to an end');
  return { id };
};
const COVERS = ['pages/PluginSettings.tsx'], sizes = ['computer'];
export default [
  { name: "plug-in: its page", covers: ['pages/PluginPage.tsx'], roles: { owner: itsPage, operator: itsPage, viewer: itsPage }, prepare: leaflets },
  { name: "plug-in: its page in the settings", covers: ['pages/CompanySettingsPluginPage.tsx'], roles: { owner: itsRules, operator: itsRules } },
  { name: "plug-in: a page in the settings that none has", covers: ['pages/CompanySettingsPluginPage.tsx', 'pages/NotFound.tsx'], roles: { owner: noRules } },
  { name: 'plug-in: change its settings', covers: COVERS, sizes, roles: { administrator: change, owner: refused, operator: refused, viewer: refused }, prepare: leaflets },
  { name: 'plug-in: a required setting is empty', covers: COVERS, sizes, roles: { administrator: required }, prepare: leaflets },
  { name: 'plug-in: whether it runs', covers: COVERS, sizes, roles: { administrator: status }, prepare: counted },
  { name: 'plug-in: nothing to set', covers: COVERS, sizes, roles: { administrator: nothing }, prepare: async ({ admin }: Make) => ({ id: await pluginId(admin, PLUGINS.plain) }) },
] satisfies PaperclipFlow[];
