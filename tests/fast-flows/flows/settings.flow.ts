// The settings.
import { expect } from 'e2e';
import { button, opens, readsWhy, visible, type PaperclipFlow, type Steps, type X } from '../product.ts';

const NAME = {
  save: 'Save changes', approval: 'Require approval for new hires', menu: 'Settings', first: 'General',
  pages: [['Profile', /profile/, /profile/i], ['Members', /members/, /member/i], ['Secrets', /secrets/, /secret/i], ['Environments', /environments/, /environment/i], ['Access', /access/, /access/i], ['Export', /export/, /export/i], ['Import', /import/, /import/i], ['Experimental', /experimental/, /experimental/i], ['System plugins', /plugins/, /plugin/i], ['Adapters', /adapters/, /adapter/i]] as [string, RegExp, RegExp][],
};
const company = (x: X) => x.stored(`/api/companies/${x.company.id}`);
const save = (x: X) => button(x.main, NAME.save).first();
const nameField = (x: X) => x.main.getByRole('textbox', visible).first();

const rename: Steps = async (x) => {
  const to = `${x.company.name} Ltd`;
  await x.go('/company/settings');
  await x.step('old', () => expect(nameField(x)).toHaveValue(x.company.name));
  await x.step('typed', async () => { await nameField(x).fill(to); await expect(save(x)).toBeEnabled(); });
  await x.step('saved', async () => { await save(x).click(); await expect.poll(async () => (await company(x)).name).toBe(to); await expect(nameField(x)).toHaveValue(to); });
};
const renameRefused: Steps = async (x) => {
  await x.go('/company/settings');
  await x.step('old', () => expect(nameField(x)).toHaveValue(x.company.name));
  await x.step('refused, and says why', async () => { await nameField(x).fill(`${x.company.name} Ltd`); await save(x).click(); await readsWhy(x); expect((await company(x)).name).toBe(x.company.name); });
};

const approval = (x: X) => x.main.getByRole('switch', { name: NAME.approval });
const approvalOn: Steps = async (x) => {
  await x.go('/company/settings');
  await x.step('off', () => expect(approval(x)).not.toBeChecked());
  // the switch saves itself
  await x.step('on', async () => { await approval(x).click(); await expect(approval(x)).toBeChecked(); await expect.poll(async () => (await company(x)).requireBoardApprovalForNewAgents).toBe(true); });
  await x.step('still on after a reload', async () => { await x.browser.reload(); await expect(approval(x)).toBeChecked(); });
};
const approvalRefused: Steps = async (x) => {
  await x.go('/company/settings');
  await x.step('off', () => expect(approval(x)).not.toBeChecked());
  await x.step('refused, says why, and still off', async () => {
    const [answer] = await Promise.all([x.browser.waitForResponse({ method: 'PATCH', url: `**/companies/${x.company.id}` }), approval(x).click()]);
    expect(answer.status).toBe(403); await readsWhy(x); expect((await company(x)).requireBoardApprovalForNewAgents).toBe(false); await expect(approval(x)).not.toBeChecked();
  });
  await x.step('off after a reload, too', async () => { await x.browser.reload(); await expect(approval(x)).not.toBeChecked(); });
};

// A long walk: every page by its link. "Access" lists all people and companies of the server, those of other flows, too.
const EVERYBODY = 'main .grid';
const walk: Steps = async (x) => {
  const menu = x.screen.getByRole('navigation', { name: NAME.menu });
  await x.go('/company/settings');
  await x.step(NAME.first, () => expect(x.main.getByRole('heading', { name: NAME.first }).first()).toBeVisible());
  for (const [name, url, words] of NAME.pages) await x.step(name, async () => {
    await menu.getByRole('link', { name, exact: true }).first().click(); await x.browser.waitForURL(url);
    await expect(x.main).toContainText(words); await expect(x.main).not.toContainText(/something went wrong|page not found/i);
  }, name === 'Access' ? EVERYBODY : undefined);
};

export default [
  { name: 'settings: rename the company', covers: ['pages/CompanySettings.tsx'], roles: { owner: rename, operator: rename, viewer: renameRefused } },
  { name: 'settings: approval for new hires', covers: ['pages/CompanySettings.tsx'], roles: { owner: approvalOn, operator: approvalOn, viewer: approvalRefused } },
  opens('page: settings: members', '/company/settings/members', /member/i, ['pages/CompanyAccess.tsx']),
  opens('page: settings: secrets', '/company/settings/secrets', /secret/i, ['pages/Secrets.tsx']),
  opens('page: settings: environments', '/company/settings/environments', /environment/i, ['pages/CompanyEnvironments.tsx']),
  { name: 'walk: the settings', covers: ['components/CompanySettingsSidebar.tsx', 'pages/CompanySettings.tsx', 'pages/ProfileSettings.tsx', 'pages/CompanyAccess.tsx', 'pages/Secrets.tsx', 'pages/CompanyEnvironments.tsx', 'pages/InstanceAccess.tsx', 'pages/CompanyExport.tsx', 'pages/CompanyImport.tsx', 'pages/InstanceExperimentalSettings.tsx', 'pages/PluginManager.tsx', 'pages/AdapterManager.tsx'], sizes: ['computer'], warms: true, roles: { administrator: walk } },
] satisfies PaperclipFlow[];
