// Pages that have no flow of their own yet: they open and show what they are for. And addresses that lead nowhere.
import { expect } from 'e2e';
import { opens, type PaperclipFlow, type Steps, type X } from '../product.ts';

const NAME = { noPage: 'Page not found', noCompany: 'Organization not found', home: 'Go home', noClaim: /Instance ownership claim not found/, claim: 'Claim ownership', permissions: 'Advanced permissions unavailable', members: /members/i, invites: /invites/i };
const title = (x: X, name: string) => expect(x.screen.getByRole('heading', { name, exact: true })).toBeVisible();

// ---- addresses that lead nowhere
const wrongAddress: Steps = async (x) => {
  await x.go('/leaflets/2020');
  await x.step('no such page', async () => { await title(x, NAME.noPage); await x.see(`/${x.prefix}/leaflets/2020`); });
  await x.step('home', async () => { await x.main.getByRole('link', { name: NAME.home }).click(); await x.browser.waitForURL(new RegExp(`/${x.prefix}/`)); await expect(x.screen.getByRole('heading', { name: NAME.noPage })).toHaveCount(0); });
};
const wrongCompany: Steps = async (x) => {
  await x.out('/ZZZZQ/issues');
  await x.step('no such company', async () => { await title(x, NAME.noCompany); await expect(x.screen.getByText(/ZZZZQ/).first()).toBeVisible(); });
};
// Only a server that nobody but its own computer has run yet can be claimed; this one has its administrator.
const oldClaim: Steps = async (x) => {
  await x.out('/board-claim/0123456789abcdef?code=fedcba9876543210');
  await x.step('nothing to claim, and says so', async () => { await expect(x.screen.getByText(NAME.noClaim).first()).toBeVisible(); await expect(x.screen.getByRole('button', { name: NAME.claim })).toHaveCount(0); });
};
const oldAccess: Steps = async (x) => {
  await x.go('/company/settings/access');
  await x.step('says what is missing', () => title(x, NAME.permissions));
  await x.step('leads to the members', async () => { await x.main.getByRole('link', { name: NAME.members }).first().click(); await x.browser.waitForURL(/\/company\/settings\/members/); await expect(x.main).toContainText(x.me.name); });
};

export default [
  opens('page: skills', '/skills', /skill/i, ['pages/CompanySkills.tsx']),
  opens('page: activity', '/activity', /./, ['pages/audit/CompanyActivity.tsx']),
  opens('page: costs', '/costs', /cost|budget/i, ['pages/audit/AuditHub.tsx']),
  opens('page: routines', '/routines', /routine/i, ['pages/Routines.tsx']),
  opens('page: approvals', '/approvals/pending', /approv/i, ['pages/Approvals.tsx']),
  { name: 'address: no such page', covers: ['pages/NotFound.tsx'], roles: { owner: wrongAddress, viewer: wrongAddress } },
  { name: 'address: no such company', covers: ['pages/NotFound.tsx'], roles: { operator: wrongCompany } },
  { name: 'address: an old link to claim the server', covers: ['pages/BoardClaim.tsx'], sizes: ['computer'], roles: { owner: oldClaim } },
  { name: 'address: the old one of the access settings', covers: ['pages/CompanyAccess.tsx'], sizes: ['computer'], roles: { owner: oldAccess } },
] satisfies PaperclipFlow[];
