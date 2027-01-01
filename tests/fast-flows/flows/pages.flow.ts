// Pages that have no flow of their own yet: they open and show what they are for. And addresses that lead nowhere.
import { expect } from 'e2e';
import { opens, visible, type PaperclipFlow, type Steps, type X } from '../product.ts';

const NAME = { noPage: 'Page not found', noCompany: 'Organization not found', home: 'Go home', onlyAtHome: 'Agents Enabled', noClaim: /Instance ownership claim not found/, claim: 'Claim ownership', permissions: 'Advanced permissions unavailable', members: /members/i, invites: /invites/i };
const title = (x: X, name: string) => expect(x.screen.getByRole('heading', { name, exact: true })).toBeVisible();

// ---- addresses that lead nowhere
const wrongAddress: Steps = async (x) => {
  await x.go('/leaflets/2020');
  await x.step('no such page', async () => { await title(x, NAME.noPage); await x.see(`/${x.prefix}/leaflets/2020`); });
  await x.step('home', async () => { await x.main.getByRole('link', { name: NAME.home }).click(); await x.browser.waitForURL(new RegExp(`^https?://[^/]+/${x.prefix}/dashboard$`)); await x.see(NAME.onlyAtHome); await x.see(x.agent.name); await expect(x.screen.getByRole('heading', { name: NAME.noPage })).toHaveCount(0); });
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
// What the server does by itself for a new agent, it does side by side: further down, the order is chance.
const EARLIER = 'main li:nth-child(n+6)';
// Everybody reads who made the two tasks, and the way from there to a task.
const activity: Steps = async (x) => {
  await x.go('/activity');
  for (const task of [x.task, x.other]) await x.step(`${task === x.task ? 'the first' : 'the second'} task was made`, async () => {
    const row = x.main.getByRole('listitem', visible).filter({ has: x.screen.getByRole('link', { name: `${task.identifier} · ${task.title}`, exact: true }) });
    await expect(row).toHaveCount(1); await expect(row).toContainText(/Person\s*created/);
  }, EARLIER);
  await x.step('not broken', () => expect(x.main).not.toContainText(/something went wrong|page not found/i), EARLIER);
};

export default [
  opens('page: skills', '/skills', /skill/i, ['pages/CompanySkills.tsx']),
  { name: 'page: activity', covers: ['pages/audit/CompanyActivity.tsx', 'pages/audit/AuditFeed.tsx'], roles: { owner: activity, operator: activity, viewer: activity } },
  opens('page: costs', '/costs', /cost|budget/i, ['pages/audit/AuditHub.tsx']),
  opens('page: routines', '/routines', /routine/i, ['pages/Routines.tsx']),
  opens('page: approvals', '/approvals/pending', /approv/i, ['pages/Approvals.tsx']),
  { name: 'address: no such page', covers: ['pages/NotFound.tsx'], roles: { owner: wrongAddress, viewer: wrongAddress } },
  { name: 'address: no such company', covers: ['pages/NotFound.tsx'], roles: { operator: wrongCompany } },
  { name: 'address: an old link to claim the server', covers: ['pages/BoardClaim.tsx'], sizes: ['computer'], roles: { owner: oldClaim } },
  { name: 'address: the old one of the access settings', covers: ['pages/CompanyAccess.tsx'], sizes: ['computer'], roles: { owner: oldAccess } },
] satisfies PaperclipFlow[];
