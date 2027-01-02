import { expect } from 'e2e';
import { Api, PASSWORD, button, dialog, visible, type Make, type PaperclipFlow, type Steps, type X } from '../product.ts';

const NAME = {
  newProfile: 'New access profile', deniedList: 'Advanced setup requires editing access', deniedForm: 'Access profiles require editing access',
  account: 'Open account menu', sidebar: 'Open sidebar', settings: 'Settings', invite: 'Invite', form: 'Invite a person',
  person: 'Robin Page', edit: 'Edit', role: 'Organization role', save: 'Save member', remove: 'Remove', status: 'Membership status',
};
const members = (x: X) => `/api/companies/${x.company.id}/members`;
const invitation = { allowedJoinTypes: 'human', humanRole: 'operator' };
const join = async (admin: Api, companyId: string, person: Api, humanRole: 'owner' | 'operator') => {
  const invite = await admin.post(`/api/companies/${companyId}/invites`, { ...invitation, humanRole });
  const code = invite.token ?? new URL(invite.inviteUrl).pathname.split('/').at(-1);
  expect((await person.send('POST', `/api/invites/${code}/accept`, { requestType: 'human' })).ok).toBe(true);
};

const inviteAccess: Steps = async x => {
  const invite = x.screen.getByRole('link', { name: NAME.invite, exact: true, ...visible });
  const open = async () => {
    if (x.size === 'phone') await button(x.screen, NAME.sidebar).first().click();
    await button(x.screen, NAME.account).click();
    await expect(x.screen.getByRole('link', { name: NAME.settings, exact: true, ...visible }).first()).toBeVisible();
  };
  // A viewer here is an owner elsewhere. Both companies are in the same access snapshot.
  if (x.role === 'viewer') {
    await x.out(`/${x.extra.other.issuePrefix}/issues`);
    await x.step('owner in the other company', async () => {
      await open();
      await expect(invite).toBeVisible();
      await invite.click();
      await x.see(NAME.form);
    });
  }
  await x.go('/issues');
  await x.step('invite access in this company', async () => {
    await open();
    if (x.role === 'viewer') await expect(invite).toHaveCount(0);
    else { await invite.click(); await x.see(NAME.form); }
  });
  const url = `/api/companies/${x.company.id}/invites`;
  const count = async () => (await x.stored(url)).invites.length;
  const before = await count();
  expect(await x.tries('POST', url, invitation)).toBe(x.role === 'viewer' ? 403 : 201);
  expect(await count()).toBe(before + (x.role === 'viewer' ? 0 : 1));
};

const withMember = async ({ admin, world }: Make) => {
  const email = `member-${world.company.id}@example.test`, person = new Api();
  await person.post('/api/auth/sign-up/email', { email, name: NAME.person, password: PASSWORD });
  await join(admin, world.company.id, person, 'operator');
  const userId = (await person.get('/api/auth/get-session')).user.id;
  const task = await admin.post(`/api/companies/${world.company.id}/issues`, { title: 'Send the new timetable', status: 'todo', assigneeUserId: userId });
  return { email, userId, task };
};
const changeMember: Steps = async x => {
  const { email, userId, task } = x.extra;
  const person = new Api();
  await person.post('/api/auth/sign-in/email', { email, password: PASSWORD });
  const member = async () => (await x.stored(members(x))).members.find((m: any) => m.principalId === userId);
  const original = await member();
  expect(original.grants.length).toBeGreaterThan(0);
  const issue = `/api/issues/${task.id}`;
  expect((await person.get(issue)).assigneeUserId).toBe(userId);
  const row = x.main.getByRole('row').filter({ hasText: email });
  await x.go('/company/settings/members');
  await x.step('operator', () => expect(row).toContainText('Operator'));
  const setRole = async (value: 'admin' | 'operator') => {
    await button(row, NAME.edit).click();
    await expect(dialog(x)).toContainText(NAME.role);
    await dialog(x).getByLabel(NAME.role).selectOption({ value });
    await button(dialog(x), NAME.save).click();
    await expect(row).toContainText(value === 'admin' ? 'Admin' : 'Operator');
  };
  await x.step('promote the member', () => setRole('admin'));
  const updated = await member();
  expect(updated.membershipRole).toBe('admin');
  expect(updated.grants).toEqual(original.grants);
  await x.step('an admin cannot be removed', async () => {
    await expect(button(row, NAME.remove)).toBeDisabled();
    expect(await x.tries('POST', `${members(x)}/${original.id}/archive`, {})).toBe(403);
    expect((await member()).status).toBe('active');
    expect((await x.stored(issue)).assigneeUserId).toBe(userId);
  });
  await x.step('return to operator', () => setRole('operator'));
  await x.step('suspend access without moving the task', async () => {
    await button(row, NAME.edit).click();
    await dialog(x).getByLabel(NAME.status).selectOption({ value: 'suspended' });
    await button(dialog(x), NAME.save).click();
    await expect(row).toContainText('suspended');
  });
  expect((await member()).status).toBe('suspended');
  expect((await x.stored(issue)).assigneeUserId).toBe(userId);
  expect([403, 404]).toContain((await person.send('GET', issue)).status);
};

const ownerElsewhere = async ({ admin, me, world }: Make) => {
  if (world.role !== 'viewer') return {};
  const other = await admin.post('/api/companies', { name: `Other ${world.company.issuePrefix}` });
  await join(admin, other.id, me, 'owner');
  return { other };
};

const profileAccess = (form: boolean): Steps => async x => {
  const profiles = '/apps/advanced/profiles';
  await x.out(`/${x.extra.other.issuePrefix}${profiles}/new`);
  await x.step('owner can edit there', () => x.see(NAME.newProfile));
  await x.go(form ? `${profiles}/new` : profiles);
  await x.step('viewer cannot edit here', async () => {
    await x.see(form ? NAME.deniedForm : NAME.deniedList);
    const url = `/api/companies/${x.company.id}/tools/profiles`;
    const before = (await x.stored(url)).profiles.length;
    expect(await x.tries('POST', url, { profileKey: 'reports', name: 'Reports', status: 'active', defaultAction: 'deny', entries: [] })).toBe(403);
    expect((await x.stored(url)).profiles.length).toBe(before);
  });
};

export default [
  { name: 'members: invite according to the current company', covers: ['hooks/useCompanyInviteAccess.ts', 'components/SidebarAccountMenu.tsx', 'pages/CompanyAccess.tsx'],
    roles: { owner: inviteAccess, viewer: inviteAccess }, prepare: ownerElsewhere },
  { name: 'members: profile list after switching companies', covers: ['pages/tools/AdvancedToolsRoute.tsx'], roles: { viewer: profileAccess(false) }, prepare: ownerElsewhere },
  { name: 'members: profile form after switching companies', covers: ['pages/tools/profiles/ToolsAdminGate.tsx'], roles: { viewer: profileAccess(true) }, prepare: ownerElsewhere },
  { name: 'members: change a role and suspend access', covers: ['pages/CompanyAccess.tsx'], roles: { owner: changeMember }, prepare: withMember },
] satisfies PaperclipFlow[];
