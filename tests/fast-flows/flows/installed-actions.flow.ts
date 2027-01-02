import path from 'node:path';
import { expect } from 'e2e';
import { ACTIONS, button, connectApp, dialog, didFor, type Make, type PaperclipFlow, type Steps, type X } from '../product.ts';

const NAME = {
  installed: 'Typesetter', missing: 'Proofreader', some: /^Just agents I pick/, selected: '1 agent selected',
  done: 'Done', allow: (name: string) => `Allow ${name}`, writes: 'Set every action in Write (2)',
  action: (name: string, permission: string) => `${name}: ${permission}`,
};
// Run as the agent, not as the person who can configure the connection.
const checkCall = async (x: X, agentId: string, toolName: string, expected: 'allowed' | 'off') => {
  const { access } = await x.stored(`/api/tool-connections/${x.extra.id}/test-agents/${agentId}/access`);
  const action = access.tools.find((tool: { toolName: string }) => tool.toolName === toolName);
  expect(action.decision).toBe(expected);
  const issue = await x.admin.post(`/api/companies/${x.company.id}/issues`, {
    title: `Try ${toolName}`, description: action.gatewayToolName, assigneeAgentId: agentId, status: 'todo',
  });
  await expect.poll(async () => (await x.stored(`/api/issues/${issue.id}`)).status).toBe('done');
  const comments = await x.stored(`/api/issues/${issue.id}/comments`);
  expect(comments.map((row: { body: string }) => row.body)).toContain(
    expected === 'allowed' ? 'Printer response: 200' : 'Printer response: 403');
};
const permissions = (x: X) => x.go(`/apps/${x.extra.id}/permissions`);
const effective = async (x: X, agentId: string) => {
  const data = await x.stored(`/api/companies/${x.company.id}/tools/profiles/effective/agents/${agentId}`);
  return data.allowedTools.map((t: { title: string }) => t.title).sort();
};

const agent = ({ maker, world }: Make, name: string) => maker.post(`/api/companies/${world.company.id}/agents`, {
  name, adapterType: 'process', adapterConfig: { command: process.execPath, args: [path.resolve(import.meta.dirname, '../try-press.mjs')] },
  runtimeConfig: { heartbeat: { enabled: false, wakeOnDemand: true } },
});
const stale = (company: boolean) => async (m: Make) => {
  const { world, maker } = m;
  const path = `/api/companies/${world.company.id}`;
  const installed = await agent(m, NAME.installed), missing = await agent(m, NAME.missing);
  const app = await connectApp(maker, world.company.id, { agents: [installed.id] });
  // A separate profile edit does not install the app. The app page must not
  // present that binding as effective access or reinstall it on a later save.
  const profiles = `${path}/tools/profiles`;
  const profile = (await maker.get(profiles)).profiles.find((p: { profileKey: string }) => p.profileKey === `app:${app.id}`);
  await maker.post(`${profiles}/${profile.id}/bind`, company
    ? { targetType: 'company', targetId: world.company.id }
    : { targetType: 'agent', targetId: missing.id });
  return { id: app.id, installed: installed.id, missing: missing.id };
};
const installedOnly: Steps = async x => {
  const { installed, missing } = x.extra;
  await permissions(x);
  const check = async () => {
    await expect(x.main.getByRole('radio', { name: NAME.some })).toBeChecked();
    await button(x.main, NAME.selected).click();
    await expect(dialog(x).getByRole('checkbox', { name: NAME.allow(NAME.installed) })).toBeChecked();
    const other = dialog(x).getByRole('checkbox', { name: NAME.allow(NAME.missing) });
    await expect(other).toBeVisible();
    await expect(other).not.toBeChecked();
    await button(dialog(x), NAME.done).click();
  };
  await x.step('the installation limits the profile', check);
  await x.step('a permission edit does not add an agent', async () => {
    await x.main.getByRole('radio', { name: NAME.action(ACTIONS.remove, 'Off') }).click();
    await expect.poll(() => effective(x, installed)).toEqual([ACTIONS.read, ACTIONS.print, ACTIONS.list].sort());
    await x.browser.reload();
    await check();
    await checkCall(x, missing, 'read_leaflet', 'off');
    await checkCall(x, installed, 'read_leaflet', 'allowed');
    expect(await didFor(x)).toEqual(['read_leaflet']);
  });
};

const group: Steps = async x => {
  await permissions(x);
  const write = x.main.getByRole('combobox', { name: NAME.writes });
  await x.step('both writes are enabled', () => expect(write).toHaveValue('allowed'));
  await x.step('turn off writes and keep reads', async () => {
    await write.selectOption({ value: 'off' });
    await expect.poll(() => effective(x, x.extra.installed)).toEqual([ACTIONS.read, ACTIONS.list].sort());
    await x.browser.reload();
    for (const action of [ACTIONS.print, ACTIONS.remove]) {
      await expect(x.main.getByRole('radio', { name: NAME.action(action, 'Off') })).toBeChecked();
    }
    for (const action of [ACTIONS.list, ACTIONS.read]) {
      await expect(x.main.getByRole('radio', { name: NAME.action(action, 'Allowed') })).toBeChecked();
    }
    expect(await didFor(x)).toEqual([]);
    await checkCall(x, x.extra.installed, 'print_leaflet', 'off');
    await checkCall(x, x.extra.installed, 'read_leaflet', 'allowed');
    expect(await didFor(x)).toEqual(['read_leaflet']);
  });
};

const access = ['pages/apps/app-detail/saved-permissions.ts', 'pages/apps/app-detail/PermissionsPanel.tsx'];
export default [
  { name: 'installs: company binding', covers: access, roles: { owner: installedOnly }, prepare: stale(true) },
  { name: 'installs: agent binding', covers: access, roles: { owner: installedOnly }, prepare: stale(false) },
  { name: 'installs: change one permission group', covers: ['pages/apps/app-detail/action-permissions.ts', 'pages/apps/app-detail/PermissionsPanel.tsx'],
    roles: { owner: group }, prepare: async (m: Make) => ({
      ...await connectApp(m.maker, m.world.company.id), installed: (await agent(m, NAME.installed)).id,
    }) },
] satisfies PaperclipFlow[];
