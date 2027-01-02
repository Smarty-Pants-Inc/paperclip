import { randomUUID } from 'node:crypto';
import { expect } from 'e2e';
import { ACTIONS, Elsewhere, button, connectApp, dialog, didFor, visible, type Make, type PaperclipFlow, type Steps } from '../product.ts';

const NAME = {
  root: 'Root issue', target: 'Select boundary', clear: 'Clear boundary', managed: 'Managed by EE/API',
  original: 'Report tools', copy: 'Second report tools', copyFrom: /^Copy an existing profile/, name: 'Name',
  edit: 'Edit tools', next: 'Continue', choose: 'Select agents', done: 'Done', save: 'Save profile', saved: 'Profile saved',
  count: 'Allows 3 of 4 tools', expand: /^All Leaflet press tools/, blocked: /delete_leaflet/, kept: /print_leaflet/,
};

const profiles = (companyId: string) => `/api/companies/${companyId}/tools/profiles`;
const savedProfile = async ({ maker, world }: Make) => {
  const app = await connectApp(maker, world.company.id, { agents: [world.agent.id], gives: [ACTIONS.read] });
  const { catalog } = await maker.get(`/api/tool-connections/${app.id}/catalog`);
  const excluded = catalog.find((tool: { title: string }) => tool.title === ACTIONS.remove).id;
  const entries = [
    { selectorType: 'application', effect: 'include', applicationId: app.applicationId },
    { selectorType: 'catalog_entry', effect: 'exclude', catalogEntryId: excluded },
  ];
  const profile = await maker.post(profiles(world.company.id), {
    name: NAME.original, profileKey: 'report-tools', status: 'active', defaultAction: 'deny', entries,
  });
  return { id: profile.id, entries };
};

const preserve = (copy: boolean): Steps => async x => {
  const name = copy ? NAME.copy : NAME.original;
  const path = '/apps/advanced/profiles';
  await x.go(copy ? `${path}/new` : `${path}/${x.extra.id}`);
  await x.step(copy ? 'copy the saved profile' : 'open the saved tools', async () => {
    if (copy) {
      await button(x.main, NAME.copyFrom).click();
      await x.main.getByRole('radio', { name: NAME.original, exact: true }).click();
      await x.main.getByRole('textbox', { name: NAME.name, exact: true }).fill(name);
      await button(x.main, NAME.next).click();
    } else {
      await button(x.main, NAME.edit).click();
    }
    await x.see(NAME.count);
    await button(x.main, NAME.expand).click();
    await expect(x.main.getByRole('checkbox', { name: NAME.kept })).toBeChecked();
    const blocked = x.main.getByRole('checkbox', { name: NAME.blocked });
    await expect(blocked).toBeVisible();
    await expect(blocked).not.toBeChecked();
  });
  await x.step('assign to one agent', async () => {
    await button(x.main, NAME.next).click();
    await button(x.main, NAME.choose).click();
    await dialog(x).getByRole('checkbox', { name: `Allow ${x.agent.name}` }).click();
    await button(dialog(x), NAME.done).click();
    await x.see(x.agent.name);
  });
  await x.step('check the saved tools', async () => {
    await button(x.main, NAME.save).click();
    await expect(x.screen.getByText(NAME.saved, { exact: true, ...visible }).first()).toBeVisible();
    await x.see(ACTIONS.print);
    await expect(x.main.getByText(ACTIONS.remove, { exact: true })).toHaveCount(0);
    const url = profiles(x.company.id);
    const profile = (await x.stored(url)).profiles.find((p: { name: string }) => p.name === name);
    expect(profile.id === x.extra.id).toBe(!copy);
    expect(profile.status).toBe('active');
    const rules = (entries: { effect: string; selectorType: string; applicationId?: string; catalogEntryId?: string }[]) =>
      entries.map(e => [e.effect, e.selectorType, e.applicationId ?? e.catalogEntryId]).sort();
    expect(rules(profile.entries)).toEqual(rules(x.extra.entries));
    const effective = await x.stored(`${url}/effective/agents/${x.agent.id}`);
    expect(effective.allowedTools.map((tool: { title: string }) => tool.title).sort()).toEqual([ACTIONS.list, ACTIONS.read, ACTIONS.print].sort());
  });
};

const TRUST = 'low_trust_review';
const restrictions = (companyId: string, scope: object) => ({
  canCreateAgents: false, canAssignTasks: false, trustPreset: TRUST,
  authorizationPolicy: {
    trustPreset: TRUST, reviewPreset: { id: TRUST, version: 1, rawOutputDisposition: 'quarantine' },
    trustBoundary: { mode: TRUST, companyId, ...scope },
  },
});

// Use one real agent-bound gateway before and after narrowing the agent's trust.
// The only external service is the local four-action printer.
const reviewAgent = async ({ maker, world }: Make) => {
  const companyId = world.company.id;
  const app = await connectApp(maker, companyId);
  const profile = await maker.post(profiles(companyId), {
    name: NAME.original, profileKey: 'print-tools', status: 'active', defaultAction: 'deny',
    entries: [{ selectorType: 'connection', effect: 'include', connectionId: app.id }],
  });
  const gateway = await maker.post(`/api/companies/${companyId}/tools/gateways`, {
    name: 'Review printer', profileId: profile.id, agentId: world.agent.id, issueId: world.task.id,
  });
  return { id: gateway.id, path: `/mcp/gateways/${gateway.gatewayPublicId}` };
};

const changeScope: Steps = async x => {
  const companyId = x.company.id, agent = `/api/agents/${x.agent.id}`;
  const boundary = async () => (await x.stored(agent)).permissions.authorizationPolicy.trustBoundary;
  // The policy stores binding IDs. No credential value is needed for this check.
  const limits = { allowedToolClasses: ['git.read'], allowedSecretBindingIds: [randomUUID()] };
  const client = new Elsewhere();
  const { token } = await x.admin.post(`/api/tool-gateway/gateways/${x.extra.id}/tokens`, {
    companyId, name: 'Review', clientLabel: 'Review', allowedActions: ['tools/list', 'tools/call'],
  });
  const rpc = (method: string, params: object) =>
    client.send('POST', x.extra.path, { jsonrpc: '2.0', id: 1, method, params }, token);
  const list = await rpc('tools/list', {});
  expect(list.status).toBe(200);
  const tool = list.body.result.tools.find((t: { title?: string }) => t.title === ACTIONS.read);
  expect(tool).toBeTruthy();
  const call = () => rpc('tools/call', { name: tool.name, arguments: {} });
  expect((await call()).status).toBe(200);
  const refused = async () => {
    const answer = await call();
    expect(answer.status).toBe(403);
    expect(answer.body.error.data.reasonCode).toBe('low_trust_default_deny');
    expect(await didFor(x)).toEqual(['read_leaflet']);
  };
  const set = (scope: object) => x.admin.patch(`${agent}/permissions`, restrictions(companyId, { ...limits, ...scope }));
  await set({ projectIds: [x.project.id] });
  const initial = await boundary();
  expect(initial.allowedToolClasses).toEqual(limits.allowedToolClasses);
  expect(initial.allowedSecretBindingIds).toEqual(limits.allowedSecretBindingIds);
  await refused();
  await x.go(`/agents/${x.agent.id}/permissions`);
  const type = x.main.getByRole('combobox').filter({ has: x.screen.getByRole('option', { name: NAME.root }) });
  const target = x.main.getByRole('combobox').filter({ has: x.screen.getByRole('option', { name: NAME.target }) });
  await x.step('one project', async () => {
    await expect(target).toHaveValue(x.project.id);
    await expect(button(x.main, NAME.clear)).toBeVisible();
  });
  await x.step('limit the review to one task', async () => {
    await type.selectOption({ value: 'root_issue' });
    await target.selectOption({ value: x.task.id });
    await expect.poll(async () => (await boundary()).rootIssueId).toBe(x.task.id);
    await x.browser.reload();
    await expect(target).toHaveValue(x.task.id);
    const saved = await boundary();
    expect(saved.projectIds).toBeUndefined();
    expect(saved.allowedToolClasses).toEqual(limits.allowedToolClasses);
    expect(saved.allowedSecretBindingIds).toEqual(limits.allowedSecretBindingIds);
    await refused();
  });
  await x.step('several scopes cannot be changed here', async () => {
    await set({ projectIds: [x.project.id], rootIssueId: x.other.id });
    await x.browser.reload();
    await x.see(NAME.managed);
    await expect(type).toHaveCount(0);
    await expect(target).toHaveCount(0);
    await expect(button(x.main, NAME.clear)).toHaveCount(0);
  });
};

const covers = ['pages/tools/profiles/profile-model.ts', 'pages/tools/profiles/ProfileWizard.tsx'];
export default [
  { name: 'limits: change the review scope', covers: ['lib/trust-policy-ui.ts', 'components/TrustPresetSection.tsx'], roles: { owner: changeScope }, prepare: reviewAgent },
  { name: 'limits: edit a saved profile', covers, roles: { owner: preserve(false) }, prepare: savedProfile },
  { name: 'limits: copy a saved profile', covers, roles: { owner: preserve(true) }, prepare: savedProfile },
] satisfies PaperclipFlow[];
