// The window for a new task, from everywhere.
import { expect } from 'e2e';
import { LOOKS, RECENT, button, dialog, visible, type Make, type PaperclipFlow, type Steps, type X } from '../product.ts';

const NAME = { open: /^New [Tt]ask$/, window: 'New task', key: 'c', create: 'Create task', words: 'editable markdown', assignee: 'Select assignee', project: /Project|Onboarding/, nobody: 'No assignee' };
const COVERS = ['components/NewIssueDialog.tsx'];
const WORDS = 'Order the new badges';
const form = (x: X) => x.screen.getByRole('dialog', { name: NAME.window });
const field = (x: X) => form(x).getByRole('textbox', { name: NAME.words });
const closed = (x: X) => expect(x.screen.getByRole('dialog')).toHaveCount(0);
const made = async (x: X) => (await x.stored(`/api/companies/${x.company.id}/issues`)).find((t: any) => t.title === WORDS);
const nobody = async (x: X) => { await button(form(x), NAME.assignee).click(); await x.screen.getByRole('option', { name: NAME.nobody }).click(); };

const everywhere: Steps = async (x) => {
  const shut = async () => { await x.browser.keyboard.press('Escape'); await closed(x); };
  await x.go('/issues?view=all');
  await x.step('from the tasks', async () => { await button(x.main, NAME.open).first().click(); await expect(form(x)).toBeVisible(); await expect(form(x)).not.toContainText(x.project.name); });
  await shut();
  await x.step('from a project, for that project', async () => { await x.go(`/projects/${x.project.id}`); await button(x.main, NAME.open).first().click(); await expect(form(x)).toContainText(x.project.name); });
  await shut();
  await x.step('with the key', async () => { await x.go('/issues?view=all'); await x.see(x.task.title); await x.browser.keyboard.press(NAME.key); await expect(form(x)).toBeVisible(); });
  await shut();
  expect(await made(x)).toBe(undefined);
};
const halfWritten: Steps = async (x) => {
  await x.go('/issues?view=all');
  await x.step('half written', async () => { await button(x.main, NAME.open).first().click(); await field(x).fill('Order the new'); await expect(button(form(x), NAME.create)).toBeEnabled(); });
  await x.step('closed', async () => { await x.browser.keyboard.press('Escape'); await closed(x); });
  await x.step('still there', async () => { await button(x.main, NAME.open).first().click(); await expect(field(x)).toContainText('Order the new'); });
  expect((await x.stored(`/api/companies/${x.company.id}/issues`)).length).toBe(2);
};
const chosen: Steps = async (x) => {
  await x.go('/issues?view=all');
  await x.step('another agent and a project', async () => {
    await button(x.main, NAME.open).first().click(); await field(x).fill(WORDS);
    await button(form(x), NAME.assignee).click(); await x.screen.getByRole('option', { name: /^Beta/ }).click();
    await button(form(x), NAME.project).first().click(); await x.screen.getByRole('option', { name: new RegExp(x.project.name) }).or(button(x.screen, x.project.name)).first().click();
    await expect(form(x)).toContainText('Beta'); await expect(form(x)).toContainText(x.project.name);
  });
  await x.step('made with both', async () => { await button(form(x), NAME.create).click(); await closed(x); await expect.poll(async () => { const t = await made(x); return [t?.assigneeAgentId, t?.projectId]; }).toEqual([x.extra.beta.id, x.project.id]); }, RECENT);
};
const forNobody: Steps = async (x) => {
  await x.go('/issues?view=all');
  await x.step('for nobody', async () => { await button(x.main, NAME.open).first().click(); await field(x).fill(WORDS); await nobody(x); });
  await x.step('made, and nothing starts', async () => {
    await button(form(x), NAME.create).click(); await closed(x); await x.see(WORDS);
    await expect.poll(async () => { const t = await made(x); return [t?.assigneeAgentId, t?.assigneeUserId]; }).toEqual([null, null]);
    expect(await x.stored(`/api/companies/${x.company.id}/heartbeat-runs`)).toEqual([]);
  });
};
const withFile: Steps = async (x) => {
  await x.go('/issues?view=all');
  await x.step('a file with it', async () => {
    await button(x.main, NAME.open).first().click(); await field(x).fill(WORDS); await nobody(x);
    await x.browser.locator('[role=dialog] input[type=file]').first().setInputFiles({ name: 'badges.pdf', mimeType: 'application/pdf', buffer: Buffer.from('%PDF-1.4\n%%EOF\n') });
    await expect(form(x)).toContainText('badges.pdf');
  });
  await x.step('made', async () => { await button(form(x), NAME.create).click(); await closed(x); await expect.poll(async () => { const t = await made(x); return t ? (await x.stored(`/api/issues/${t.id}/attachments`)).map((a: any) => a.originalFilename ?? a.filename) : []; }).toEqual(['badges.pdf']); }, RECENT);
};
const beta = async ({ maker, world }: Make) => ({ beta: await maker.post(`/api/companies/${world.company.id}/agents`, { name: 'Beta', appearance: LOOKS, adapterType: 'process', adapterConfig: { command: process.execPath, args: ['-e', ''], graceSec: 1 }, runtimeConfig: { heartbeat: { enabled: false, wakeOnDemand: true } } }) });

export default [
  { name: 'new task: the same window from everywhere', covers: [...COVERS, 'components/Layout.tsx'], roles: { owner: everywhere, operator: everywhere, viewer: everywhere } },
  { name: 'new task: half written, closed, opened again', covers: COVERS, roles: { owner: halfWritten, operator: halfWritten } },
  { name: 'new task: another agent and a project', covers: COVERS, roles: { owner: chosen }, prepare: beta },
  { name: 'new task: for nobody', covers: COVERS, roles: { owner: forNobody, operator: forNobody } },
  { name: 'new task: with a file', covers: COVERS, roles: { owner: withFile, operator: withFile } },
] satisfies PaperclipFlow[];
