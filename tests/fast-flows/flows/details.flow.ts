// One task's details: the panel beside it, on the phone over it.
import { expect } from 'e2e';
import { button, readsWhy, visible, type PaperclipFlow, type Steps, type X } from '../product.ts';

const NAME = { show: 'Show properties', details: 'Properties', status: /^Change status/, done: /Done$/, nobody: 'Unassigned', me: 'Assign to me', you: 'You', close: 'Close side panel' };
const COVERS = ['pages/IssueDetail.tsx', 'components/task-side-panel/TaskSidePanel.tsx', 'components/issue-properties/IssueProperties.tsx'];
const panel = (x: X) => x.screen.getByRole('tabpanel', { name: NAME.details }).or(x.screen.getByRole('dialog', visible)).first();
const task = (x: X) => x.stored(`/api/issues/${x.task.id}`);

const open: Steps = async (x) => {
  await x.go(`/issues/${x.task.identifier}`);
  await x.step('task', () => x.see(x.task.title));
  await x.step('details', async () => {
    await button(x.screen, NAME.show).first().click();
    await x.screen.getByRole('option', { name: NAME.details, exact: true }).click();
    for (const words of ['Todo', x.project.name, 'Assignee', 'Subtasks']) await expect(panel(x)).toContainText(words);
  });
};
const close = async (x: X) => { await button(x.screen, NAME.close).click(); await expect(button(x.screen, NAME.show).first()).toBeVisible(); };
const look: Steps = async (x) => {
  await open(x);
  await x.step('closed again', async () => { await close(x); await x.see(x.task.title); });
  const t = await task(x);
  expect([t.status, t.projectId, t.assigneeUserId]).toEqual(['todo', x.project.id, null]);
};
const project: Steps = async (x) => {
  await x.go(`/issues/${x.task.identifier}`);
  await x.step('task', () => x.see(x.task.title));
  await x.step('its project', async () => { await x.main.getByRole('link', { name: x.project.name }).first().click(); await x.browser.waitForURL(/projects\//); await x.see(x.task.title); await expect(x.main.getByRole('heading', { name: x.project.name }).first()).toBeVisible(); });
  expect((await task(x)).projectId).toBe(x.project.id);
};
const press = async (x: X, first: string | RegExp, then: string | RegExp) => { await button(panel(x), first).first().click(); await button(x.screen, then).last().click(); };
const done: Steps = async (x) => {
  await open(x);
  await x.step('done', async () => { await press(x, NAME.status, NAME.done); await expect.poll(async () => (await task(x)).status).toBe('done'); await expect(button(panel(x), /current: Done/).first()).toBeVisible(); });
  await x.step('done on its card, too', async () => { await close(x); await expect(x.main.getByRole('button', { name: /current: Done/ }).first()).toBeVisible(); });
  await x.step('done in the list, too', async () => { await x.go('/issues?view=done'); await x.see(x.task.title); });
  await x.step('and after a reload', async () => { await x.browser.reload(); await x.see(x.task.title); await expect(x.main.getByText(x.other.title, visible)).toHaveCount(0); });
};
const doneRefused: Steps = async (x) => {
  await open(x);
  await x.step('refused, and says why', async () => { await press(x, NAME.status, NAME.done); await readsWhy(x); expect((await task(x)).status).toBe('todo'); });
};
const toMe: Steps = async (x) => {
  await open(x);
  await x.step('given to me', async () => { await press(x, NAME.nobody, NAME.me); await expect.poll(async () => (await task(x)).assigneeUserId).toBe(x.me.id); await expect(button(panel(x), NAME.you).first()).toBeVisible(); });
  await x.step('it is one of mine', async () => { await x.go('/issues?view=mine'); await x.see(x.task.title); });
};
const toMeRefused: Steps = async (x) => {
  await open(x);
  await x.step('refused, and says why', async () => { await press(x, NAME.nobody, NAME.me); await readsWhy(x); expect((await task(x)).assigneeUserId).toBe(null); });
};

export default [
  { name: 'details: what a task shows', covers: COVERS, roles: { owner: look, operator: look, viewer: look } },
  { name: 'details: from the task to its project', covers: ['pages/IssueDetail.tsx', 'pages/ProjectDetail.tsx'], roles: { owner: project, operator: project, viewer: project } },
  { name: 'details: mark as done', covers: [...COVERS, 'components/StatusIcon.tsx'], roles: { owner: done, operator: done, viewer: doneRefused } },
  { name: 'details: give it to me', covers: COVERS, roles: { owner: toMe, operator: toMe, viewer: toMeRefused } },
] satisfies PaperclipFlow[];
