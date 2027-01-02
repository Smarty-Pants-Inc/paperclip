// Projects: the list, one project, a new one.
import { expect } from 'e2e';
import { button, dialog, readsWhy, visible, type Make, type PaperclipFlow, type Steps, type X } from '../product.ts';

const NAME = {
  create: /Create project/, search: /Search projects/, pin: (p: string) => `Pin ${p}`, unpin: (p: string) => `Unpin ${p}`,
  menu: 'Workspace navigation', newTask: 'New Task', createTask: 'Create task', assignee: 'Select assignee', nobody: 'No assignee', message: 'editable markdown', searchTasks: 'Search tasks...',
  board: 'Board view', list: 'List view', archive: 'Archive project', unarchive: 'Unarchive project', confirm: 'Confirm', noMatch: 'No projects match your search.', notFound: 'Project not found',
};
const COVERS = { list: ['pages/Projects.tsx', 'components/ProjectsToolbar.tsx'], one: ['pages/ProjectDetail.tsx', 'components/IssuesList.tsx'] };
const names = async (x: X): Promise<string[]> => (await x.stored(`/api/companies/${x.company.id}/projects`)).map((p: any) => p.name);

const fillIn: Steps = async (x) => {
  await x.go('/projects');
  await x.step('list', () => x.see(x.project.name));
  await x.step('form', async () => { await button(x.main, NAME.create).first().click(); await expect(dialog(x)).toBeVisible(); });
};
const submit = async (x: X) => { await dialog(x).getByRole('textbox').first().fill('Spring fair'); await button(dialog(x), NAME.create).click(); };
const make: Steps = async (x) => {
  await fillIn(x);
  await x.step('made', async () => {
    await submit(x);
    await expect.poll(() => names(x)).toContain('Spring fair');
    await expect(x.screen.getByRole('dialog')).toHaveCount(0);
    await expect(x.screen.getByText('Spring fair', visible).first()).toBeVisible();
  });
};
const makeRefused: Steps = async (x) => {
  await fillIn(x);
  await x.step('refused, and says why', async () => { await submit(x); await readsWhy(x); expect(await names(x)).not.toContain('Spring fair'); });
};
const pin: Steps = async (x) => {
  const pinIt = button(x.main, NAME.pin(x.project.name)), unpinIt = button(x.main, NAME.unpin(x.project.name));
  await x.go('/projects');
  await x.step('not pinned', () => expect(pinIt).toBeVisible());
  await x.step('pinned', async () => { await pinIt.click(); await expect(unpinIt).toBeVisible(); });
  await x.step('unpinned', async () => { await unpinIt.click(); await expect(pinIt).toBeVisible(); });
};
const find: Steps = async (x) => {
  const search = x.main.getByPlaceholder(NAME.search);
  await x.go('/projects');
  await x.step('list', () => x.see(x.project.name));
  await x.step('none', async () => { await search.fill('zzz'); await expect(x.main.getByText(x.project.name, { exact: true })).toHaveCount(0); });
  await x.step('back', async () => { await search.fill('onb'); await x.see(x.project.name); });
};
const open: Steps = async (x) => {
  await x.go('/projects');
  await x.step('list', () => x.see(x.project.name));
  await x.step('task', async () => { await x.main.getByRole('link', { name: new RegExp(x.project.name) }).first().click(); await x.browser.waitForURL(/projects\/[^/]+/); await x.see(x.task.title); });
};

// ---- one project
const gone = (x: X, text: string) => expect(x.main.getByText(text, visible)).toHaveCount(0);
const at = async (x: X) => { await x.go(`/projects/${x.project.id}`); };
const tasks = async (x: X): Promise<any[]> => (await x.stored(`/api/companies/${x.company.id}/issues?projectId=${x.project.id}`));
const pinned: Steps = async (x) => {
  const entry = x.screen.getByRole('navigation', { name: NAME.menu }).getByRole('button', { name: x.project.name, exact: true });
  const kept = async () => JSON.stringify(await x.mine(`/api/companies/${x.company.id}/sidebar-preferences/me`)).includes(x.project.id);
  await x.go('/projects');
  await x.step('not in the menu', async () => { await x.see(x.project.name); await expect(entry).toHaveCount(0); });
  await x.step('pinned, in the menu', async () => { await button(x.main, NAME.pin(x.project.name)).click(); await expect(entry).toBeVisible(); await expect.poll(kept).toBe(true); });
  await x.step('still there after a reload', async () => { await x.browser.reload(); await expect(entry).toBeVisible(); });
  await x.step('unpinned, gone', async () => { await button(x.main, NAME.unpin(x.project.name)).click(); await expect(entry).toHaveCount(0); await expect.poll(kept).toBe(false); });
};
const someoneElses: Steps = async (x) => {
  await x.go('/projects');
  await x.step('not in the list', async () => { await x.see(x.project.name); await gone(x, 'Salaries'); });
  await x.step('nor by a search', async () => { await x.main.getByPlaceholder(NAME.search).fill('sal'); await x.see(NAME.noMatch); await gone(x, 'Salaries'); });
  await x.step('nor by its address', async () => {
    const [answer] = await Promise.all([x.browser.waitForResponse({ method: 'GET', url: new RegExp(`/api/projects/${x.extra.hidden.id}(\\?|$)`) }), x.go(`/projects/${x.extra.hidden.id}`)]);
    expect(answer.status).toBe(404); await expect(x.main.getByRole('alert', visible)).toContainText(NAME.notFound); await gone(x, 'Salaries');
  });
  expect((await x.stored(`/api/projects/${x.extra.hidden.id}`)).name).toBe('Salaries');
  expect((await x.mine(`/api/companies/${x.company.id}/projects`)).map((p: any) => p.name)).toEqual([x.project.name]);
};
const taskAndBack: Steps = async (x) => {
  await at(x);
  await x.step('its tasks', async () => { await x.see(x.task.title); await gone(x, x.other.title); });
  await x.step('one of them', async () => { await x.main.getByRole('link', { name: new RegExp(x.task.title) }).first().click(); await x.browser.waitForURL(new RegExp(x.task.identifier)); await x.see(x.task.title); });
  await x.step('back at the project', async () => { await x.browser.back(); await expect(x.main.getByRole('heading', { name: x.project.name }).first()).toBeVisible(); await x.see(x.task.title); });
  expect((await tasks(x)).map((t) => t.id)).toEqual([x.task.id]);
};
const TITLE = 'Book the hall';
const taskForm: Steps = async (x) => {
  await at(x);
  await x.step('the window says this project', async () => { await button(x.main, NAME.newTask).first().click(); await expect(dialog(x)).toContainText(x.project.name); });
  await x.step('filled in, for nobody', async () => { await dialog(x).getByRole('textbox', { name: NAME.message }).fill(TITLE); await button(dialog(x), NAME.assignee).click(); await x.screen.getByRole('option', { name: NAME.nobody }).click(); });
};
const newTask: Steps = async (x) => {
  await taskForm(x);
  await x.step('it stands in the project', async () => { await button(dialog(x), NAME.createTask).click(); await expect(x.screen.getByRole('dialog')).toHaveCount(0); await x.see(TITLE); await expect.poll(async () => (await tasks(x)).map((t) => t.title)).toContain(TITLE); });
};
const newTaskRefused: Steps = async (x) => {
  await taskForm(x);
  await x.step('refused, and says why', async () => { await button(dialog(x), NAME.createTask).click(); await readsWhy(x); expect((await tasks(x)).length).toBe(1); });
};
const findTask: Steps = async (x) => {
  const search = x.main.getByPlaceholder(NAME.searchTasks).first(), second = x.extra.second.title;
  await at(x);
  await x.step('both', async () => { await x.see(x.task.title); await x.see(second); });
  await x.step('a word', async () => { await search.fill('hall'); await x.see(second); await gone(x, x.task.title); });
  await x.step('no word', async () => { await search.fill(''); await x.see(x.task.title); await x.see(second); });
  expect((await tasks(x)).length).toBe(2);
};
const board: Steps = async (x) => {
  await at(x);
  await x.step('list', () => x.see(x.task.title));
  await x.step('board', async () => { await button(x.main, NAME.board).click(); await x.see('Todo'); await x.see('Done'); await x.see(x.task.title); await x.see(x.extra.second.title); });
  await x.step('list again', async () => { await button(x.main, NAME.list).click(); await x.see(x.task.title); });
  expect((await tasks(x)).map((t) => t.status).sort()).toEqual(['done', 'todo']);
};
const archive: Steps = async (x) => {
  await x.go(`/projects/${x.project.id}/configuration`);
  await x.step('asks first', async () => { await button(x.main, NAME.archive).click(); await x.see(new RegExp(`Archive .${x.project.name}.\\?`)); expect((await x.stored(`/api/projects/${x.project.id}`)).archivedAt).toBe(null); });
  await x.step('archived, and on the dashboard', async () => { await button(x.main, NAME.confirm).click(); await x.browser.waitForURL(/\/dashboard$/); expect(!!(await x.stored(`/api/projects/${x.project.id}`)).archivedAt).toBe(true); });
  await x.step('gone from the projects', async () => { await x.go('/projects'); await expect(button(x.main, NAME.create).first()).toBeVisible(); await gone(x, x.project.name); });
  await x.step('its task is still there', async () => { await x.go('/issues?view=all'); await x.see(x.task.title); });
};
const unarchive: Steps = async (x) => {
  await x.go('/projects');
  await x.step('not among the projects', async () => { await expect(button(x.main, NAME.create).first()).toBeVisible(); await gone(x, x.project.name); });
  await x.step('taken back', async () => { await x.go(`/projects/${x.project.id}/configuration`); await button(x.main, NAME.unarchive).click(); await button(x.main, NAME.confirm).click(); await expect.poll(async () => (await x.stored(`/api/projects/${x.project.id}`)).archivedAt).toBe(null); });
  await x.step('among the projects again', async () => { await x.go('/projects'); await x.see(x.project.name); });
};
const archived = async ({ admin, world }: Make) => { await admin.patch(`/api/projects/${world.project.id}`, { archivedAt: new Date().toISOString() }); return {}; };
const refusedTo = (name: string): Steps => async (x) => {
  const archivedAt = async () => (await x.stored(`/api/projects/${x.project.id}`)).archivedAt, before = await archivedAt();
  await x.go(`/projects/${x.project.id}/configuration`);
  await x.step('refused, and says why', async () => { await button(x.main, name).click(); await button(x.main, NAME.confirm).click(); await readsWhy(x); expect(await archivedAt()).toBe(before); });
};
const second = (status: string) => async ({ maker, world }: Make) => ({ second: await maker.post(`/api/companies/${world.company.id}/issues`, { title: 'Book the hall', projectId: world.project.id, status }) });

export default [
  { name: 'project: make one', covers: [...COVERS.list, 'components/NewProjectDialog.tsx'], roles: { owner: make, operator: make, viewer: makeRefused } },
  { name: 'project: pin and unpin', covers: ['pages/Projects.tsx', 'components/NavigationPinButton.tsx', 'hooks/usePinnedNavigation.ts'], roles: { owner: pin, operator: pin, viewer: pin } },
  { name: 'project: a pinned one stands in the menu', covers: ['pages/Projects.tsx', 'components/CoordinatorSidebar.tsx', 'hooks/usePinnedNavigation.ts'], sizes: ['computer'], roles: { owner: pinned, operator: pinned, viewer: pinned } },
  { name: "project: somebody else's private one", covers: COVERS.list, roles: { operator: someoneElses, viewer: someoneElses }, prepare: async ({ admin, world }: Make) => ({ hidden: await admin.post(`/api/companies/${world.company.id}/projects`, { name: 'Salaries', visibility: 'private' }) }) },
  { name: 'project: a task of it, and back', covers: [...COVERS.one, 'pages/IssueDetail.tsx'], roles: { owner: taskAndBack, operator: taskAndBack, viewer: taskAndBack } },
  { name: 'project: a new task in it', covers: [...COVERS.one, 'components/NewIssueDialog.tsx'], roles: { owner: newTask, operator: newTask, viewer: newTaskRefused } },
  { name: 'project: search its tasks', covers: COVERS.one, roles: { owner: findTask, operator: findTask, viewer: findTask }, prepare: second('todo') },
  { name: 'project: its board', covers: [...COVERS.one, 'components/KanbanBoard.tsx'], sizes: ['computer'], roles: { owner: board, operator: board, viewer: board }, prepare: second('done') },
  { name: 'project: archive it', covers: ['pages/ProjectDetail.tsx', 'components/ProjectProperties.tsx', 'pages/Projects.tsx'], roles: { owner: archive, operator: archive, viewer: refusedTo(NAME.archive) } },
  { name: 'project: take it back from the archive', covers: ['pages/ProjectDetail.tsx', 'components/ProjectProperties.tsx', 'pages/Projects.tsx'], roles: { owner: unarchive, operator: unarchive, viewer: refusedTo(NAME.unarchive) }, prepare: archived },
  { name: 'project: search', covers: COVERS.list, roles: { owner: find, operator: find, viewer: find } },
  { name: 'project: open it and see its task', covers: ['pages/Projects.tsx', 'pages/ProjectDetail.tsx', 'components/IssuesList.tsx'], roles: { owner: open, operator: open, viewer: open } },
] satisfies PaperclipFlow[];
