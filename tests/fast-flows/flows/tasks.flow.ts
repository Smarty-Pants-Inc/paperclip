// Tasks: the list, one task, a new one.
import { expect } from 'e2e';
import { RECENT, button, dialog, readsWhy, visible, type Make, type PaperclipFlow, type Steps, type Task, type X } from '../product.ts';

const NAME = {
  newTask: 'New Task', create: /^Create task$/i, send: 'Send', message: 'editable markdown', search: /Search tasks/,
  status: /^Change status/, done: /Done$/, cancelled: /Cancelled$/, board: 'Board view', column: 'In Review', list: 'List view', nothingOfMine: 'Inbox zero.', noMatch: 'No tasks match this view',
  view: /^Change view/, filter: 'Filter', filterOn: /^Filter/, archive: 'Archive', assignee: 'Select assignee', nobody: 'No assignee', add: 'Add to composer', plan: /^Plan mode/,
  more: 'More task actions', pause: 'Pause work', paused: 'Task is paused.', resume: 'Resume task', resumeWork: 'Resume work', edit: 'Edit task brief', subject: 'Edit subject', body: /^(Edit|Add) body$/, subtask: 'Add subtask', createSubtask: 'Create sub-task',
};
const COVERS = { list: ['pages/Issues.tsx', 'pages/CoordinatorTasks.tsx', 'components/TaskList.tsx', 'components/TaskListToolbar.tsx'], one: ['pages/IssueDetail.tsx', 'components/TaskChatThread.tsx'] };
const field = (x: X) => x.screen.getByRole('textbox', { name: NAME.message, ...visible }).last();
const send = (x: X) => button(x.screen, NAME.send).last();
const search = (x: X) => x.screen.getByPlaceholder(NAME.search, visible).first();
const TITLE = 'Order the new badges', WORDS = 'Please check the second line.';
const titles = async (x: X): Promise<string[]> => (await x.stored(`/api/companies/${x.company.id}/issues`)).map((t: any) => t.title);
const comments = (x: X): Promise<any[]> => x.stored(`/api/issues/${x.task.id}/comments`);
const status = async (x: X): Promise<string> => (await x.stored(`/api/issues/${x.task.id}`)).status;

const fillIn: Steps = async (x) => {
  await x.go('/issues?view=all');
  await x.step('list', () => x.see(x.task.title));
  await x.step('form', async () => { await button(x.main, NAME.newTask).first().click(); await expect(dialog(x)).toBeVisible(); });
  await x.step('title', () => dialog(x).getByRole('textbox').first().fill(TITLE));
};
const make: Steps = async (x) => {
  await fillIn(x);
  await x.step('made', async () => {
    await button(x.screen, NAME.create).click();
    await expect.poll(() => titles(x)).toContain(TITLE);
    await expect(x.screen.getByRole('dialog')).toHaveCount(0);
    await expect(x.screen.getByText(TITLE, visible).first()).toBeVisible();
  }, RECENT);
};
const makeRefused: Steps = async (x) => {
  await fillIn(x);
  await x.step('refused, and says why', async () => { await button(x.screen, NAME.create).click(); await readsWhy(x); expect(await titles(x)).not.toContain(TITLE); });
};

const write: Steps = async (x) => {
  await x.go(`/issues/${x.task.identifier}`);
  await x.step('open', () => x.see(x.task.title));
  await x.step('words', async () => { await field(x).fill(WORDS); await expect(send(x)).toBeEnabled(); });
};
const comment: Steps = async (x) => {
  await write(x);
  await x.step('stands', async () => { await send(x).click(); await expect(x.screen.getByText(WORDS, visible).first()).toBeVisible(); await expect.poll(async () => (await comments(x)).map((c) => [c.body, c.authorUserId])).toEqual([[WORDS, x.me.id]]); await expect(field(x)).toHaveText(''); });
};
const commentRefused: Steps = async (x) => {
  await write(x);
  await x.step('refused, and says why', async () => { await send(x).click(); await readsWhy(x); expect((await comments(x)).length).toBe(0); });
};

const choices: Steps = async (x) => {
  await x.go(`/issues/${x.task.identifier}`);
  await x.step('todo', () => x.see(x.task.title));
  await x.step('choices', async () => { await button(x.screen, NAME.status).first().click(); await expect(button(x.screen, NAME.done).first()).toBeVisible(); });
};
const markDone: Steps = async (x) => {
  await choices(x);
  await x.step('done', async () => { await button(x.screen, NAME.done).first().click(); await expect.poll(() => status(x)).toBe('done'); });
};
const markDoneRefused: Steps = async (x) => {
  await choices(x);
  await x.step('refused, and says why', async () => { await button(x.screen, NAME.done).first().click(); await readsWhy(x); expect(await status(x)).toBe('todo'); });
};

const find: Steps = async (x) => {
  await x.go('/issues?view=all');
  await x.step('both', async () => { await x.see(x.task.title); await x.see(x.other.title); });
  await x.step('one', async () => { await search(x).fill('printer'); await expect(x.main.getByText(x.task.title, visible)).toHaveCount(0); await x.see(x.other.title); });
  await x.step('back', async () => { await search(x).fill(''); await x.see(x.task.title); });
};
const openAndBack: Steps = async (x) => {
  await x.go('/issues?view=all');
  await x.step('list', () => x.see(x.other.title));
  await x.step('open', async () => { await x.main.getByRole('link', { name: new RegExp(x.other.title) }).first().click(); await x.browser.waitForURL(new RegExp(x.other.identifier)); await x.see(x.other.title); });
  await x.step('back', async () => { await x.browser.back(); await x.see(x.task.title); });
};

const mine: Steps = async (x) => {
  await x.go('/issues?view=mine');
  await x.step('mine', () => x.see(x.task.title));
  await x.step('one', async () => { await search(x).fill('printer'); await expect(x.main.getByText(x.task.title, visible)).toHaveCount(0); });
};
const nothingOfMine: Steps = async (x) => {
  await x.go('/issues?view=mine');
  await x.step('nothing of mine', async () => { await x.see(NAME.nothingOfMine); await expect(x.main.getByText(x.task.title, visible)).toHaveCount(0); });
};

// ---- the list: views, a filter, the archive, old addresses
const view = async (x: X, name: string) => { await button(x.main, NAME.view).click(); await x.screen.getByRole('menuitem', { name: new RegExp(`^${name}`) }).click(); };
const gone = (x: X, text: string) => expect(x.main.getByText(text, visible)).toHaveCount(0);
const views: Steps = async (x) => {
  await x.go('/issues?view=all');
  await x.step('All', async () => { await x.see(x.task.title); await x.see(x.other.title); });
  await x.step('Done', async () => { await view(x, 'Done'); await x.see(x.other.title); await gone(x, x.task.title); });
  await x.step('Active', async () => { await view(x, 'Active'); await x.see(x.task.title); await gone(x, x.other.title); });
  await x.step('open one and go back', async () => {
    await x.main.getByRole('link', { name: new RegExp(x.task.title) }).first().click(); await x.browser.waitForURL(new RegExp(x.task.identifier)); await x.browser.back();
    await expect(x.main.getByRole('button', { name: /Active$/ }).first()).toBeVisible(); await x.see(x.task.title); await gone(x, x.other.title);
  });
  await x.step('Backlog, nothing in it', async () => { await view(x, 'Backlog'); await x.see(NAME.noMatch); });
  expect((await x.stored(`/api/issues/${x.other.id}`)).status).toBe('done');
};
const filter: Steps = async (x) => {
  const backlog = x.screen.getByRole('checkbox', { name: 'Backlog', exact: true }).first();
  const open = async (name: string | RegExp) => { await button(x.main, name).first().click(); await expect(x.screen.getByText('Backlog', { exact: true, ...visible }).first()).toBeVisible(); };
  await x.go('/issues?view=all');
  await x.step('all', async () => { await x.see(x.task.title); await x.see(x.other.title); });
  await x.step('what one can choose', async () => { await open(NAME.filter); await expect(backlog).not.toBeChecked(); });
  await x.step('the backlog chosen', async () => { await backlog.click(); await expect(backlog).toBeChecked(); });
  await x.step('only the backlog', async () => { await x.browser.keyboard.press('Escape'); await x.see(x.other.title); await gone(x, x.task.title); });
  await x.step('still chosen', async () => { await open(NAME.filterOn); await expect(backlog).toBeChecked(); });
  await x.step('taken off', async () => { await backlog.click(); await expect(backlog).not.toBeChecked(); await x.browser.keyboard.press('Escape'); await x.see(x.task.title); await x.see(x.other.title); });
  expect((await x.stored(`/api/issues/${x.other.id}`)).status).toBe('backlog');
};
const oldAddress: Steps = async (x) => {
  for (const [old, now] of [['backlog', 'Backlog'], ['done', 'Done'], ['active', 'Active']]) await x.step(old, async () => { await x.go(`/issues/${old}`); await x.browser.waitForURL(new RegExp(`view=${old}`)); await expect(x.main.getByRole('button', { name: new RegExp(`${now}$`) }).first()).toBeVisible(); });
  await x.step('the open tasks', async () => { await x.see(x.task.title); await x.see(x.other.title); });
  expect(await titles(x)).toHaveLength(2);
};
const archive: Steps = async (x) => {
  let away = '', stays = '';
  await x.go('/issues?view=mine');
  await x.step('mine', async () => { await x.see(x.task.title); await x.see(x.other.title); });
  const words: string = await x.browser.evaluate(() => document.querySelector('main')!.innerText);
  [away, stays] = words.indexOf(x.other.title) < words.indexOf(x.task.title) ? [x.other.title, x.task.title] : [x.task.title, x.other.title];
  await x.step('one archived', async () => { await button(x.main, NAME.archive).first().click(); await gone(x, away); await x.see(stays); });
  await x.step('it stands under Archived', async () => { await view(x, 'Archived'); await x.see(away); await gone(x, stays); });
  await x.step('and still under All', async () => { await view(x, 'All tasks'); await x.see(away); await x.see(stays); });
  expect(await titles(x)).toHaveLength(2);
};

// ---- one task: the agent, its name and text, pause, cancel, subtask, plan
const one = (x: X) => x.stored(`/api/issues/${x.task.id}`);
const open = async (x: X) => { await x.go(`/issues/${x.task.identifier}`); await x.step('open', () => x.see(x.task.title)); };
const more = async (x: X, what: string) => { await button(x.main, NAME.more).first().click(); await button(x.screen, what).click(); };
const handOver: Steps = async (x) => {
  await open(x);
  await x.step('the agent chosen', async () => { await button(x.main, NAME.assignee).click(); await x.screen.getByRole('option', { name: new RegExp(`^${x.agent.name}`) }).click(); await expect(button(x.main, NAME.assignee)).toContainText(x.agent.name); });
  await x.step('words', async () => { await field(x).fill('Please do it by the plan.'); await expect(send(x)).toBeEnabled(); });
};
const agentDoes: Steps = async (x) => {
  await handOver(x);
  await x.step('stands, and the agent answers', async () => { await send(x).click(); await x.see('Please do it by the plan.'); await x.see('Execution finished with its initial plan.'); await x.see('output.md'); }, RECENT);
  await expect.poll(async () => { const t = await one(x); return [t.assigneeAgentId, t.status]; }).toEqual([x.agent.id, 'done']);
};
const agentRefused: Steps = async (x) => {
  await handOver(x);
  await x.step('refused, and says why', async () => { await send(x).click(); await readsWhy(x); });
  expect([(await one(x)).assigneeAgentId, (await comments(x)).length]).toEqual([null, 0]);
};
const NEW_NAME = 'Review the letter to new members', NEW_TEXT = 'Two pages, friendly, with the opening hours.';
const rename: Steps = async (x) => {
  const editor = (group: string) => x.main.getByRole('group', { name: group }).getByRole('textbox', visible).first();
  await open(x);
  await x.step('a new name', async () => { await button(x.main, NAME.edit).click(); await x.screen.getByRole('menuitem', { name: NAME.subject }).click(); await editor('Task subject').fill(NEW_NAME); await editor('Task subject').press('Enter'); await expect.poll(async () => (await one(x)).title).toBe(NEW_NAME); await x.see(NEW_NAME); });
  await x.step('a text', async () => { await button(x.main, NAME.body).first().click(); await x.main.getByRole('textbox', { name: 'Task body' }).fill(NEW_TEXT); await expect.poll(async () => (await one(x)).description).toBe(NEW_TEXT); }, 'main [role=status]');
  await x.step('both after a reload', async () => { await x.browser.reload(); await x.see(NEW_NAME); await x.see(NEW_TEXT); });
};
const rest = (x: X) => x.stored(`/api/issues/${x.task.id}/tree-control/state`);
const pauseAndGoOn: Steps = async (x) => {
  await open(x);
  await x.step('paused', async () => { await more(x, NAME.pause); await x.see(NAME.paused); await expect.poll(async () => !!(await rest(x)).activePauseHold).toBe(true); });
  await x.step('goes on', async () => { await button(x.main, NAME.resume).click(); await button(dialog(x), NAME.resumeWork).click(); await gone(x, NAME.paused); await expect(field(x)).toBeVisible(); await expect.poll(async () => !!(await rest(x)).activePauseHold).toBe(false); });
};
const pauseRefused: Steps = async (x) => {
  await open(x);
  await x.step('refused, and says why', async () => { await more(x, NAME.pause); await readsWhy(x); expect(!!(await rest(x)).activePauseHold).toBe(false); });
};
const cancel: Steps = async (x) => {
  await open(x);
  await x.step('cancelled', async () => { await button(x.main, NAME.status).first().click(); await button(x.screen, NAME.cancelled).first().click(); await expect.poll(() => status(x)).toBe('cancelled'); await expect(x.main.getByRole('button', { name: /current: Cancelled/ }).first()).toBeVisible(); });
  await x.step('no longer among the active', async () => { await x.go('/issues?view=active'); await x.see(x.other.title); await gone(x, x.task.title); });
};
const cancelRefused: Steps = async (x) => {
  await open(x);
  await x.step('refused, and says why', async () => { await button(x.main, NAME.status).first().click(); await button(x.screen, NAME.cancelled).first().click(); await readsWhy(x); expect(await status(x)).toBe('todo'); });
};
const SUBTASK = 'Check the opening hours';
const subtaskForm: Steps = async (x) => {
  await open(x);
  await x.step('what one can do', async () => { await button(x.main, NAME.more).first().click(); await expect(button(x.screen, NAME.subtask)).toBeVisible(); });
  await x.step('form', async () => { await button(x.screen, NAME.subtask).click(); await expect(dialog(x)).toContainText(x.task.identifier); });
  await x.step('filled in, for nobody', async () => { await dialog(x).getByRole('textbox').first().fill(SUBTASK); await button(dialog(x), NAME.assignee).click(); await x.screen.getByRole('option', { name: NAME.nobody }).click(); await expect(button(dialog(x), NAME.createSubtask)).toBeEnabled(); });
};
const children = async (x: X) => (await x.stored(`/api/companies/${x.company.id}/issues`)).filter((t: any) => t.parentId === x.task.id).map((t: any) => t.title);
const subtask: Steps = async (x) => {
  await subtaskForm(x);
  await x.step('made', async () => { await button(dialog(x), NAME.createSubtask).click(); await expect.poll(() => children(x)).toEqual([SUBTASK]); await expect(x.screen.getByRole('dialog')).toHaveCount(0); });
};
const subtaskRefused: Steps = async (x) => {
  await subtaskForm(x);
  await x.step('refused, and says why', async () => { await button(dialog(x), NAME.createSubtask).click(); await readsWhy(x); expect(await children(x)).toEqual([]); });
};
const planFirst: Steps = async (x) => {
  await open(x);
  await x.step('Plan mode', async () => { await button(x.main, NAME.add).click(); await x.screen.getByRole('menuitem', { name: NAME.plan }).or(x.screen.getByRole('button', { name: NAME.plan })).first().click(); await field(x).fill('Plan the letter first.'); });
  await x.step('sent as a plan', async () => { await send(x).click(); await x.see('Plan the letter first.'); await expect.poll(async () => (await one(x)).workMode).toBe('planning'); });
};
const set = (status: string) => async ({ maker, world }: Make) => { await maker.patch(`/api/issues/${world.other.id}`, { status }); return {}; };
const withPlan = async ({ maker, world }: Make) => { await maker.put(`/api/issues/${world.task.id}/documents/plan`, { title: 'Plan', format: 'markdown', body: 'Read it twice.' }); return {}; };

// A long walk through the list: views, order and search. By title, by number and by time the three tasks stand in three different
// orders, none of them another one backwards; so a column that does nothing, or not what it says, shows.
const threeOrders = async ({ maker, world }: Make) => {
  const third = await maker.post(`/api/companies/${world.company.id}/issues`, { title: `Paint the sign ${world.company.issuePrefix}`, status: 'todo' });
  for (const t of [world.task, third]) await maker.post(`/api/issues/${t.id}/comments`, { body: 'Looked at it.' });
  return { third };
};
const walk: Steps = async (x) => {
  const { third } = x.extra, all: Task[] = [x.task, x.other, third], name = (id: string) => all.find((t) => t.id === id)!.identifier;
  const rows = () => x.browser.evaluate((ids: string[]) => [...document.querySelectorAll('main [role=row]')].flatMap((r) => ids.filter((id) => new RegExp(`${id}(?!\\d)`).test(r.textContent ?? ''))), all.map((t) => t.identifier));
  // The number alone doesn't say what the person sees beside it. Match each title in its own row.
  const titles = async (shown: Task[] = all) => {
    for (const task of all) {
      if (shown.includes(task)) {
        const row = x.main.getByRole('row', visible).filter({ has: x.screen.getByText(task.identifier, { exact: true, ...visible }) });
        await expect(row.getByText(task.title, { exact: true, ...visible })).toBeVisible();
      } else await expect(x.main.getByText(task.title, visible)).toHaveCount(0);
    }
  };
  const sorted = (column: string) => x.browser.evaluate((c: string) => [...document.querySelectorAll('main [role=columnheader]')].find((h) => (h.textContent ?? '').trim() === c)?.getAttribute('aria-sort') ?? 'no such column', column);
  const active = (await x.stored(`/api/companies/${x.company.id}/issues`)).map((t: any) => [Date.parse(t.lastActivityAt ?? t.lastExternalCommentAt ?? t.updatedAt), t.id]).sort((a: any, b: any) => a[0] - b[0]);
  const ascending: Record<string, string[]> = { Task: [x.other, third, x.task].map((t) => t.identifier), 'Task ID': all.map((t) => t.identifier), 'Last updated': [x.other, x.task, third].map((t) => t.identifier) };
  expect(new Set(active.map((a: any) => a[0])).size).toBe(3); expect(active.map((a: any) => name(a[1]))).toEqual(ascending['Last updated']);
  await x.go('/issues?view=all');
  await x.step('list', async () => { await expect.poll(async () => (await rows()).sort()).toEqual(ascending['Task ID']); await titles(); });
  await x.step('board', async () => { await button(x.main, NAME.board).click(); await x.see(NAME.column); for (const t of all) await x.see(t.title); await expect(x.main.getByRole('columnheader')).toHaveCount(0); });
  await x.step('list again', async () => { await button(x.main, NAME.list).click(); await expect.poll(async () => (await rows()).length).toBe(3); await expect(x.main.getByText(NAME.column, visible)).toHaveCount(0); await titles(); });
  for (const [column, order] of Object.entries(ascending)) {
    expect(await sorted(column)).toBe('none');
    for (const [way, ids] of [['ascending', order], ['descending', [...order].reverse()]] as const)
      await x.step(`by ${column}, ${way}`, async () => { await x.main.getByRole('button', { name: `${column}: sort ${way}`, exact: true }).click(); await expect.poll(async () => [await sorted(column), ...await rows()]).toEqual([way, ...ids]); await titles(); });
  }
  for (const [word, found] of [['printer', x.other], ['welcome', x.task]] as const)
    await x.step(`search ${word}`, async () => { await search(x).fill(word); await expect.poll(rows).toEqual([found.identifier]); await titles([found]); });
  await x.step('search nothing', async () => { await search(x).fill('zzz'); await x.see(NAME.noMatch); expect(await rows()).toEqual([]); await titles([]); });
  await x.step('search empty', async () => { await search(x).fill(''); await expect.poll(rows).toEqual([...ascending['Last updated']].reverse()); await titles(); });
};

export default [
  { name: 'task: make one from the list', covers: [...COVERS.list, 'components/NewIssueDialog.tsx'], roles: { owner: make, operator: makeRefused, viewer: makeRefused } },
  { name: 'task: comment', covers: [...COVERS.one, 'components/task-chat/TaskChatComposer.tsx'], roles: { owner: comment, operator: comment, viewer: commentRefused } },
  // the wide page keeps this in a side panel: see the flows for a task's details
  { name: 'task: mark as done', covers: [...COVERS.one, 'components/StatusIcon.tsx'], sizes: ['phone'], roles: { owner: markDone, operator: markDone, viewer: markDoneRefused } },
  { name: 'task: search in the list', covers: COVERS.list, roles: { owner: find, operator: find, viewer: find } },
  { name: 'task: open from the list and go back', covers: ['pages/Issues.tsx', 'pages/CoordinatorTasks.tsx', 'components/TaskList.tsx', ...COVERS.one], roles: { owner: openAndBack, operator: openAndBack, viewer: openAndBack } },
  { name: 'task list: views', covers: [...COVERS.list, 'components/TaskViewsMenu.tsx', 'pages/CoordinatorTaskViews.tsx'], roles: { owner: views, operator: views, viewer: views }, prepare: set('done') },
  { name: 'task list: a filter', covers: [...COVERS.list, 'components/IssueFiltersPopover.tsx', 'components/IssueFilterPanel.tsx'], roles: { owner: filter, operator: filter, viewer: filter }, prepare: set('backlog') },
  { name: 'task list: old addresses', covers: ['App.tsx', 'lib/task-views.ts'], roles: { owner: oldAddress, viewer: oldAddress } },
  // on a phone one swipes, and this browser sends no real touches
  { name: 'task list: archive one of mine', covers: ['pages/Issues.tsx', 'pages/Inbox.tsx'], sizes: ['computer'], roles: { owner: archive } },
  { name: 'task: hand it to the agent', covers: [...COVERS.one, 'components/task-chat/TaskChatComposer.tsx'], roles: { owner: agentDoes, operator: agentRefused, viewer: agentRefused }, prepare: withPlan },
  { name: 'task: a new name and text', covers: COVERS.one, roles: { owner: rename, operator: rename } },
  { name: 'task: pause and go on', covers: [...COVERS.one, 'components/task-chat/TaskChatPausedTakeover.tsx'], roles: { owner: pauseAndGoOn, operator: pauseAndGoOn, viewer: pauseRefused } },
  { name: 'task: cancel', covers: [...COVERS.one, 'components/StatusIcon.tsx', 'hooks/useTaskCancellation.ts'], roles: { owner: cancel, operator: cancel, viewer: cancelRefused } },
  { name: 'task: add a subtask', covers: [...COVERS.one, 'components/NewIssueDialog.tsx'], roles: { owner: subtask, operator: subtask, viewer: subtaskRefused } },
  { name: 'task: plan first', covers: [...COVERS.one, 'components/task-chat/TaskChatComposer.tsx', 'components/task-chat/ComposerAddMenu.tsx'], roles: { owner: planFirst, operator: planFirst } },
  { name: 'inbox: open Mine', covers: ['pages/Issues.tsx', 'pages/Inbox.tsx'], roles: { owner: mine, operator: nothingOfMine, viewer: nothingOfMine } },
  { name: 'walk: tasks, views, order and search', covers: [...COVERS.list, 'components/KanbanBoard.tsx'], sizes: ['computer'], warms: true, roles: { administrator: walk }, prepare: threeOrders },
] satisfies PaperclipFlow[];
