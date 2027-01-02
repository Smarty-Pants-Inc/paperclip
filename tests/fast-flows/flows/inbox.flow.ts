// The Inbox and its question cards.
import { expect } from 'e2e';
import { LOOKS, button, readsWhy, visible, type Make, type PaperclipFlow, type Steps, type Task, type X } from '../product.ts';

const NAME = {
  search: 'Search decisions', nothing: "You're caught up.", inbox: /^Inbox/, close: 'Close…', archive: 'Archive for me', restore: /^Restore/, notHidden: 'Could not hide this card', view: 'View', archived: /^Archived/,
  submit: 'Submit answers', other: 'Other', ownAnswer: 'Type your answer', words: 'editable markdown', yes: 'Approve', no: 'Decline', history: 'History', hire: 'Approve hire', answeredBy: /Answered by/,
  expand: 'Expand decision', exclude: 'Exclude', excluded: 'Removed from queue', emptyQueue: 'This queue is empty.', seedingOn: 'Auto-seeding is on', seedingOff: 'Auto-seeding is off', turnOff: 'Disable', turnOn: 'Enable',
};
const COVERS = { inbox: ['pages/WhatNeedsMe.tsx', 'components/coordinator/CoordinatorNeedsYou.tsx'], card: ['components/coordinator/CoordinatorNeedsYou.tsx', 'components/AttentionInteractionResolver.tsx', 'components/IssueThreadInteractionCard.tsx'] };

const QUEUE = ['pages/DecisionQueuePage.tsx'];

// ---- the cards, asked by the administrator of the person in front of the screen; nobody can ask a viewer, who only sees them on a task
const COLOUR = 'Which colour should the badges have?', SIZE = 'How big should they be?', PRINT = 'Print 200 leaflets?';
const question = (id: string, prompt: string, options: string[]) => ({ id, prompt, selectionMode: 'single', required: true, options: options.map((label) => ({ id: label.toLowerCase(), label })) });
const card = ({ admin, world }: Pick<Make, 'admin' | 'world'>, task: Task, kind: string, title: string, payload: object) =>
  admin.post(`/api/issues/${task.id}/interactions`, { kind, title, continuationPolicy: 'none', ...(world.role === 'viewer' ? {} : { addresseeUserId: world.me.id }), payload: { version: 1, ...payload } });
const colour = (m: Make) => card(m, m.world.task, 'ask_user_questions', 'Badges', { questions: [question('colour', COLOUR, ['Blue', 'Green'])] });
const print = (m: Make) => card(m, m.world.other, 'request_confirmation', 'Leaflets', { prompt: PRINT, acceptLabel: NAME.yes, rejectLabel: NAME.no });
// a card on a viewer's own task is theirs
const forViewerToo = async (m: Make) => {
  if (m.world.role === 'viewer') await m.admin.patch(`/api/issues/${m.world.other.id}`, { assigneeUserId: m.world.me.id });
  return print(m);
};
const both = async (m: Make) => ({ colour: await colour(m), print: await print(m) });
const stored = async (x: X, c: { id: string; issueId: string }) => (await x.stored(`/api/issues/${c.issueId}/interactions`)).find((i: any) => i.id === c.id);
const status = async (x: X, c: { id: string; issueId: string }): Promise<string> => (await stored(x, c)).status;

const gone = (x: X, text: string) => expect(x.main.getByText(text, visible)).toHaveCount(0);
const choose = (x: X, name: string) => x.main.getByRole('radio', { name, exact: true, ...visible }).first().click();
const about = (x: X, text: string) => x.main.getByRole('article', visible).filter({ hasText: text });
// the number beside Inbox: in the menu on a wide page, in the bar at the bottom of a phone
const waiting = (x: X, n: number) => expect(x.screen.getByRole('link', { name: n ? new RegExp(`^Inbox\\D+${n}\\D`) : /^Inbox$/, ...visible }).first()).toBeVisible();

// ---- the Inbox
const look: Steps = async (x) => {
  const { colour, print } = x.extra;
  await x.go('/decisions');
  await x.step('two wait', async () => { await x.see(COLOUR); await x.see(PRINT); await x.see('2 decisions'); await waiting(x, 2); });
  await x.step('search a word', async () => { await x.main.getByRole('textbox', { name: NAME.search }).fill('leaflets'); await gone(x, COLOUR); await x.see(PRINT); });
  await x.step('search nothing', async () => { await x.main.getByRole('textbox', { name: NAME.search }).fill(''); await x.see(COLOUR); await x.see(PRINT); });
  expect([await status(x, colour), await status(x, print)]).toEqual(['pending', 'pending']);
};
const archive: Steps = async (x) => {
  const menu = async (item: string | RegExp) => { await button(x.main, NAME.close).first().click(); await x.screen.getByRole('menuitem', { name: item }).click(); };
  const inView = async (view: string) => (await x.mine(`/api/companies/${x.company.id}/attention?all=true&view=${view}`)).items.some((i: any) => i.subject.id === x.extra.print.id);
  await x.go('/decisions');
  await x.step('one waits', () => x.see(PRINT));
  await x.step('archived', async () => { await menu(NAME.archive); await gone(x, PRINT); await x.see(NAME.nothing); await expect.poll(() => inView('mine')).toBe(false); });
  await x.step('in the archive', async () => { await button(x.main, NAME.view).click(); await x.screen.getByRole('menuitem', { name: NAME.archived }).click(); await x.see(PRINT); });
  await x.step('taken back', async () => { await menu(NAME.restore); await expect.poll(() => inView('mine')).toBe(true); await x.go('/decisions'); await x.see(PRINT); });
  expect(await status(x, x.extra.print)).toBe('pending');
};
const archiveRefused: Steps = async (x) => {
  await x.go('/decisions');
  await x.step('one waits', () => x.see(PRINT));
  await x.step('refused, says why, and the card is back', async () => {
    await button(x.main, NAME.close).first().click();
    const [answer] = await Promise.all([x.browser.waitForResponse({ method: 'POST', url: '**/attention/**/close' }), x.screen.getByRole('menuitem', { name: NAME.archive }).click()]);
    expect(answer.status).toBe(403);
    await expect(x.screen.getByText(NAME.notHidden, visible).first()).toBeVisible(); await readsWhy(x); await x.see(PRINT);
  });
  await x.step('still there after a reload', async () => { await x.browser.reload(); await x.see(PRINT); });
  expect(await status(x, x.extra.print)).toBe('pending');
};
const behind: Steps = async (x) => {
  await x.go('/decisions');
  await x.step('one waits', () => x.see(PRINT));
  await x.step('its task', async () => { await x.main.getByRole('link', { name: new RegExp(x.other.title) }).first().click(); await x.browser.waitForURL(new RegExp(x.other.identifier)); await x.see(x.other.title); });
  await x.step('back', async () => { await x.browser.back(); await x.see(PRINT); });
  expect(await status(x, x.extra.print)).toBe('pending');
};
const nothing: Steps = async (x) => {
  await x.go('/decisions');
  await x.step('nothing waits', async () => { await x.see(NAME.nothing); await waiting(x, 0); });
  expect((await x.mine(`/api/companies/${x.company.id}/attention?all=true&view=mine`)).items).toEqual([]);
};

// ---- a question card
const choice: Steps = async (x) => {
  await x.go('/decisions');
  await x.step('two wait', async () => { await x.see(COLOUR); await waiting(x, 2); });
  await x.step('chosen', async () => { await choose(x, 'Green'); await expect(x.main.getByRole('radio', { name: 'Green', exact: true }).first()).toBeChecked(); });
  expect(await status(x, x.extra.colour)).toBe('pending');
  await x.step('answered', async () => {
    await button(x.main, NAME.submit).click();
    await expect.poll(async () => (await stored(x, x.extra.colour)).result?.answers).toEqual([{ questionId: 'colour', optionIds: ['green'] }]);
    await gone(x, COLOUR); await waiting(x, 1);
  });
  await x.step('in the history', async () => { await x.main.getByRole('link', { name: NAME.history }).click(); await x.see(NAME.answeredBy); });
};
const ownWords: Steps = async (x) => {
  await x.go('/decisions');
  await x.step('one waits', () => x.see(COLOUR));
  await x.step('own words', async () => { await choose(x, NAME.other); await x.main.getByPlaceholder(NAME.ownAnswer).tap(); await x.main.getByRole('textbox', { name: NAME.words, ...visible }).last().fill('Yellow, like the old ones'); await x.see('Yellow, like the old ones'); });
  await x.step('answered', async () => { await button(x.main, NAME.submit).click(); await expect.poll(async () => JSON.stringify((await stored(x, x.extra.colour)).result ?? '')).toContain('Yellow, like the old ones'); await x.see(NAME.nothing); await waiting(x, 0); });
};
const several: Steps = async (x) => {
  await x.go('/decisions');
  await x.step('two questions', async () => { await x.see(COLOUR); await x.see(SIZE); await expect(button(x.main, NAME.submit)).toBeDisabled(); });
  await x.step('one answer is not enough', async () => { await choose(x, 'Blue'); await expect(x.main.getByRole('radio', { name: 'Blue', exact: true })).toBeChecked(); await expect(button(x.main, NAME.submit)).toBeDisabled(); });
  await x.step('both answered at once', async () => {
    await choose(x, 'Small'); await button(x.main, NAME.submit).click();
    await expect.poll(async () => (await stored(x, x.extra.form)).result?.answers).toEqual([{ questionId: 'colour', optionIds: ['blue'] }, { questionId: 'size', optionIds: ['small'] }]);
    await x.see(NAME.nothing); await waiting(x, 0);
  });
};
const yes: Steps = async (x) => {
  await x.go('/decisions');
  await x.step('one waits', () => x.see(PRINT));
  await x.step('yes', async () => { await button(x.main, NAME.yes).click(); await expect.poll(() => status(x, x.extra.print)).toBe('accepted'); await gone(x, PRINT); await x.see(NAME.nothing); await waiting(x, 0); });
};
const no: Steps = async (x) => {
  await x.go('/decisions');
  await x.step('one waits', () => x.see(PRINT));
  await x.step('no', async () => { await button(x.main, NAME.no).click(); await expect.poll(() => status(x, x.extra.print)).toBe('rejected'); await gone(x, PRINT); await x.see(NAME.nothing); await waiting(x, 0); });
};
const link: Steps = async (x) => {
  const inFocus = () => x.browser.evaluate(() => (document.activeElement as HTMLElement | null)?.innerText ?? '');
  await x.go(`/decisions?decisionId=${x.extra.colour.id}`);
  await x.step('exactly that card', async () => { await x.see(PRINT); await expect.poll(inFocus).toContain(COLOUR); expect(await inFocus()).not.toContain(PRINT); });
  expect(await status(x, x.extra.colour)).toBe('pending');
};
// Answered in one place, every place shows it: here on the task, then in the Inbox and its history.
const onTheTask: Steps = async (x) => {
  await x.go(`/issues/${x.task.identifier}`);
  await x.step('on the task', async () => { await x.see(COLOUR); await waiting(x, 1); });
  await x.step('answered there', async () => { await choose(x, 'Blue'); await button(x.main, NAME.submit).click(); await expect.poll(() => status(x, x.extra.colour)).toBe('answered'); await waiting(x, 0); });
  await x.step('no longer in the Inbox', async () => { await x.go('/decisions'); await x.see(NAME.nothing); });
  await x.step('in the history', async () => { await x.main.getByRole('link', { name: NAME.history }).click(); await x.see(NAME.answeredBy); await x.see(new RegExp(x.task.title)); });
};
const onTheTaskRefused: Steps = async (x) => {
  await x.go(`/issues/${x.task.identifier}`);
  await x.step('on the task', () => x.see(COLOUR));
  await x.step('refused, and says why', async () => { await choose(x, 'Blue'); await button(x.main, NAME.submit).click(); await readsWhy(x); await x.see(COLOUR); expect(await status(x, x.extra.colour)).toBe('pending'); });
};

const hire: Steps = async (x) => {
  const { agent, approval } = x.extra;
  const state = async () => {
    const a = await x.stored(`/api/agents/${agent.id}`);
    const listed = (await x.stored(`/api/companies/${x.company.id}/agents`)).find((row: any) => row.id === agent.id && row.name === 'Gamma');
    return [(await x.stored(`/api/approvals/${approval.id}`)).status, a.status, listed?.status, a.lifecycleState];
  };
  await x.go('/decisions');
  await x.step('a new agent waits', async () => { await x.see('Gamma'); await x.see('1 decision'); expect((await state()).slice(0, 3)).toEqual(['pending', 'pending_approval', 'pending_approval']); });
  await x.step('yes', async () => { await button(x.main, NAME.hire).click(); await x.see(NAME.nothing); await expect.poll(state).toEqual(['approved', 'idle', 'idle', 'ready']); });
  await x.step('it is among all agents', async () => { await x.go('/agents/all'); await x.see('Gamma'); });
  await x.step('it is among the active agents', async () => { await x.go('/agents/active'); await x.see('Gamma'); });
  await x.step('its own page', async () => { await x.main.getByRole('link', { name: /Gamma/ }).first().click(); await expect(x.main.getByRole('heading', { name: 'Gamma' }).first()).toBeVisible(); await expect(button(x.main, NAME.hire)).toHaveCount(0); });
};
const waitingHire = async ({ admin, me, world }: Make) => {
  await admin.patch(`/api/companies/${world.company.id}`, { requireBoardApprovalForNewAgents: true });
  return me.post(`/api/companies/${world.company.id}/agent-hires`, { name: 'Gamma', appearance: LOOKS, adapterType: 'process', adapterConfig: { command: process.execPath, args: ['-e', ''] } });
};

const asked = (does: Steps) => ({ owner: does, operator: does });
// ---- a queue of its own for one kind of cards; no menu leads there
const queue = async (x: X) => (await x.stored(`/api/companies/${x.company.id}/decision-queues`)).find((q: any) => q.key === 'questions');
const queued = async (x: X): Promise<string[]> => (await x.stored(`/api/companies/${x.company.id}/decision-queues/questions/items`)).map((i: any) => i.sourceId);
const answerInQueue: Steps = async (x) => {
  await x.go('/decisions/queues/questions');
  await x.step('one waits', () => x.see('Badges'));
  await x.step('answered, and gone', async () => { await button(x.main, NAME.expand).first().click(); await choose(x, 'Blue'); await button(x.main, NAME.submit).click(); await gone(x, 'Badges'); await x.see(NAME.emptyQueue); });
  expect(await status(x, x.extra)).toBe('answered');
};
const exclude: Steps = async (x) => {
  await x.go('/decisions/queues/questions');
  await x.step('one waits', () => x.see('Badges'));
  await x.step('taken out, with a reason', async () => { await button(x.main, NAME.exclude).click(); const ask = x.screen.getByRole('dialog', visible); await ask.getByRole('textbox').fill('We print in black'); await button(ask, NAME.exclude).click(); await expect(x.screen.getByText(NAME.excluded, visible).first()).toBeVisible(); await x.see(NAME.emptyQueue); });
  expect(await queued(x)).toEqual([]); expect(await status(x, x.extra)).toBe('pending');
};
const seeding: Steps = async (x) => {
  await x.go('/decisions/queues/questions');
  await x.step('on', async () => { await x.see(NAME.seedingOn); await x.see('Badges'); });
  await x.step('off', async () => { await button(x.main, NAME.turnOff).click(); await x.see(NAME.seedingOff); expect((await queue(x)).seedRulesEnabled).toBe(false); });
  // only a card that comes now can show it
  const later = await card({ admin: x.admin, world: x }, x.other, 'ask_user_questions', 'Paper', { questions: [question('paper', 'Which paper should we take?', ['Thin', 'Thick'])] });
  await x.step('a new card is in the Inbox', async () => { await x.go('/decisions'); await x.browser.reload(); await x.see('Which paper should we take?'); });
  await x.step('and not in the queue', async () => { await x.go('/decisions/queues/questions'); await x.browser.reload(); await x.see('Badges'); await gone(x, 'Paper'); expect(await queued(x)).toEqual([x.extra.id]); });
  await x.step('on again, and it comes', async () => { await button(x.main, NAME.turnOn).click(); await x.see(NAME.seedingOn); await x.browser.reload(); await x.see('Paper'); await x.see('Badges'); await expect.poll(async () => (await queued(x)).sort()).toEqual([x.extra.id, later.id].sort()); });
};
// the first look at a queue makes it
const openedQueue = async (m: Make) => { const c = await colour(m); await m.me.get(`/api/companies/${m.world.company.id}/attention?all=true&queue=questions`); return c; };
// ... and one that doesn't fill itself
const closedQueue = async (m: Make) => { const c = await openedQueue(m); await m.maker.patch(`/api/companies/${m.world.company.id}/decision-queues/questions`, { seedRulesEnabled: false }); return c; };

export default [
  { name: 'inbox: what waits, and a search', covers: [...COVERS.inbox, 'components/ToolbarSearch.tsx'], roles: asked(look), prepare: both },
  { name: 'inbox: archive a card and take it back', covers: [...COVERS.inbox, 'components/AttentionCloseMenu.tsx', 'hooks/useAttentionViews.ts'], roles: { ...asked(archive), viewer: archiveRefused }, prepare: async (m: Make) => ({ print: await forViewerToo(m) }) },
  { name: 'inbox: the task behind a card', covers: [...COVERS.inbox, 'components/coordinator/NeedsYouCardParts.tsx'], roles: asked(behind), prepare: async (m: Make) => ({ print: await print(m) }) },
  { name: 'inbox: nothing is left', covers: COVERS.inbox, roles: { ...asked(nothing), viewer: nothing } },
  { name: 'card: choose an answer', covers: [...COVERS.card, 'components/DecisionHistoryPanel.tsx'], roles: asked(choice), prepare: both },
  { name: 'card: an answer in own words', covers: COVERS.card, roles: asked(ownWords), prepare: async (m: Make) => ({ colour: await colour(m) }) },
  { name: 'card: several questions', covers: COVERS.card, roles: asked(several), prepare: async (m: Make) => ({ form: await card(m, m.world.task, 'ask_user_questions', 'Badges', { questions: [question('colour', COLOUR, ['Blue', 'Green']), question('size', SIZE, ['Small', 'Large'])] }) }) },
  { name: 'card: say yes', covers: COVERS.card, roles: asked(yes), prepare: async (m: Make) => ({ print: await print(m) }) },
  { name: 'card: say no', covers: COVERS.card, roles: asked(no), prepare: async (m: Make) => ({ print: await print(m) }) },
  { name: 'card: a link opens that card', covers: COVERS.card, roles: asked(link), prepare: both },
  { name: 'card: answer it on its task', covers: ['components/coordinator/CoordinatorNeedsYou.tsx', 'pages/IssueDetail.tsx', 'components/task-chat/TaskChatInteractionCard.tsx', 'components/task-chat/TaskChatCompactInteractionCard.tsx'], roles: { ...asked(onTheTask), viewer: onTheTaskRefused }, prepare: async (m: Make) => ({ colour: await colour(m) }) },
  { name: 'card: a new agent waits for a yes', covers: ['components/coordinator/CoordinatorNeedsYou.tsx', 'components/AttentionQueueRow.tsx'], roles: { owner: hire }, prepare: waitingHire },
  { name: 'queue: answer what waits', covers: QUEUE, sizes: ['computer'], roles: { owner: answerInQueue, operator: answerInQueue }, prepare: openedQueue },
  { name: 'queue: take a card out', covers: QUEUE, sizes: ['computer'], roles: { owner: exclude, operator: exclude }, prepare: closedQueue },
  { name: 'queue: no new cards by itself', covers: QUEUE, sizes: ['computer'], roles: { owner: seeding, operator: seeding }, prepare: openedQueue },
] satisfies PaperclipFlow[];
