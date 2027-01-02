// The chat with an agent.
import { randomUUID } from 'node:crypto';
import fs from 'node:fs';
import os from 'node:os';
import path from 'node:path';
import { expect } from 'e2e';
import { LOOKS, button, readsWhy, visible, type Make, type PaperclipFlow, type Steps, type X } from '../product.ts';

const NAME = {
  message: 'editable markdown', send: 'Send', empty: 'No messages yet.',
  works: 'Receiving agent output', sendLater: 'Send, after this reply', edit: 'Edit message', remove: 'Delete message', now: 'Stop this reply and answer this message now', stop: 'Stop', save: /^Save|^Send|^Update/, openPicture: 'Open badge.png', openPlan: /^Open The letter/, submit: 'Submit answers',
};
const COVERS = ['pages/AgentChat.tsx', 'pages/IssueDetail.tsx', 'components/TaskChatThread.tsx', 'components/task-chat/TaskChatComposer.tsx'];
const field = (x: X) => x.screen.getByRole('textbox', { name: NAME.message, ...visible }).last();
const send = async (x: X, words: string) => { await field(x).fill(words); await button(x.screen, NAME.send).last().click(); };

// After a reload, the line above a chat says only "Chat" for half a minute, and then whose it is: the pictures leave it out.
const ABOVE = '[data-slot=breadcrumb],h1:not(main h1)';
const step = (x: X, what: string, does: () => Promise<unknown>, chance = ABOVE) => x.step(what, does, chance);
// the bubbles on the screen, with who speaks in each; what still stands in the field is none
const bubbles = (x: X): Promise<string[]> => x.browser.evaluate(() => [...document.querySelectorAll<HTMLElement>('main [data-conversation-message]')].filter((b) => b.offsetParent).map((b) => `${b.dataset.conversationMessage}: ${/(Reply generation \d+: )?Hello Alpha/.exec(b.innerText)?.[0] ?? b.innerText}`));
const chatOf = (x: X) => x.mine(`/api/companies/${x.company.id}/chats/${x.agent.id}`);
const talk: Steps = async (x) => {
  await x.go(`/chats/${x.agent.id}`);
  await step(x, 'empty', () => x.see(NAME.empty));
  expect(await chatOf(x)).toBe(null);
  await step(x, 'message', async () => {
    await send(x, 'Hello Alpha'); await expect.poll(async () => (await bubbles(x))[0]).toBe('human: Hello Alpha');
    await x.see('Hello Alpha');
  });
  const both = ['human: Hello Alpha', 'agent: Reply generation 0: Hello Alpha'];
  await step(x, 'answer', async () => { await expect.poll(() => bubbles(x)).toEqual(both); await x.see(/Reply generation 0: Hello Alpha/); });
  await step(x, 'the same after a reload', async () => { await x.browser.reload(); await expect.poll(() => bubbles(x)).toEqual(both); });
  expect((await x.stored(`/api/issues/${(await chatOf(x)).id}/comments?order=asc`)).map((c: any) => [c.body, c.authorUserId, c.authorAgentId])).toEqual([['Hello Alpha', x.me.id, null], ['Reply generation 0: Hello Alpha', null, x.agent.id]]);
};
const refused: Steps = async (x) => {
  await x.go(`/chats/${x.agent.id}`);
  await step(x, 'empty', () => x.see(NAME.empty));
  await step(x, 'refused, and says why', async () => { await send(x, 'Hello Alpha'); await readsWhy(x); expect(await bubbles(x)).toEqual([]); expect(await chatOf(x)).toBe(null); expect((await x.stored(`/api/companies/${x.company.id}/heartbeat-runs`)).length).toBe(0); });
};

// ---- while the agent works. The test agent does what the message tells it: "hold" works until it is stopped, "delayed" until a file is there.
const tell = (action: string, more: object = {}) => JSON.stringify({ action, ...more });
const says = (x: X, words: string | RegExp) => x.main.getByText(words, visible);
const words = async (x: X): Promise<string[]> => (await x.stored(`/api/issues/${x.extra.chat.id}/comments?order=asc`)).map((c: any) => c.body);
const runs = async (x: X): Promise<any[]> => x.stored(`/api/companies/${x.company.id}/heartbeat-runs`);
const HOLDS = 'Provider is streaming and ready to stop.';
const hold: Steps = async (x) => {
  await x.go(`/chats/${x.agent.id}`);
  await step(x, 'the agent works', async () => { await send(x, tell('hold')); await x.see(HOLDS); await expect(button(x.main, NAME.stop).last()).toBeVisible(); });
};
const waits = async (x: X, text: string) => { await field(x).fill(text); await button(x.screen, NAME.sendLater).last().click(); await expect(says(x, text)).toHaveCount(1); await expect(button(x.main, NAME.edit).last()).toBeVisible(); };
const stopIt = async (x: X) => { await button(x.main, NAME.stop).last().click(); await expect(button(x.main, NAME.stop)).toHaveCount(0); await expect.poll(async () => (await runs(x)).filter((r) => ['queued', 'running'].includes(r.status)).length).toBe(0); };

const reload: Steps = async (x) => {
  const until = path.join(os.tmpdir(), `flow-${x.prefix}`), first = 'Turn started before feature disable.', last = 'Active turn settled after feature disable.', mine = tell('delayed', { until });
  fs.rmSync(until, { force: true });
  await x.go(`/chats/${x.agent.id}`);
  await step(x, 'the answer has begun', async () => { await send(x, mine); await x.see(first); });
  await step(x, 'reloaded, each once', async () => { await x.browser.reload(); await expect(says(x, first)).toHaveCount(1); await expect(says(x, mine)).toHaveCount(1); });
  await step(x, 'it goes on, each once', async () => { fs.writeFileSync(until, ''); await expect(says(x, last)).toHaveCount(1); await expect(says(x, first)).toHaveCount(1); await expect(says(x, mine)).toHaveCount(1); await expect(says(x, NAME.works)).toHaveCount(0); });
  expect(await words(x)).toEqual([mine, first, last]);
};
const waiting: Steps = async (x) => {
  await hold(x);
  await step(x, 'a second one waits', () => waits(x, 'And the prices?'));
  await step(x, 'changed', async () => {
    await button(x.main, NAME.edit).last().click(); await expect(field(x)).toContainText('And the prices?'); await field(x).press('Control+a'); await x.browser.keyboard.type('And the opening hours?'); await expect(field(x)).toHaveText('And the opening hours?'); await x.main.getByRole('button', { name: NAME.save, ...visible }).last().click();
    await expect(says(x, 'And the opening hours?')).toHaveCount(1); await expect(says(x, 'And the prices?')).toHaveCount(0);
    await expect.poll(() => words(x)).toContain('And the opening hours?');
  });
  await step(x, 'taken back', async () => { await button(x.main, NAME.remove).last().click(); await expect(says(x, 'And the opening hours?')).toHaveCount(0); await expect.poll(async () => (await words(x)).filter((w) => /^And the/.test(w))).toEqual([]); });
  await stopIt(x);
};
// What the server says about a stopped answer comes bit by bit, over half a minute, above the chat and below it: no picture of them.
const THREAD = 'main [data-mobile-chrome-scroll]', AFTER_STOP = `${ABOVE},main`;
const now: Steps = async (x) => {
  await hold(x);
  await step(x, 'a second one waits', () => waits(x, 'And the prices?'));
  // the test agent is a plain program: the server doesn't start it again by itself after it was stopped, so no answer follows here
  await step(x, 'the answer ends, the message is on its way', async () => {
    await button(x.main, NAME.now).last().click();
    await expect.poll(async () => (await runs(x)).map((r) => r.status)).toEqual(['cancelled']);
    await expect(says(x, 'And the prices?')).toHaveCount(1); await expect(button(x.main, NAME.edit)).toHaveCount(0);
  }, AFTER_STOP);
  expect((await words(x)).filter((w) => w === 'And the prices?')).toHaveLength(1);
};
const stop: Steps = async (x) => {
  await hold(x);
  await step(x, 'stopped', async () => { await stopIt(x); expect((await runs(x)).map((r) => r.status)).toEqual(['cancelled']); }, AFTER_STOP);
  // the test agent is a plain program: the server doesn't start it again by itself after a stop, so no answer follows here
  await step(x, 'one can write again', async () => { await send(x, 'Once more, please'); await expect(says(x, 'Once more, please')).toHaveCount(1); await expect.poll(async () => (await words(x)).filter((w) => w === 'Once more, please').length).toBe(1); }, AFTER_STOP);
};
// after a file was chosen, the field is sometimes tall and sometimes flat
const FIELD = '[data-testid="task-chat-composer-dock"]';
const picture: Steps = async (x) => {
  const PNG = Buffer.from('iVBORw0KGgoAAAANSUhEUgAAAAEAAAABCAYAAAAfFcSJAAAADUlEQVR42mNk+M9QDwADhgGAWjR9awAAAABJRU5ErkJggg==', 'base64');
  await x.go(`/chats/${x.agent.id}`);
  await step(x, 'chosen', async () => { await x.see(NAME.empty); await x.browser.locator('main input[type=file]').last().setInputFiles({ name: 'badge.png', mimeType: 'image/png', buffer: PNG }); await expect(x.main.getByRole('img', visible).last()).toBeVisible(); });
  await step(x, 'sent with the message', async () => { await send(x, 'Like this one?'); await expect(says(x, /Reply generation \d+: Like this one\?/).first()).toBeVisible(); await expect(button(x.main, NAME.openPicture).first()).toBeVisible(); }, `${ABOVE},${FIELD}`);
  await step(x, 'it opens', async () => { await button(x.main, NAME.openPicture).first().click(); await expect(x.screen.getByRole('dialog', visible).getByRole('img', { name: /badge/ }).first()).toBeVisible(); await x.browser.keyboard.press('Escape'); await expect(x.screen.getByRole('dialog')).toHaveCount(0); }, `${ABOVE},${FIELD}`);
  expect((await x.stored(`/api/issues/${x.extra.chat.id}/attachments`)).map((a: any) => a.originalFilename)).toEqual(['badge.png']);
};
const document_: Steps = async (x) => {
  await x.go(`/chats/${x.agent.id}`);
  await step(x, 'the agent writes a plan', async () => { await send(x, tell('plan', { text: '# The letter\n\nTwo pages, friendly.' })); await x.see('The draft plan is ready for discussion.'); });
  await step(x, 'it opens beside the chat', async () => { await x.main.getByRole('link', { name: NAME.openPlan }).first().click(); await expect(x.screen.getByText('Two pages, friendly.', visible).last()).toBeVisible(); });
  expect((await x.stored(`/api/issues/${x.extra.chat.id}/documents/plan`)).body).toContain('Two pages, friendly.');
};
const inView = (x: X, text: string) => x.browser.evaluate((t: string) => [...document.querySelectorAll('main p')].some((p) => p.textContent === t && p.getBoundingClientRect().top >= 0 && p.getBoundingClientRect().bottom <= innerHeight), text);
const atTop = (x: X) => x.browser.evaluate(() => document.querySelector('main [data-mobile-chrome-scroll]')!.scrollTop === 0);
const long: Steps = async (x) => {
  await x.go(`/chats/${x.agent.id}`);
  await step(x, 'at the newest', async () => { await expect.poll(() => inView(x, 'History message 64')).toBe(true); expect(await inView(x, 'History message 30')).toBe(false); });
  await step(x, 'scrolled up to the older ones', async () => {
    const box = (await x.main.boundingBox())!;
    await x.browser.mouse.move(box.x + box.width / 2, box.y + 200);
    await expect.poll(async () => { await x.browser.mouse.wheel(0, -3000); return await inView(x, 'History message 00') && await atTop(x); }).toBe(true);
  });
  if (x.size === 'phone') await step(x, 'meanwhile the bar has given way', () => expect.poll(() => x.browser.evaluate(() => document.querySelector('nav[aria-label="Mobile navigation"]')!.hasAttribute('inert'))).toBe(true));
  expect((await x.stored(`/api/issues/${x.extra.chat.id}/comments?limit=100`)).length).toBe(66);
};
// a question of the agent's: that it comes, and that it can be answered. Each takes a run of the agent, so each is a flow of its own.
const ASKS = 'Please choose an audience.', cards = (x: X) => x.stored(`/api/issues/${x.extra.chat.id}/interactions`);
const waitsForAnswer = async (x: X) => { await x.see(ASKS); await expect(x.main.getByRole('radio', { name: 'Book club' }).first()).toBeVisible(); await expect(button(x.main, NAME.submit)).toBeVisible(); };
// the card pushes the chat up, and how far depends on what came first
const toTheEnd = (x: X) => x.browser.evaluate(() => { const e = document.querySelector('main [data-mobile-chrome-scroll]')!; e.scrollTop = e.scrollHeight; return null; });
const asks: Steps = async (x) => {
  await x.go(`/chats/${x.agent.id}`);
  await step(x, 'the agent asks', async () => { await send(x, tell('question')); await waitsForAnswer(x); }, `${ABOVE},${THREAD}`);
  await step(x, 'read to the end', () => toTheEnd(x));
  expect((await cards(x)).map((i: any) => [i.kind, i.status])).toEqual([['ask_user_questions', 'pending']]);
};
const answers: Steps = async (x) => {
  await x.go(`/chats/${x.agent.id}`);
  await step(x, 'the question is there', () => waitsForAnswer(x));
  const book = x.main.getByRole('radio', { name: 'Book club' }).first();
  await step(x, 'chosen', async () => { await book.click(); await expect(book).toBeChecked(); await expect(button(x.main, NAME.submit)).toBeEnabled(); });
  await step(x, 'answered', async () => { await button(x.main, NAME.submit).click(); await x.see(/Clarification received/); await expect(button(x.main, NAME.submit)).toHaveCount(0); });
  expect((await cards(x)).map((i: any) => [i.status, i.result.answers[0].optionIds])).toEqual([['answered', ['book']]]);
};
// an operator may not write to somebody else's agent, but has one of their own
const ownAgent: Steps = async (x) => {
  await x.go('/dashboard');
  await step(x, 'its chat is empty', async () => { await expect(x.main).toContainText('Mine'); await x.go(`/chats/${x.extra.agent.id}`); await x.see(NAME.empty);  });
  await step(x, 'a message and its answer', async () => { await send(x, 'Hello, mine'); await expect(says(x, /Reply generation \d+: Hello, mine/).first()).toBeVisible(); });
  expect((await words(x)).map((w) => w.replace(/^Reply generation \d+: /, ''))).toEqual(['Hello, mine', 'Hello, mine']);
};
const own = async ({ me, admin, world }: Make) => {
  const { adapterConfig } = await admin.get(`/api/agents/${world.agent.id}`);
  const agent = await me.post(`/api/companies/${world.company.id}/agents`, { name: 'Mine', appearance: LOOKS, adapterType: 'process', adapterConfig, runtimeConfig: { heartbeat: { enabled: false, wakeOnDemand: true } } });
  return { agent, chat: await me.post(`/api/companies/${world.company.id}/chats/${agent.id}`) };
};
const chat = async ({ me, world }: Make) => ({ chat: await me.post(`/api/companies/${world.company.id}/chats/${world.agent.id}`) });
// a chat in which the agent has done what it was told: `n` messages stand in it then, with the one that told it
const after = (action: string, n: number) => async (m: Make) => {
  const { chat: c } = await chat(m);
  await m.me.post(`/api/issues/${c.id}/comments`, { body: tell(action), clientRequestId: randomUUID() });
  for (let k = 0; k < 600; k++) { if ((await m.me.get(`/api/issues/${c.id}/comments?limit=100`)).length >= n) return { chat: c }; await new Promise((go) => setTimeout(go, 200)); }
  throw new Error(`the agent did not finish "${action}"`);
};

export default [
  { name: 'chat: a message and its answer', covers: COVERS, roles: { owner: talk, operator: refused, viewer: refused } },
  { name: 'chat: reload while the answer runs', covers: COVERS, roles: { owner: reload }, prepare: chat },
  { name: 'chat: change a waiting message, take it back', covers: [...COVERS, 'components/task-chat/TaskChatWaitingMessageActions.tsx'], roles: { owner: waiting }, prepare: chat },
  { name: 'chat: send a waiting message now', covers: [...COVERS, 'components/task-chat/TaskChatWaitingMessageActions.tsx'], roles: { owner: now }, prepare: chat },
  { name: 'chat: stop the answer', covers: COVERS, roles: { owner: stop }, prepare: chat },
  { name: 'chat: a picture with a message', covers: [...COVERS, 'components/task-chat/ComposerImageAttachments.tsx', 'components/ImageGalleryModal.tsx'], roles: { owner: picture }, prepare: chat },
  { name: 'chat: a document opens beside it', covers: [...COVERS, 'components/task-side-panel/TaskDocumentPanel.tsx'], roles: { owner: document_ }, prepare: chat },
  { name: 'chat: a long one', covers: ['pages/AgentChat.tsx', 'pages/IssueDetail.tsx', 'components/TaskChatThread.tsx', 'components/task-chat/TaskMessageScroller.tsx', 'hooks/useConversationHistoryPages.ts', 'hooks/useMobileNavVisibility.ts'], roles: { owner: long }, prepare: after('history', 66) },
  { name: 'chat: the agent asks a question', covers: [...COVERS, 'components/task-chat/InteractionQuestionForm.tsx'], roles: { owner: asks }, prepare: chat },
  { name: "chat: answer the agent's question", covers: [...COVERS, 'components/task-chat/InteractionQuestionForm.tsx'], roles: { owner: answers }, prepare: after('question', 2) },
  { name: "chat: with an agent of one's own", covers: COVERS, roles: { operator: ownAgent }, prepare: own },
] satisfies PaperclipFlow[];
