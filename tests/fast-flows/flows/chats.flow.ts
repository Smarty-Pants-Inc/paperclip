// The chat with an agent.
import { randomUUID } from 'node:crypto';
import fs from 'node:fs';
import os from 'node:os';
import path from 'node:path';
import { expect } from 'e2e';
import { button, history, readsWhy, visible, type Make, type PaperclipFlow, type Steps, type X } from '../product.ts';

const NAME = {
  message: 'editable markdown', send: 'Send', empty: 'No messages yet.',
  up: 'Move message up', more: 'See more', less: 'See less',
  sendLater: 'Send, after this reply', edit: 'Edit message', remove: 'Delete message', now: 'Stop this reply and answer this message now', stop: 'Stop', save: /^Save|^Send|^Update/, openPicture: 'Open badge.png', openPlan: /^Open The letter/, submit: 'Submit answers',
};
const COVERS = ['pages/AgentChat.tsx', 'pages/IssueDetail.tsx', 'components/TaskChatThread.tsx', 'components/task-chat/TaskChatComposer.tsx'];
const field = (x: X) => x.screen.getByRole('textbox', { name: NAME.message, ...visible }).last();
const send = async (x: X, words: string) => { await field(x).fill(words); await button(x.screen, NAME.send).last().click(); };

// the bubbles on the screen, with who speaks in each; what still stands in the field is none
const bubbles = (x: X): Promise<string[]> => x.browser.evaluate(() => [...document.querySelectorAll<HTMLElement>('main [data-conversation-message]')].filter((b) => b.offsetParent).map((b) => `${b.dataset.conversationMessage}: ${/(Reply generation \d+: )?Hello Alpha/.exec(b.innerText)?.[0] ?? b.innerText}`));
const chatOf = (x: X) => x.mine(`/api/companies/${x.company.id}/chats/${x.agent.id}`);
const talk: Steps = async (x) => {
  await x.go(`/chats/${x.agent.id}`);
  await x.step('empty', () => x.see(NAME.empty));
  expect(await chatOf(x)).toBe(null);
  await x.step('message', async () => {
    await send(x, 'Hello Alpha'); await expect.poll(async () => (await bubbles(x))[0]).toBe('human: Hello Alpha');
    await x.see('Hello Alpha');
  });
  const both = ['human: Hello Alpha', 'agent: Reply generation 0: Hello Alpha'];
  await x.step('answer', async () => { await expect.poll(() => bubbles(x)).toEqual(both); await x.see(/Reply generation 0: Hello Alpha/); });
  await x.step('the same after a reload', async () => { await x.browser.reload(); await expect.poll(() => bubbles(x)).toEqual(both); });
  expect((await x.stored(`/api/issues/${(await chatOf(x)).id}/comments?order=asc`)).map((c: any) => [c.body, c.authorUserId, c.authorAgentId])).toEqual([['Hello Alpha', x.me.id, null], ['Reply generation 0: Hello Alpha', null, x.agent.id]]);
};
const refused: Steps = async (x) => {
  await x.go(`/chats/${x.agent.id}`);
  await x.step('empty', () => x.see(NAME.empty));
  await x.step('refused, and says why', async () => { await send(x, 'Hello Alpha'); await readsWhy(x); expect(await bubbles(x)).toEqual([]); expect(await chatOf(x)).toBe(null); expect((await x.stored(`/api/companies/${x.company.id}/heartbeat-runs`)).length).toBe(0); });
};

// ---- while the agent works. The test agent does what the message tells it: "hold" works until it is stopped, "delayed" until a file is there.
const tell = (action: string, more: object = {}) => JSON.stringify({ action, ...more });
const says = (x: X, words: string | RegExp) => x.main.getByText(words, visible);
const words = async (x: X): Promise<string[]> => (await x.stored(`/api/issues/${x.extra.chat.id}/comments?order=asc`)).map((c: any) => c.body);
const runs = async (x: X): Promise<any[]> => x.stored(`/api/companies/${x.company.id}/heartbeat-runs`);
const HOLDS = 'Provider is streaming and ready to stop.';
const hold: Steps = async (x) => {
  await x.go(`/chats/${x.agent.id}`);
  await x.step('the agent works', async () => { await send(x, tell('hold')); await x.see(HOLDS); await expect(button(x.main, NAME.stop).last()).toBeVisible(); });
};
const waits = async (x: X, text: string) => { await field(x).fill(text); await button(x.screen, NAME.sendLater).last().click(); await expect(says(x, text)).toHaveCount(1); await expect(button(x.main, NAME.edit).last()).toBeVisible(); };
const stopIt = async (x: X) => { await button(x.main, NAME.stop).last().click(); await expect(button(x.main, NAME.stop)).toHaveCount(0); await expect.poll(async () => (await runs(x)).filter((r) => ['queued', 'running'].includes(r.status)).length).toBe(0); };

const reload: Steps = async (x) => {
  const until = path.join(os.tmpdir(), `flow-${x.prefix}-${Date.now()}`), first = 'Turn started before feature disable.', last = 'Active turn settled after feature disable.', mine = tell('delayed', { until });
  await x.go(`/chats/${x.agent.id}`);
  await x.step('the answer has begun', async () => { await send(x, mine); await x.see(first); });
  await x.step('reloaded, each once', async () => { await x.browser.reload(); await expect(says(x, first)).toHaveCount(1); await expect(says(x, mine)).toHaveCount(1); });
  await x.step('it goes on, each once', async () => { fs.writeFileSync(until, ''); await expect(says(x, last)).toHaveCount(1); await expect(says(x, first)).toHaveCount(1); await expect(says(x, mine)).toHaveCount(1); });
  expect(await words(x)).toEqual([mine, first, last]);
};
const waiting: Steps = async (x) => {
  await hold(x);
  await x.step('a second one waits', () => waits(x, 'And the prices?'));
  await x.step('changed', async () => {
    await button(x.main, NAME.edit).last().click(); await expect(field(x)).toContainText('And the prices?'); await field(x).press('Control+a'); await x.browser.keyboard.type('And the opening hours?'); await expect(field(x)).toHaveText('And the opening hours?'); await x.main.getByRole('button', { name: NAME.save, ...visible }).last().click();
    await expect(says(x, 'And the opening hours?')).toHaveCount(1); await expect(says(x, 'And the prices?')).toHaveCount(0);
    await expect.poll(() => words(x)).toContain('And the opening hours?');
  });
  await x.step('taken back', async () => { await button(x.main, NAME.remove).last().click(); await expect(says(x, 'And the opening hours?')).toHaveCount(0); await expect.poll(async () => (await words(x)).filter((w) => /^And the/.test(w))).toEqual([]); });
  await stopIt(x);
};
const now: Steps = async (x) => {
  await hold(x);
  await x.step('a second one waits', () => waits(x, 'And the prices?'));
  // the test agent is a plain program: the server doesn't start it again by itself after it was stopped, so no answer follows here
  await x.step('the answer ends, the message is on its way', async () => {
    await button(x.main, NAME.now).last().click();
    await expect.poll(async () => (await runs(x)).map((r) => r.status)).toEqual(['cancelled']);
    await expect(says(x, 'And the prices?')).toHaveCount(1); await expect(button(x.main, NAME.edit)).toHaveCount(0);
  });
  expect((await words(x)).filter((w) => w === 'And the prices?')).toHaveLength(1);
};
const stop: Steps = async (x) => {
  await hold(x);
  await x.step('stopped', async () => { await stopIt(x); await expect(line(x)).toHaveCount(0); expect((await runs(x)).map((r) => r.status)).toEqual(['cancelled']); });
  // the test agent is a plain program: the server doesn't start it again by itself after a stop, so no answer follows here
  await x.step('one can write again', async () => { await send(x, 'Once more, please'); await expect(says(x, 'Once more, please')).toHaveCount(1); await expect.poll(async () => (await words(x)).filter((w) => w === 'Once more, please').length).toBe(1); });
};
const queue = (x: X) => x.mine(`/api/issues/${x.extra.chat.id}/queued-comments`);
const questions = (x: X) => x.browser.evaluate(() =>
  [...document.querySelectorAll<HTMLElement>('main [data-conversation-message="human"]')]
    .filter(b => b.offsetParent).flatMap(b => [...b.innerText.matchAll(/Question ([ABC])/g)].map(m => m[1])).join(''));
const ordered = async (x: X, order: string) => {
  await expect.poll(async () => (await queue(x)).entries.map((e: any) => e.comment.body)).toEqual([...order].map(id => 'Question ' + id));
  await expect.poll(() => questions(x)).toBe(order);
};
const orderOfReplies = (chosen: string): Steps => async (x) => {
  const until = path.join(os.tmpdir(), randomUUID());
  await x.go(`/chats/${x.agent.id}`);
  try {
    await x.step('three messages wait in send order', async () => {
      await send(x, tell('delayed', { until }));
      await x.see('Turn started before feature disable.');
      for (const id of 'ABC') await waits(x, 'Question ' + id);
      await ordered(x, 'ABC');
    });
    for (const [index, order] of [[0, 'BAC'], [1, 'BCA'], [0, 'CBA']] as const) {
      if (chosen === 'ABC') break;
      await x.step('move a message up: ' + order, async () => {
        await button(x.main, NAME.up).nth(index).click();
        await ordered(x, order);
      });
      if (chosen === order) break;
    }
    await x.step('the order holds as the reply ends', async () => {
      // A queue read and the replies arrive independently. Check even a change
      // that vanishes again before the next reply is visible.
      await x.browser.evaluate(() => {
        const orders = new Set<string>();
        const observer = new MutationObserver(() => {
          const rows = document.querySelectorAll<HTMLElement>('main [data-conversation-message="human"]');
          orders.add([...rows].filter(b => b.offsetParent).flatMap(b => [...b.innerText.matchAll(/Question ([ABC])/g)].map(m => m[1])).join(''));
        });
        observer.observe(document.querySelector('main')!, { childList: true, characterData: true, subtree: true });
        Object.assign(window, { readOrders: () => { observer.disconnect(); return [...orders]; } });
        return true;
      });
      // The queue can drain before the browser learns which run took each
      // message. Delay only those reads; the server still answers every one.
      const delayed = new RegExp(`/issues/${x.extra.chat.id}/(runs|live-runs|active-run)(\\?|$)`);
      let release!: () => void;
      const pending = new Promise<void>(resolve => { release = resolve; });
      let late = 0;
      await x.browser.route(delayed, async r => { late++; await pending; await r.fallback(); });
      try {
        fs.writeFileSync(until, '');
        await expect.poll(async () => (await words(x)).filter(w => w.startsWith('Reply generation')).length).toBe(3);
        await expect(button(x.main, NAME.edit)).toHaveCount(0);
        expect(late).toBeGreaterThan(0);
        expect(await questions(x)).toBe(chosen);
      } finally {
        release();
        await x.browser.unroute(delayed);
      }
      await x.see('Active turn settled after feature disable.');
      for (const id of chosen) {
        await x.see('Reply generation 0: Question ' + id);
        expect(await questions(x)).toBe(chosen);
      }
      expect(await x.browser.evaluate(() => (window as Window & { readOrders?: () => string[] }).readOrders?.() ?? [])).toEqual([chosen]);
      expect((await queue(x)).entries).toEqual([]);
      expect((await words(x)).filter(w => w.startsWith('Reply generation'))).toEqual([...chosen].map(id => 'Reply generation 0: Question ' + id));
    });
  } finally {
    if (!fs.existsSync(until)) fs.writeFileSync(until, '');
    else fs.unlinkSync(until);
  }
};

const current = (x: X) => ({ agentId: x.agent.id, issueId: x.extra.chat.id, companyId: x.company.id, userId: x.me.id, chat: true, runId: randomUUID() });
const line = (x: X) => x.browser.locator('main [data-testid="task-chat-status-line"]');
const workContinues: Steps = async (x) => {
  const ids = current(x);
  const add = async (seq: number, kind: string, text: string) => {
    history(x.extra.state, ids, [seq, kind, text]);
    await x.browser.reload();
  };
  const ended = async (words: string) => {
    await x.see(words);
    await expect(line(x)).toHaveCount(0);
    await expect(button(x.main, NAME.stop)).toHaveCount(0);
  };
  const working = async (label: string) => {
    await expect(line(x)).toHaveCount(1);
    await expect(line(x)).toContainText(label);
    await expect(button(x.main, NAME.stop).last()).toBeVisible();
    await expect(x.main).not.toContainText('Worked for');
  };
  history(x.extra.state, ids, 'reply');
  try {
    await x.go(`/chats/${x.agent.id}`);
    await x.step('an answer ends the status while the run is still open', async () => {
      await x.see('Checking the cover.');
      await add(2, 'final', 'The cover is ready.');
      await ended('The cover is ready.');
      expect((await runs(x))[0].status).toBe('running');
    });
    await x.step('reporting the result is not new work', async () => {
      await add(3, 'tool', 'paperclip_finish');
      await ended('The cover is ready.');
    });
    await x.step('more words bring Stop back', async () => {
      await add(4, 'progress', 'Checking the insert.');
      await working('Working');
      expect((await x.mine(`/api/heartbeat-runs/${ids.runId}/events?view=conversation`)).at(-1).payload.prpEvent.payload.text).toBe('Checking the insert.');
    });
    await x.step('another answer ends the line', async () => {
      await add(5, 'final', 'The insert is ready.');
      await ended('The insert is ready.');
    });
    await x.step('a command brings Stop back', async () => {
      await add(6, 'tool', 'bash');
      await working('Running a command');
    });
  } finally { history(x.extra.state, ids, 'finish'); }
  await x.step('a finished run cannot still be working', async () => {
    await x.browser.reload();
    await ended('The insert is ready.');
    expect((await runs(x))[0].status).toBe('succeeded');
  });
};
const interrupted: Steps = async (x) => {
  await x.browser.clock.install();
  const pressed = history(x.extra.state, current(x), 'interrupt');
  await x.browser.clock.setFixedTime(pressed + 3000);
  await x.go(`/chats/${x.agent.id}`);
  await x.step('the interrupted reply stopped and the next one waits', async () => {
    await x.see('Use two colours.');
    await expect(line(x)).toHaveText('Waiting for the next reply');
    expect((await runs(x))[0].status).toBe('cancelled');
    await expect(x.main).not.toContainText('Run cancelled');
    expect((await queue(x)).executionWait.reason).toBe('interrupt_handoff');
  });
  await x.step('the wait counts from Interrupt', async () => {
    await x.browser.clock.setFixedTime(pressed + 7500);
    await expect(line(x)).toHaveText(/^Waiting for the next reply\s*7s$/);
  });
};

const savedAnswer = (here: boolean): Steps => async (x) => {
  const ids = current(x);
  if (here) history(x.extra.state, ids, 'reply');
  else {
    const id = x.task.id;
    expect(await x.tries('POST', `/api/issues/${id}/comments`, { body: tell('hold'), clientRequestId: randomUUID() })).toBe(201);
    await x.admin.patch(`/api/issues/${id}`, { assigneeAgentId: x.agent.id, description: 'hold-for-chat-question' });
    await expect.poll(async () => (await x.mine(`/api/issues/${id}/comments`)).map((c: any) => c.body)).toContain(HOLDS);
  }
  try {
    await x.go(`/chats/${x.agent.id}`);
    await x.step('a question waits while the agent works', async () => {
      await waitsForAnswer(x);
      if (here) await x.see('Checking the cover.');
    });
    await x.step('the answer is saved, with the right next step', async () => {
      await x.main.getByRole('radio', { name: 'Book club' }).first().click();
      await button(x.main, NAME.submit).click();
      await expect.poll(async () => (await cards(x))[0].result?.answers[0].optionIds).toEqual(['book']);
      await x.see(here ? `${x.agent.name} has your answer and goes on with it as soon as this reply is finished.` : `Your answer is saved for ${x.agent.name}’s next turn.`);
      expect((await queue(x)).state).toBe(here ? 'deferred' : 'queued');
    });
  } finally {
    if (here) history(x.extra.state, ids, 'finish');
    else for (const r of await runs(x)) if (r.status === 'running') await x.admin.post(`/api/heartbeat-runs/${r.id}/cancel`);
  }
  if (here) await x.step('still saved between replies', async () => {
    await x.browser.reload();
    await x.see(`Your answer is saved for ${x.agent.name}’s next turn.`);
    expect((await queue(x)).state).toBe('deferred');
    expect((await runs(x)).every(run => run.status === 'succeeded')).toBe(true);
  });
};
const historyChat = async (m: Make) => ({ ...await chat(m), state: m.state });
const picture: Steps = async (x) => {
  const PNG = Buffer.from('iVBORw0KGgoAAAANSUhEUgAAAAEAAAABCAYAAAAfFcSJAAAADUlEQVR42mNk+M9QDwADhgGAWjR9awAAAABJRU5ErkJggg==', 'base64');
  await x.go(`/chats/${x.agent.id}`);
  await x.step('chosen', async () => { await x.see(NAME.empty); await x.browser.locator('main input[type=file]').last().setInputFiles({ name: 'badge.png', mimeType: 'image/png', buffer: PNG }); await expect(x.main.getByRole('img', visible).last()).toBeVisible(); });
  await x.step('sent with the message', async () => { await send(x, 'Like this one?'); await expect(says(x, /Reply generation \d+: Like this one\?/).first()).toBeVisible(); await expect(button(x.main, NAME.openPicture).first()).toBeVisible(); });
  await x.step('it opens', async () => { await button(x.main, NAME.openPicture).first().click(); await expect(x.screen.getByRole('dialog', visible).getByRole('img', { name: /badge/ }).first()).toBeVisible(); await x.browser.keyboard.press('Escape'); await expect(x.screen.getByRole('dialog')).toHaveCount(0); });
  expect((await x.stored(`/api/issues/${x.extra.chat.id}/attachments`)).map((a: any) => a.originalFilename)).toEqual(['badge.png']);
};
const document_: Steps = async (x) => {
  await x.go(`/chats/${x.agent.id}`);
  await x.step('the agent writes a plan', async () => { await send(x, tell('plan', { text: '# The letter\n\nTwo pages, friendly.' })); await x.see('The draft plan is ready for discussion.'); });
  await x.step('it opens beside the chat', async () => { await x.main.getByRole('link', { name: NAME.openPlan }).first().click(); await expect(x.screen.getByText('Two pages, friendly.', visible).last()).toBeVisible(); });
  expect((await x.stored(`/api/issues/${x.extra.chat.id}/documents/plan`)).body).toContain('Two pages, friendly.');
};
const inView = (x: X, text: string) => x.browser.evaluate((t: string) => [...document.querySelectorAll('main p')].some((p) => p.textContent === t && p.getBoundingClientRect().top >= 0 && p.getBoundingClientRect().bottom <= innerHeight), text);
const long: Steps = async (x) => {
  await x.go(`/chats/${x.agent.id}`);
  await x.step('at the newest', async () => { await expect.poll(() => inView(x, 'History message 64')).toBe(true); expect(await inView(x, 'History message 30')).toBe(false); });
  await x.step('scrolled up to the older ones', async () => {
    const box = (await x.main.boundingBox())!;
    await x.browser.mouse.move(box.x + box.width / 2, box.y + 200);
    await expect.poll(async () => { await x.browser.mouse.wheel(0, -3000); return inView(x, 'History message 03'); }).toBe(true);
  });
  if (x.size === 'phone') await x.step('meanwhile the bar has given way', () => expect.poll(() => x.browser.evaluate(() => document.querySelector('nav[aria-label="Mobile navigation"]')!.hasAttribute('inert'))).toBe(true));
  expect((await x.stored(`/api/issues/${x.extra.chat.id}/comments?limit=100`)).length).toBe(66);
};
// a question of the agent's: that it comes, and that it can be answered. Each takes a run of the agent, so each is a flow of its own.
const ASKS = 'Please choose an audience.', cards = (x: X) => x.stored(`/api/issues/${x.extra.chat.id}/interactions`);
const waitsForAnswer = async (x: X) => { await x.see(ASKS); await expect(x.main.getByRole('radio', { name: 'Book club' }).first()).toBeVisible(); await expect(button(x.main, NAME.submit)).toBeVisible(); };
const asks: Steps = async (x) => {
  await x.go(`/chats/${x.agent.id}`);
  await x.step('the agent asks', async () => { await send(x, tell('question')); await waitsForAnswer(x); });
  expect((await cards(x)).map((i: any) => [i.kind, i.status])).toEqual([['ask_user_questions', 'pending']]);
};
const phoneQuestion: Steps = async (x) => {
  const size = (height: number, width = 390) => x.browser.setViewport({ width, height });
  const card = '[data-testid="task-chat-composer-takeover"]';
  const scrolls = () => x.browser.evaluate((selector: string) => {
    const el = document.querySelector<HTMLElement>(selector)!;
    return getComputedStyle(el).overflowY === 'auto' && el.scrollHeight > el.clientHeight;
  }, card);
  const show = (name: string) => expect(button(x.main, name)).toBeVisible();
  const book = x.main.getByRole('radio', { name: 'Book club' }).first();
  await x.go(`/chats/${x.agent.id}`);
  await x.step('the conversation has room above the question', async () => {
    await waitsForAnswer(x);
    await show(NAME.less);
    expect(await scrolls()).toBe(false);
  });
  await x.step('a shrinking draft gives the space back to the conversation', async () => {
    const space = () => x.browser.evaluate(() => {
      const thread = document.querySelector('.paperclip-mobile-thread')!;
      return parseFloat(getComputedStyle(thread).paddingBottom);
    });
    const start = await space();
    await field(x).fill('The welcome note should go to all members of the local book and garden clubs. '.repeat(4));
    await expect.poll(space).toBeGreaterThan(start);
    await field(x).press('Control+a');
    await field(x).press('Backspace');
    await expect.poll(space).toBe(start);
    await field(x).press('Tab');
  });
  await x.step('tucked out of the way when space is short', async () => {
    await size(380);
    await show(NAME.more);
    await button(x.main, NAME.more).click();
    await show(NAME.less);
    await expect(book).toBeVisible();
  });
  await x.step('sideways the controls and choices share a row', async () => {
    await size(360, 740);
    await expect.poll(() => x.browser.evaluate((selector: string) => getComputedStyle(document.querySelector(selector)!).flexDirection, card)).toBe('row');
    const body = card + ' [data-testid="task-chat-composer-takeover-body"]';
    const fade = () => x.browser.evaluate((selector: string) => getComputedStyle(document.querySelector(selector)!).maskImage !== 'none', body);
    await expect.poll(fade).toBe(true);
    const box = (await x.browser.locator(body).boundingBox())!;
    await x.browser.mouse.move(box.x + box.width / 2, box.y + box.height / 2);
    await x.browser.mouse.wheel(0, 300);
    await expect.poll(fade).toBe(false);
    await button(x.main, NAME.less).focus();
    await size(360, 565);
    await expect.poll(scrolls).toBe(true);
    await expect(book).toBeVisible();
  });
  await x.step('the whole card scrolls with large text', async () => {
    await size(550);
    await x.browser.evaluate(() => (document.documentElement.style.fontSize = '200%'));
    await expect.poll(scrolls).toBe(true);
    await x.browser.evaluate(() => (document.documentElement.style.fontSize = ''));
    await expect.poll(scrolls).toBe(false);
  });
  await x.step('back in full, even beside a keyboard while answering', async () => {
    await size(380);
    await show(NAME.more);
    await size(844);
    await show(NAME.less);
    await book.focus();
    await size(290);
    await show(NAME.less);
    await expect.poll(scrolls).toBe(true);
    await book.click();
    await button(x.main, NAME.submit).click();
    await x.see(/Clarification received/);
    expect((await cards(x))[0].result.answers[0].optionIds).toEqual(['book']);
  });
};
const answers: Steps = async (x) => {
  await x.go(`/chats/${x.agent.id}`);
  await x.step('the question is there', () => waitsForAnswer(x));
  await x.step('answered', async () => { await x.main.getByRole('radio', { name: 'Book club' }).first().click(); await button(x.main, NAME.submit).click(); await x.see(/Clarification received/); await expect(button(x.main, NAME.submit)).toHaveCount(0); });
  expect((await cards(x)).map((i: any) => [i.status, i.result.answers[0].optionIds])).toEqual([['answered', ['book']]]);
};
// an operator may not write to somebody else's agent, but has one of their own
const ownAgent: Steps = async (x) => {
  await x.go('/dashboard');
  await x.step('its chat is empty', async () => { await expect(x.main).toContainText('Mine'); await x.go(`/chats/${x.extra.agent.id}`); await x.see(NAME.empty); });
  await x.step('a message and its answer', async () => { await send(x, 'Hello, mine'); await expect(says(x, /Reply generation \d+: Hello, mine/).first()).toBeVisible(); });
  expect((await words(x)).map((w) => w.replace(/^Reply generation \d+: /, ''))).toEqual(['Hello, mine', 'Hello, mine']);
};
const own = async ({ me, admin, world }: Make) => {
  const { adapterConfig } = await admin.get(`/api/agents/${world.agent.id}`);
  const agent = await me.post(`/api/companies/${world.company.id}/agents`, { name: 'Mine', adapterType: 'process', adapterConfig, runtimeConfig: { heartbeat: { enabled: false, wakeOnDemand: true } } });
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
  { name: 'chat: work after an answer', covers: [...COVERS, 'components/task-chat/work-after-answer.fork.ts'], roles: { owner: workContinues }, prepare: historyChat },
  { name: 'chat: interrupted reply', covers: [...COVERS, 'components/task-chat/TaskChatStatusLine.tsx'], roles: { owner: interrupted }, prepare: historyChat },
  ...['ABC', 'BAC', 'CBA'].map(order => ({ name: 'chat: order through three replies: ' + order, covers: COVERS, roles: { owner: orderOfReplies(order) }, prepare: chat })),
  { name: 'chat: saved answer during a reply', covers: [...COVERS, 'components/task-chat/TaskChatQueuedMessages.tsx'], roles: { owner: savedAnswer(true) }, prepare: async (m: Make) => ({ ...await after('question', 2)(m), state: m.state }) },
  { name: 'chat: saved answer while busy elsewhere', covers: [...COVERS, 'components/task-chat/TaskChatQueuedMessages.tsx'], roles: { owner: savedAnswer(false) }, prepare: async (m: Make) => {
    await m.admin.patch(`/api/agents/${m.world.agent.id}`, { runtimeConfig: { heartbeat: { enabled: false, wakeOnDemand: true, maxConcurrentRuns: 1 } } });
    return after('question', 2)(m);
  } },
  { name: 'chat: a picture with a message', covers: [...COVERS, 'components/task-chat/ComposerImageAttachments.tsx', 'components/ImageGalleryModal.tsx'], roles: { owner: picture }, prepare: chat },
  { name: 'chat: a document opens beside it', covers: [...COVERS, 'components/task-side-panel/TaskDocumentPanel.tsx'], roles: { owner: document_ }, prepare: chat },
  { name: 'chat: a long one', covers: ['pages/AgentChat.tsx', 'pages/IssueDetail.tsx', 'components/TaskChatThread.tsx', 'components/task-chat/TaskMessageScroller.tsx', 'hooks/useConversationHistoryPages.ts', 'hooks/useMobileNavVisibility.ts'], roles: { owner: long }, prepare: after('history', 66) },
  { name: 'chat: question on a short phone', covers: [...COVERS, 'components/task-chat/useTakeoverScrollScrub.ts'], sizes: ['phone'], roles: { owner: phoneQuestion }, prepare: after('question', 2) },
  { name: 'chat: the agent asks a question', covers: [...COVERS, 'components/task-chat/InteractionQuestionForm.tsx'], roles: { owner: asks }, prepare: chat },
  { name: "chat: answer the agent's question", covers: [...COVERS, 'components/task-chat/InteractionQuestionForm.tsx'], roles: { owner: answers }, prepare: after('question', 2) },
  { name: "chat: with an agent of one's own", covers: COVERS, roles: { operator: ownAgent }, prepare: own },
] satisfies PaperclipFlow[];
