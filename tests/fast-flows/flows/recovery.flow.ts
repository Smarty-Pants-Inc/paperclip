// Returning to a task or chat after its remote environment stopped.
import { randomUUID } from 'node:crypto';
import { expect } from 'e2e';
import { button, history, ready, visible, type Make, type PaperclipFlow, type Steps } from '../product.ts';

const NAME = {
  send: 'Send', message: 'editable markdown', retry: 'Try again', without: 'Go on without the saved files',
  banner: 'Task status', notice: 'System update: Saved files are missing',
};
const COVERS = ['pages/IssueDetail.tsx', 'components/TaskChatThread.tsx'];
const past = (chat: boolean, action: string) => async ({ world, me, state }: Make) => {
  await ready(me, world.agent);
  const { company, agent, task } = world;
  const issue = chat ? await me.post(`/api/companies/${company.id}/chats/${agent.id}`) : task;
  const ids = { companyId: company.id, agentId: agent.id, issueId: issue.id, userId: world.me.id, runId: randomUUID(), chat };
  history(state, ids, action);
  return { state, ids, path: chat ? `/chats/${agent.id}` : `/issues/${task.identifier}` };
};

const afterStop: Steps = async (x) => {
  const issue = `/api/issues/${x.extra.ids.issueId}`;
  const prompt = 'Saved work recovered. Send a message to continue.';
  const wait = 'Waiting for the previous environment to stop. Your message will start automatically.';
  await x.go(x.extra.path);
  await x.step('the work is back and a message is needed', async () => {
    await x.see(prompt);
    expect((await x.mine(issue + '/queued-comments')).entries).toEqual([]);
  });
  await x.step('one message is enough while the environment stops', async () => {
    await x.screen.getByRole('textbox', { name: NAME.message, ...visible }).last().fill('Check April too.');
    await button(x.screen, NAME.send).last().click();
    await x.see('Saved work recovered. Your message is saved.');
    await x.see(wait);
    await expect(x.main).not.toContainText('Send a message to continue.');
    const queue = await x.mine(issue + '/queued-comments');
    expect(queue.executionWait.reason).toBe('remote_cleanup');
    expect(queue.entries.map((e: any) => e.comment.body)).toEqual(['Check April too.']);
  });
};

const missing = (kind: string, withoutSavedFiles: boolean): Steps => async (x) => {
  const banner = x.main.getByRole('status', { name: NAME.banner });
  await x.go(x.extra.path);
  await x.step('why the files are missing and what can be lost', async () => {
    await expect(banner).toContainText('Saved files are missing');
    await expect(banner).toContainText(kind === 'many' ? 'the same happened to other folders on this server within the last hour' : 'no other saved files of this organization either');
    await expect(banner).toContainText('Please tell whoever runs this server.');
    if (kind === 'again') await expect(banner).toContainText(/Still not found\. Last looked at \d{1,2}:\d{2}/);
    else await expect(banner).not.toContainText('Still not found');
    await expect(x.main).not.toContainText('a problem on our side');
    await expect(button(x.main, 'Retry')).toHaveCount(0);
    await expect(button(x.main, NAME.retry)).toBeEnabled();
    const note = await button(x.main, NAME.without).getAttribute('aria-describedby');
    await expect(x.browser.locator('#' + note)).toContainText(kind === 'many' ? 'The task goes on from an older save' : 'The task goes on in a new folder.');
    await expect(x.browser.locator(`[aria-label="${NAME.notice}"]`)).toBeVisible();
  });
  const name = withoutSavedFiles ? NAME.without : NAME.retry;
  await x.step(name, async () => {
    const { state, ids } = x.extra;
    const [response] = await Promise.all([x.browser.waitForResponse(`**/issues/${ids.issueId}/retry`), button(x.main, name).click()]);
    expect(response.status).toBe(202);
    expect(history(state, ids, 'retries')).toEqual([{ sourceRunId: ids.runId, actorSource: 'session', withoutSavedFiles }]);
  });
};

export default [false, true].flatMap(chat => {
  const where = chat ? 'chat' : 'task';
  return [
    { name: `${where}: write after a stop`, covers: [...COVERS, 'components/ExecutionBlockerNotice.tsx'], roles: { owner: afterStop }, prepare: past(chat, 'stop') },
    ...[false, true].map(without => {
      const kind = without ? 'many' : chat ? 'again' : 'empty';
      return { name: `${where}: missing files: ${without ? 'go on without them' : 'try again'}`, covers: COVERS, roles: { owner: missing(kind, without) }, prepare: past(chat, kind) };
    }),
  ];
}) satisfies PaperclipFlow[];
