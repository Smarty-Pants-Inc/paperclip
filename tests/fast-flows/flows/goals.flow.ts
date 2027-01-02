// Goals.
import { expect } from 'e2e';
import { button, dialog, opens, readsWhy, visible, type PaperclipFlow, type Steps, type X } from '../product.ts';

const NAME = { add: /Add Goal|New Goal/, title: /title/i, create: /Create goal/i };
const GOAL = 'Answer within a day';
const titles = async (x: X): Promise<string[]> => (await x.stored(`/api/companies/${x.company.id}/goals`)).map((g: any) => g.title);

const fillIn: Steps = async (x) => {
  await x.go('/goals');
  await x.step('none', () => expect(button(x.main, NAME.add).first()).toBeVisible());
  await x.step('form', async () => { await button(x.main, NAME.add).first().click(); await expect(dialog(x)).toBeVisible(); await expect(button(dialog(x), NAME.create)).toBeDisabled(); });
  await x.step('filled in', async () => { const title = dialog(x).getByPlaceholder(NAME.title); await title.fill(GOAL); await expect(title).toBeVisible(); await expect(title).toHaveValue(GOAL); await expect(button(dialog(x), NAME.create)).toBeEnabled(); });
};
const submit = (x: X) => button(dialog(x), NAME.create).click();
const add: Steps = async (x) => {
  await fillIn(x);
  await x.step('made', async () => {
    await submit(x);
    await expect.poll(() => titles(x)).toEqual([GOAL]);
    await expect(x.screen.getByRole('dialog')).toHaveCount(0);
    await expect(x.main.getByText(GOAL, visible)).toHaveCount(1);
  });
};
const addRefused: Steps = async (x) => {
  await fillIn(x);
  await x.step('refused, and says why', async () => {
    const [answer] = await Promise.all([x.browser.waitForResponse({ method: 'POST', url: '**/goals' }), submit(x)]);
    expect(answer.status).toBe(403); await readsWhy(x);
    // what was typed is still there, to be sent once one may
    await expect(dialog(x).getByPlaceholder(NAME.title)).toHaveValue(GOAL); await expect(button(dialog(x), NAME.create)).toBeEnabled(); expect(await titles(x)).toEqual([]);
  });
};

export default [
  { name: 'goal: add one', covers: ['pages/Goals.tsx', 'components/NewGoalDialog.tsx', 'components/GoalTree.tsx'], roles: { owner: add, operator: add, viewer: addRefused } },
  opens('page: goals', '/goals', /goal/i, ['pages/Goals.tsx']),
] satisfies PaperclipFlow[];
