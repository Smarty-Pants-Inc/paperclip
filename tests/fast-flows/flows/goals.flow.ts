// Goals.
import { expect } from 'e2e';
import { button, dialog, opens, visible, type PaperclipFlow, type Steps, type X } from '../product.ts';

const NAME = { add: /Add Goal|New Goal/, title: /title/i, create: /Create goal/i };
const GOAL = 'Answer within a day';
const titles = async (x: X): Promise<string[]> => (await x.stored(`/api/companies/${x.company.id}/goals`)).map((g: any) => g.title);

const fillIn: Steps = async (x) => {
  await x.go('/goals');
  await x.step('none', () => expect(button(x.main, NAME.add).first()).toBeVisible());
  await x.step('form', async () => { await button(x.main, NAME.add).first().click(); await expect(dialog(x)).toBeVisible(); });
};
const submit = async (x: X) => { await dialog(x).getByPlaceholder(NAME.title).fill(GOAL); await button(dialog(x), NAME.create).click(); };
const add: Steps = async (x) => {
  await fillIn(x);
  await x.step('made', async () => {
    await submit(x);
    await expect.poll(() => titles(x)).toContain(GOAL);
    await expect(x.screen.getByRole('dialog')).toHaveCount(0);
    await expect(x.screen.getByText(GOAL, visible).first()).toBeVisible();
  });
};
// this form does not say why yet: it stays open, and nothing is stored
const addRefused: Steps = async (x) => {
  await fillIn(x);
  await x.step('refused', async () => {
    const [answer] = await Promise.all([x.browser.waitForResponse({ method: 'POST', url: '**/goals' }), submit(x)]);
    expect(answer.status).toBe(403); await expect(button(dialog(x), NAME.create)).toBeEnabled(); expect(await titles(x)).not.toContain(GOAL);
  });
};

export default [
  { name: 'goal: add one', covers: ['pages/Goals.tsx', 'components/NewGoalDialog.tsx', 'components/GoalTree.tsx'], roles: { owner: add, operator: add, viewer: addRefused } },
  opens('page: goals', '/goals', /goal/i, ['pages/Goals.tsx']),
] satisfies PaperclipFlow[];
