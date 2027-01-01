import { expect } from 'e2e';
import type { Flow } from '../../kit/types.ts';
import type { Shopper } from '../product.ts';

const covers = ['board.ts'], demo = process.env.DEMO;
const add = async (x: Shopper, item: string) => {
  await x.step(`add ${item}`, async () => {
    await x.screen.getByRole('textbox', { name: 'Item' }).fill(item);
    await x.screen.getByRole('button', { name: 'Add' }).click();
    await expect(x.screen.getByText(item, { exact: true })).toBeVisible();
  });
};
const flows: Flow<Shopper>[] = [
  { name: 'list: empty', covers, warms: true, roles: { shopper: async (x) => {
    await x.go('');
    await x.step('nothing yet', async () => { await expect(x.screen.getByText('Nothing yet')).toBeVisible(); });
    if (demo === 'warm' && x.person.includes('warm')) throw Error('the demo wants a red warm-up');
  } } },
  { name: 'list: add', covers, roles: { shopper: async (x) => {
    await x.go('');
    await add(x, 'Bread');
    expect(await x.stored()).toEqual([demo === 'fail' && x.size === 'phone' ? 'Jam' : 'Bread']);
  } } },
  { name: 'list: a blank item', covers, roles: { shopper: async (x) => {
    await x.go('');
    await x.step('refused, and says why', async () => { await x.screen.getByRole('button', { name: 'Add' }).click(); await expect(x.screen.getByText('Enter an item')).toBeVisible(); });
    expect(await x.stored()).toEqual([]);
  } } },
  { name: 'list: two items', covers, roles: { shopper: async (x) => {
    await x.go('');
    await add(x, 'Tea'); await add(x, 'Milk');
    expect(await x.stored()).toEqual(['Tea', 'Milk']);
  } } },
];

// Mistakes that check.ts makes on purpose.
const mistakes: Record<string, () => void> = {
  twice: () => flows.push(flows[0]),
  size: () => { flows[0].sizes = ['tiny']; },
  sizeless: () => { flows[0].sizes = []; },
  nowhere: () => { flows[1].roles = { shopper: async (x) => { await x.step('read a list', async () => {}); } }; },
  idle: () => { flows[1].roles = { shopper: async (x) => { await x.go(''); } }; },
};
mistakes[demo ?? '']?.();
export default flows;
