// Pocket List: shopping lists on a small server of its own. Nobody signs in.
import type { Made, Product, Stage } from '../kit/types.ts';
import { startBoard } from './ui/src/board.ts';

const port = Number(process.env.FLOWS_PORT ?? 34781), base = `http://127.0.0.1:${port}`;
interface Board { id: number }
export type Shopper = Stage & Board & { stored(): Promise<string[]> };

async function lists(id: number, method = 'GET'): Promise<string[]> {
  const r = await fetch(`${base}/lists/${id}`, { method, headers: { connection: 'close' } });
  if (!r.ok) throw Error(`${method} list ${id}: ${r.status}`);
  return method === 'GET' ? await r.json() as string[] : [];
}

export const product: Product<Board, Shopper> = {
  root: import.meta.dirname, base,
  sizes: { computer: { width: 1024, height: 700 }, phone: { width: 390, height: 844 } },
  rest: { main: 'main', loading: '^Loading', placeholders: '[aria-busy=true]', menu: 'nav', window: 'dialog[open]', closeNote: '[data-dismiss]', bare: '(?!)' },
  moving: [], passing: '[data-dismiss]',
  start: (state, how) => startBoard(state, port, how.fresh ? '' : process.env.DEMO),
  async make(_state, units, _flows, taken) {
    const made: Made<Board> = { base, people: {}, worlds: {} };
    for (const u of units) {
      const id = ++taken;
      await lists(id, 'PUT');
      made.people[u.person] = [];
      made.worlds[u.id] = { id };
    }
    return made;
  },
  arrived: (_board, path) => [async (to: string) => (document.querySelector('main')?.dataset.ready === to ? '' : new Promise<string>((done) => setTimeout(done, 100, `the list at ${to} does not show`))), path],
  other: () => new Promise<null>((done) => { document.body.classList.toggle('dark'); requestAnimationFrame(() => done(null)); }),
  stage: (_made, board, kit) => ({ ...kit, ...board, go: (path) => kit.go(`/list/${board.id}${path}`), stored: () => lists(board.id) }),
};
