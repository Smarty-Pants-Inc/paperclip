// A terminal on the person's own computer asks for access to Paperclip.
import { expect } from 'e2e';
import { Elsewhere, button, signIn, signedOut, type PaperclipFlow, type Steps, type X } from '../product.ts';

const NAME = {
  asks: 'Approve Paperclip CLI access', approve: 'Approve CLI access', approved: 'CLI access approved', cancel: 'Cancel', cancelled: 'CLI auth challenge cancelled',
  administrator: /This challenge requires instance-admin access/, signInFirst: 'Sign in required', signIn: 'Sign in / Create account', command: 'paperclipai auth login',
};
const title = (x: X, name: string) => expect(x.screen.getByRole('heading', { name, exact: true })).toBeVisible();

// `stands` is how the request stands, `is` who the terminal is once it was let in, or the refusal.
async function asks(requestedAccess = 'board') {
  const it = new Elsewhere(), { id, token, boardApiToken, approvalPath } = (await it.send('POST', '/api/cli-auth/challenges', { command: NAME.command, clientName: 'A terminal', requestedAccess })).body;
  return { id: id as string, token: token as string, page: approvalPath as string, stands: async () => (await it.send('GET', `/api/cli-auth/challenges/${id}?token=${token}`)).body.status, is: async () => { const r = await it.send('GET', '/api/cli-auth/me', undefined, boardApiToken); return r.status === 200 ? r.body.userId : r.status; } };
}

const approve: Steps = async (x) => {
  const terminal = await asks();
  await x.out(terminal.page);
  await x.step('what asks', async () => { await title(x, NAME.asks); await expect(x.screen.getByText(NAME.command)).toBeVisible(); });
  expect(await terminal.is()).toBe(401);
  await x.step('approved', async () => { await button(x.screen, NAME.approve).click(); await title(x, NAME.approved); await expect(x.screen.getByText(NAME.command)).toBeVisible(); });
  expect(await terminal.stands()).toBe('approved'); expect(await terminal.is()).toBe(x.me.id);
};
const cancel: Steps = async (x) => {
  const terminal = await asks();
  await x.out(terminal.page);
  await x.step('what asks', () => title(x, NAME.asks));
  await x.step('cancelled', async () => { await button(x.screen, NAME.cancel).click(); await title(x, NAME.cancelled); });
  expect(await terminal.stands()).toBe('cancelled'); expect(await terminal.is()).toBe(401);
};
const forAnAdministrator: Steps = async (x) => {
  const terminal = await asks('instance_admin_required');
  await x.out(terminal.page);
  await x.step('may not, and says why', async () => { await title(x, NAME.asks); await expect(x.screen.getByText(NAME.administrator)).toBeVisible(); await expect(button(x.screen, NAME.approve)).toBeDisabled(); });
  expect(await x.tries('POST', `/api/cli-auth/challenges/${terminal.id}/approve`, { token: terminal.token })).toBe(403);
  expect(await terminal.stands()).toBe('pending'); expect(await terminal.is()).toBe(401);
};
const signedOutFirst: Steps = async (x) => {
  const terminal = await asks();
  await signedOut(x, terminal.page);
  await x.step('has to sign in', () => title(x, NAME.signInFirst));
  await x.step('the same request', async () => { await x.screen.getByRole('link', { name: NAME.signIn }).click(); await signIn(x); await title(x, NAME.asks); });
  await x.step('approved', async () => { await button(x.screen, NAME.approve).click(); await title(x, NAME.approved); });
  expect(await terminal.is()).toBe(x.me.id);
};

const COVERS = ['pages/CliAuth.tsx'], sizes = ['computer'];
export default [
  { name: 'terminal: let it in', covers: COVERS, sizes, roles: { owner: approve, operator: approve, viewer: approve } },
  { name: 'terminal: cancel', covers: COVERS, sizes, roles: { owner: cancel } },
  { name: 'terminal: it asks for an administrator', covers: COVERS, sizes, roles: { owner: forAnAdministrator } },
  { name: 'terminal: sign in first', covers: [...COVERS, 'pages/Auth.tsx'], sizes, roles: { operator: signedOutFirst } },
] satisfies PaperclipFlow[];
