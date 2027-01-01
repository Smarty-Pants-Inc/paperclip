// The folders in which agents work: the one of a project, and the one that a run of a task has opened.
import fs from 'node:fs';
import path from 'node:path';
import { expect } from 'e2e';
import { button, dialog, readsWhy, visible, type Make, type PaperclipFlow, type Steps, type X } from '../product.ts';

const NAME = {
  folder: 'Leaflet folder', ref: 'Default ref', save: 'Save changes', saved: 'No unsaved changes.', start: 'Start', stop: 'Stop', running: /The press\s*service · running/, stopped: /The press\s*service · stopped/,
  tasks: 'Tasks', logs: 'Runtime logs', succeeded: 'succeeded', name: 'Workspace name', close: 'Close workspace', cancel: 'Cancel',
};
const tab = (x: X, name: string) => x.main.getByRole('tab', { name }).click();
const press = (x: X, name: string) => button(x.main, name).last().click();
const service = async (x: X, state: string) => expect.poll(async () => (await x.stored(`/api/projects/${x.project.id}/workspaces`))[0].runtimeServices.map((s: any) => s.status).filter((s: string) => s === 'running')).toEqual(state === 'running' ? ['running'] : []);
const startAndStop = async (x: X) => {
  await x.step('stopped', () => x.see(NAME.stopped));
  await x.step('running', async () => { await press(x, NAME.start); await x.see(NAME.running); await service(x, 'running'); });
  await x.step('stopped again', async () => { await press(x, NAME.stop); await x.see(NAME.stopped); await service(x, 'stopped'); });
};

// ---- the project's folder
const ofProject = (x: X) => x.go(`/projects/${x.project.id}/workspaces/${x.extra.folder}`);
const ref = async (x: X) => (await x.stored(`/api/projects/${x.project.id}/workspaces`))[0].defaultRef;
const change: Steps = async (x) => {
  await ofProject(x);
  await x.step('as it was', () => expect(x.main.getByRole('textbox', { name: NAME.ref })).toHaveValue(''));
  await x.step('saved', async () => { await x.main.getByRole('textbox', { name: NAME.ref }).fill('origin/leaflets'); await button(x.main, NAME.save).click(); await expect.poll(() => ref(x)).toBe('origin/leaflets'); await x.see(NAME.saved); });
  await x.step('still so after a reload', async () => { await x.browser.reload(); await expect(x.main.getByRole('textbox', { name: NAME.ref })).toHaveValue('origin/leaflets'); });
};
const changeRefused: Steps = async (x) => {
  await ofProject(x);
  await x.step('refused, and says why', async () => { await x.main.getByRole('textbox', { name: NAME.ref }).fill('origin/leaflets'); await button(x.main, NAME.save).click(); await readsWhy(x); expect(await ref(x)).toBe(null); });
};
const projectService: Steps = async (x) => { await ofProject(x); await startAndStop(x); };

// ---- the folder of a run
const ofRun = (x: X, page: string) => x.go(`/execution-workspaces/${x.extra.run}/${page}`);
const stored = (x: X) => x.stored(`/api/execution-workspaces/${x.extra.run}`);
const look: Steps = async (x) => {
  await ofRun(x, 'issues');
  await x.step('its task', () => x.see('Fold the leaflets'));
  await x.step('its log', async () => { await tab(x, NAME.logs); await x.browser.waitForURL(/runtime-logs/); await x.see(NAME.succeeded); });
};
const runService: Steps = async (x) => { await ofRun(x, 'services'); await startAndStop(x); };
const rename: Steps = async (x) => {
  await ofRun(x, 'configuration');
  await x.step('saved', async () => { await x.main.getByRole('textbox', { name: NAME.name }).fill('The big table'); await button(x.main, NAME.save).click(); await expect.poll(async () => (await stored(x)).name).toBe('The big table'); await x.see(NAME.saved); });
  await x.step('still so after a reload', async () => { await x.browser.reload(); await expect(x.main.getByRole('textbox', { name: NAME.name })).toHaveValue('The big table'); await expect(x.main.getByRole('heading', { name: 'The big table' })).toBeVisible(); });
};
const renameRefused: Steps = async (x) => {
  const before = (await stored(x)).name;
  await ofRun(x, 'configuration');
  await x.step('refused, and says why', async () => { await x.main.getByRole('textbox', { name: NAME.name }).fill('The big table'); await button(x.main, NAME.save).click(); await readsWhy(x); expect((await stored(x)).name).toBe(before); });
};
const close: Steps = async (x) => {
  await ofRun(x, 'configuration');
  await x.step('asks first', async () => { await button(x.main, NAME.close).click(); await expect(dialog(x).getByText('Fold the leaflets', visible).or(dialog(x).getByText(/Fold the leaflets/)).first()).toBeVisible(); expect((await stored(x)).status).toBe('active'); });
  await x.step('still open', async () => { await button(dialog(x), NAME.cancel).click(); await expect(x.screen.getByRole('dialog', visible)).toHaveCount(0); expect((await stored(x)).status).toBe('active'); });
  await x.step('closed', async () => { await button(x.main, NAME.close).click(); await button(dialog(x), NAME.close).click(); await expect.poll(async () => (await stored(x)).status).toBe('archived'); });
};

// ---- what the companies hold. The service answers on a port of its own, and ends by itself if nobody stops it.
const SERVICE = `node -e "require('http').createServer((q, r) => r.end('ok')).listen(process.env.PORT, '127.0.0.1'); setTimeout(() => process.exit(), 300000)"`, at = 'http://127.0.0.1:{{port}}';
const folder = async ({ maker, world, state }: Make) => {
  // in the server's state, which goes to every machine; and not inside a checkout, where the server would ask Git about it
  const folders = path.join(state, 'folders'); fs.mkdirSync(folders, { recursive: true });
  const cwd = fs.mkdtempSync(path.join(folders, 'leaflets-'));
  const made = await maker.post(`/api/projects/${world.project.id}/workspaces`, { name: NAME.folder, sourceType: 'local_path', cwd, isPrimary: true, runtimeConfig: { workspaceRuntime: { commands: [{ id: 'press', name: 'The press', kind: 'service', lifecycle: 'shared', command: SERVICE, cwd: '.', port: { type: 'auto' }, readiness: { type: 'http', urlTemplate: at, timeoutSec: 30 }, expose: { type: 'url', urlTemplate: at } }] } } });
  return { folder: made.id };
};
const run = async (m: Make) => {
  const c = `/api/companies/${m.world.company.id}`, { folder: id } = await folder(m);
  const task = await m.maker.post(`${c}/issues`, { title: 'Fold the leaflets', projectId: m.world.project.id, status: 'todo' });
  await m.maker.put(`/api/issues/${task.id}/documents/plan`, { title: 'Plan', format: 'markdown', body: 'Fold each one twice.' });
  await m.maker.patch(`/api/issues/${task.id}`, { assigneeAgentId: m.world.agent.id });
  const all = () => m.maker.get(`${c}/execution-workspaces`);
  for (const t0 = Date.now(); !(await all()).length; await new Promise((go) => setTimeout(go, 200))) if (Date.now() - t0 > 60_000) throw new Error('the run opened no folder');
  return { folder: id, run: (await all())[0].id };
};

const PROJECT = ['pages/ProjectWorkspaceDetail.tsx'], RUN = ['pages/ExecutionWorkspaceDetail.tsx'], CONTROLS = 'components/WorkspaceRuntimeControls.tsx', sizes = ['computer'];
export default [
  { name: "folder of a project: change it", covers: PROJECT, sizes, roles: { owner: change, operator: change, viewer: changeRefused }, prepare: folder },
  { name: "folder of a project: start and stop its service", covers: [...PROJECT, CONTROLS], sizes, roles: { owner: projectService, operator: projectService }, prepare: folder },
  { name: 'folder of a run: its tasks and logs', covers: RUN, sizes, roles: { owner: look, operator: look, viewer: look }, prepare: run },
  { name: 'folder of a run: start and stop its service', covers: [...RUN, CONTROLS], sizes, roles: { owner: runService, operator: runService }, prepare: run },
  { name: 'folder of a run: rename it', covers: RUN, sizes, roles: { owner: rename, operator: rename, viewer: renameRefused }, prepare: run },
  { name: 'folder of a run: close it', covers: [...RUN, 'components/ExecutionWorkspaceCloseDialog.tsx'], sizes, roles: { owner: close, operator: close }, prepare: run },
] satisfies PaperclipFlow[];
