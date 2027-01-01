// Pocket List: an anonymous list per board. Loopback demo, no accounts or credentials.
import { createServer } from 'node:http';
import { appendFileSync, mkdirSync, readFileSync, writeFileSync } from 'node:fs';
import { join } from 'node:path';
import { once } from 'node:events';

const html = `<!doctype html>
<meta name="viewport" content="width=device-width, initial-scale=1">
<title>Pocket List</title>
<style>
body{margin:auto;padding:1.5rem;max-width:32rem;font:18px/1.5 system-ui;color:#193a3e;background:#f7f5ed}
nav{display:flex;align-items:center;justify-content:space-between}
h1{font-size:1.7rem}form{display:flex;flex-wrap:wrap;gap:.4rem}
input,button{font:inherit;padding:.45rem .65rem;border:1px solid #547476;border-radius:.45rem}
button{background:#19605a;color:white}input{min-width:0;flex:1}
li{border-bottom:1px solid #849c96;padding:.4rem}
.dark{background:#193a3e;color:#f7f5ed}
</style>
<nav><b>Pocket List</b></nav>
<main></main>
<script>
const main = document.querySelector('main');
async function show() {
  const route = location.pathname, n = route.split('/')[2];
  const api = '/lists/' + n;
  main.dataset.ready = '';
  main.replaceChildren();
  if (!n) { main.textContent = 'Open a list.'; return; }
  const response = await fetch(api);
  if (!response.ok) { main.textContent = 'Cannot open list'; return; }
  const items = await response.json();
  main.innerHTML = '<h1>Shopping list ' + Number(n) + '</h1>' +
    '<form><input aria-label="Item" placeholder="Add an item"><button>Add</button></form>' +
    '<p role="status"></p><ul></ul>';
  const status = main.querySelector('p');
  status.textContent = items.length ? items.length + ' on list' : 'Nothing yet';
  for (const text of items) {
    const row = document.createElement('li');
    row.textContent = text;
    main.querySelector('ul').append(row);
  }
  main.querySelector('form').onsubmit = async event => {
    event.preventDefault();
    const item = main.querySelector('input').value.trim();
    if (!item) { status.textContent = 'Enter an item'; return; }
    const saved = await fetch(api, { method: 'POST', body: item });
    if (saved.ok) await show();
    else status.textContent = 'Not saved';
  };
  main.dataset.ready = route;
}
addEventListener('popstate', show);
show();
</script>`;

export async function startBoard(state: string, port: number, demo = '') {
  const data = join(state, 'lists');
  mkdirSync(data, { recursive: true });
  const server = createServer(async (req, res) => {
    const id = /^\/lists\/(\d+)$/.exec(req.url ?? '')?.[1];
    if (!id) {
      if (demo === 'live') process.send?.('ready');
      res.setHeader('Content-Type', 'text/html; charset=utf-8');
      res.end(html);
      return;
    }
    const file = join(data, id + '.jsonl');
    if (req.method === 'PUT') {
      writeFileSync(file, '', { flag: 'wx' });
      res.writeHead(201).end();
    } else if (req.method === 'POST') {
      let item = '';
      for await (const chunk of req) item += chunk;
      if (!item.trim()) { res.writeHead(400).end(); return; }
      appendFileSync(file, JSON.stringify(item.trim()) + '\n');
      res.writeHead(201).end();
    } else {
      const items = readFileSync(file, 'utf8').split('\n').filter(Boolean).map(line => JSON.parse(line));
      res.setHeader('Content-Type', 'application/json');
      res.end(JSON.stringify(items));
    }
  });
  server.listen(port, '127.0.0.1');
  await once(server, 'listening');
  return { async stop() {
    if (demo === 'signal' && process.send) {
      process.send('ready'); // SIGTERM during stop, after the tool closed
      await once(process, 'SIGTERM');
    }
    if (server.listening) { server.close(); await once(server, 'close'); }
    if (['signal', 'live', 'stop'].includes(demo)) writeFileSync(join(state, 'stopped'), 'closed', { flag: 'wx' });
    if (demo === 'stop') throw new Error('demo: teardown failed after the server closed');
  } };
}
