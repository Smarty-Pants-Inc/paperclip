// Loaded into the server that the flows run against, before anything else. The server's own process can't look up a name on the internet
// or call an address there, so its calls stay on this machine. The browser is kept in by kit/main.ts. Not kept in: a plug-in, which is a
// process of its own, and any program that isn't Node; the made-up plug-ins here call nobody.
// Calls to Slack go to the made-up one in product.ts. So the flows show that the app's own pages do what they should; whether the real
// Slack plays along is shown elsewhere, with the real one.
import dns from 'node:dns';
import http from 'node:http';
import https from 'node:https';
import { syncBuiltinESMExports } from 'node:module';
import net from 'node:net';

const here = (name) => !name || name === 'localhost' || name.endsWith('.localhost') || (net.isIP(name) ? /^(127\.|::1$|::$|0\.0\.0\.0$)/.test(name) : false);
const refusal = (name) => Object.assign(new Error(`the server of the flows stays on this machine; it asked for ${name}`), { code: 'ENOTFOUND', hostname: name });
const refused = (name) => { console.log(`kept inside: ${name}`); return refusal(name); };

const lookup = dns.lookup, ask = dns.promises.lookup, connect = net.Socket.prototype.connect;
dns.lookup = (name, options, done = options) => (here(name) ? lookup(name, options, done) : void process.nextTick(done, refused(name)));
dns.promises.lookup = async (name, options) => { if (!here(name)) throw refused(name); return ask(name, options); };
// an address without a name needs no look-up
net.Socket.prototype.connect = function (...a) {
  const to = Array.isArray(a[0]) ? a[0][0] : a[0], host = typeof to === 'object' ? to?.host : typeof a[1] === 'string' ? a[1] : undefined;
  if (host && net.isIP(host) && !here(host)) { process.nextTick(() => this.destroy(refused(host))); return this; }
  return connect.apply(this, a);
};

const slack = /^([\w-]+\.)*slack\.com$/, port = Number(process.env.FLOWS_PRESS);
const real = globalThis.fetch;
globalThis.fetch = async (input, init) => {
  const url = new URL(typeof input === 'string' || input instanceof URL ? input : input.url);
  if (!slack.test(url.hostname)) return real(input, init);
  const asked = new Request(input, init);
  return real(`http://127.0.0.1:${port}/slack${url.pathname}${url.search}`, { method: asked.method, headers: asked.headers, body: ['GET', 'HEAD'].includes(asked.method) ? undefined : await asked.arrayBuffer() });
};
// Slack's own library asks this way
const request = https.request;
https.request = function (...a) {
  const url = typeof a[0] === 'string' || a[0] instanceof URL ? new URL(a.shift()) : null, options = typeof a[0] === 'object' ? a.shift() : {}, host = url?.hostname ?? options.hostname ?? options.host ?? '';
  if (!slack.test(host)) return url ? request.call(this, url, options, ...a) : request.call(this, options, ...a);
  const { agent, agents, socketPath, servername, ...rest } = options;
  return http.request({ ...rest, protocol: 'http:', host: '127.0.0.1', hostname: '127.0.0.1', port, path: `/slack${url ? url.pathname + url.search : options.path}` }, ...a);
};
https.get = (...a) => { const r = https.request(...a); r.end(); return r; };
syncBuiltinESMExports();
