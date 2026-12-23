import { definePlugin, runWorker } from "@paperclipai/plugin-sdk";

// A worker that holds many duplex lines at once. Each line answers what it is told
// on its own input, so a test drives the worker only through its lines:
//   {"say": text}            send `text` back on this line
//   {"route": true}          send this line's host route id back
//   {"frames": [r, s, text]} send one data frame and one exit frame for host route
//                            `r` and session `s`, then "sent" on this line
//   {"exit": true}           end this worker process
// A line opened with the command ["print", text] sends `text` and then its exit
// before the open reply, so the host holds both when the open call returns.
// ["overrun", text] sends `text` and then one chunk over the host's size limit, so
// the host itself ends the line.
let context;
const sessions = new Map(); // host route id -> session id, also after the close
const bytes = (text) => new TextEncoder().encode(text);

runWorker(definePlugin({
  async setup(ctx) { context = ctx; },
  async onDuplexChannelOpen({ hostRouteId, command }) {
    const workerSessionId = `session-of-${hostRouteId}`;
    sessions.set(hostRouteId, workerSessionId);
    if (command[0] === "print") {
      context.duplexChannel.data(hostRouteId, workerSessionId, bytes(command[1]));
      context.duplexChannel.exit(hostRouteId, workerSessionId, 0);
    }
    if (command[0] === "overrun") {
      context.duplexChannel.data(hostRouteId, workerSessionId, bytes(command[1]));
      context.duplexChannel.data(hostRouteId, workerSessionId, new Uint8Array(262_145));
    }
    return { hostRouteId, workerSessionId };
  },
  async onDuplexChannelWrite({ hostRouteId, workerSessionId, data }) {
    const order = JSON.parse(Buffer.from(data, "base64").toString("utf8"));
    const answer = (text) => context.duplexChannel.data(hostRouteId, workerSessionId, bytes(text));
    if (order.say !== undefined) answer(order.say);
    if (order.route) answer(hostRouteId);
    if (order.frames) {
      const [route, session, text] = order.frames;
      context.duplexChannel.data(route, session, bytes(text));
      context.duplexChannel.exit(route, session, 7);
      answer("sent");
    }
    if (order.exit) process.exit(1);
  },
  async onDuplexChannelStop() {},
  async onDuplexChannelClose({ hostRouteId }) {
    return { hostRouteId, workerSessionId: sessions.get(hostRouteId) };
  },
}), import.meta.url);
