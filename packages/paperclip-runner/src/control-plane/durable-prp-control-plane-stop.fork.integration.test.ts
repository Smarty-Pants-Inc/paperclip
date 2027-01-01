// A Runner dials again at the moment its controller detaches: its socket is accepted, and it has not signed in yet.
import { once } from "node:events";
import { connect } from "node:net";
import { expect, it, vi } from "vitest";
import { session } from "../../test/support/runner-backlog-session.js";

const request = ["GET /durableRecovery/connect HTTP/1.1", "Host: 127.0.0.1", "Upgrade: websocket", "Connection: Upgrade",
  `Sec-WebSocket-Key: ${Buffer.alloc(16, 1).toString("base64")}`, "Sec-WebSocket-Version: 13", "", ""].join("\r\n");

it.each([{ sent: 0, state: "nothing" }, { sent: 40, state: "a part" }])("a detach ends although a dialling Runner has sent $state of its request", async ({ sent }) => {
  const { first, core } = await session();
  const { port } = new URL(core().connectUrl);
  const dial = async () => {
    const socket = connect(Number(port), "127.0.0.1").on("error", () => undefined);
    await once(socket, "connect");
    return socket;
  };
  const runner = await dial();
  const closed = once(runner, "close");
  runner.resume();
  if (sent > 0) runner.write(request.slice(0, sent));
  // Sockets are accepted in order: once this one is answered, the Runner's is accepted.
  const other = await dial();
  other.write("GET / HTTP/1.1\r\nHost: 127.0.0.1\r\nConnection: close\r\n\r\n");
  await once(other, "data");
  const ended = vi.fn();
  const detached = first.detachControllerForRestart().then(ended);
  // The listener is closed; the rest of the request comes in after that.
  await vi.waitFor(() => expect(() => core().connectUrl).toThrow("not listening"), { timeout: 10_000, interval: 1 });
  runner.write(request.slice(sent));
  await vi.waitFor(() => expect(ended).toHaveBeenCalled(), { timeout: 10_000 });
  await Promise.all([detached, closed]);
}, 30_000);
