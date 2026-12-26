import { sandboxClock } from "../../services/native-runtime/stopped-start-sandbox.fork.js";

/** A server asks a sandbox that gives no answer again for two minutes. From now on that time runs this much faster in this process. */
export function fasterSandboxClock(speed: number) {
  const before = { ...sandboxClock }, began = Date.now();
  sandboxClock.now = () => began + (Date.now() - began) * speed;
  sandboxClock.pause = ms => new Promise(done => setTimeout(done, ms / speed));
  return () => { Object.assign(sandboxClock, before); };
}
