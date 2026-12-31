import { randomUUID } from "node:crypto";
import { isDeepStrictEqual } from "node:util";
import { isUuidLike } from "@paperclipai/shared";

type Settings = Record<string, unknown>;

export const withoutNoPaidCallsMark = ({ callsNoModel: _mark, ...rest }: Settings): Settings => rest;

/** Do the settings carry the mark that the server gave them? */
export const saysNoPaidCalls = (settings: Settings) => typeof settings.callsNoModel === "string" && isUuidLike(settings.callsNoModel);

/** An operator says of one script that it makes no paid calls, by saving `callsNoModel: true`. Each time the server gives the
 * mark a new name. A save that only carries a mark along holds a name: the settings form sends the whole configuration. That
 * mark stays if it is the saved one and the script is the same. So no old copy brings a mark back, whether it is sent twice or
 * was read before somebody took the mark off. Only a script agent has a mark. Call it with the saved agent locked. */
export function withNoPaidCallsMark(adapterType: string, next: Settings, saved: Settings | null): Settings {
  const { callsNoModel } = next, rest = withoutNoPaidCallsMark(next);
  if (adapterType !== "process") return rest;
  if (callsNoModel === true) return { ...next, callsNoModel: randomUUID() };
  if (callsNoModel === undefined || callsNoModel === false) return next;
  const same = saved !== null && callsNoModel === saved.callsNoModel && saysNoPaidCalls(saved)
    && ["command", "args", "cwd"].every(key => isDeepStrictEqual(next[key], saved[key])) && isDeepStrictEqual(next.env ?? {}, saved.env ?? {});
  return same ? next : rest;
}
