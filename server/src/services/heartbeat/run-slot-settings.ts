import { instanceSettings } from "@paperclipai/db";
import type { InstanceGeneralSettings } from "@paperclipai/shared";
import { sql } from "drizzle-orm";
import { logger } from "../../middleware/logger.js";
import { crossProcessWorkEnabled } from "../cross-process-work.js";
import { serverRunLimit } from "./server-run-limit.js";

let wrongValue: string | undefined;
/** PAPERCLIP_RUN_SLOTS_BY_PRIORITY: every how many places one goes to the run that has waited longest. Null, and places go
 * as they do without the setting, for anything but a whole number from 1. */
export function runSlotsByPriority(): number | null {
  const value = process.env.PAPERCLIP_RUN_SLOTS_BY_PRIORITY?.trim() ?? "";
  if (/^[1-9]\d{0,5}$/.test(value)) return Number(value);
  if (!["", "off", wrongValue].includes(value)) {
    wrongValue = value;
    logger.warn("PAPERCLIP_RUN_SLOTS_BY_PRIORITY is not a whole number from 1; free run slots do not go by priority");
  }
  return null;
}

/** The same in a process that starts runs; null, too, while nothing limits its places. */
export function runSlotShare(): number | null {
  const share = runSlotsByPriority();
  const limited = serverRunLimit() !== null
    || (crossProcessWorkEnabled() && process.env.PAPERCLIP_SERVER_MAX_OWNED_RUNNING_RUNS !== undefined);
  return limited ? share : null;
}

export type ModelSlots = NonNullable<InstanceGeneralSettings["runSlotsByModel"]>;
export type ModelMaker = "claude" | "gpt";

/** A coder's turn needs a place of its maker and, if that number is set, one of the maker's places for coders, too. */
export function hasModelRoom(room: ModelSlots | null | undefined, maker: ModelMaker, coder = false, used?: ModelSlots) {
  const free = (key: keyof ModelSlots) => (room?.[key] ?? Infinity) > (used?.[key] ?? 0);
  return free(maker) && (!coder || free(`${maker}Helpers`));
}

/** Read the singleton in the existing statement. No extra round trip (even with a cold settings cache),
 * no creating the settings row, and all controllers see a committed change on their next look. */
const stored = sql`${instanceSettings.general}->'runSlotsByModel'`;
// As the settings read them: a damaged limit drops them all, and one of a newer version counts for nothing. A cast of it would stop the line.
const limits = sql`case when jsonb_typeof(${stored}) = 'object' and not jsonb_path_exists(${stored}, 'strict $.keyvalue()
  ? (@.key == "claude" || @.key == "claudeHelpers" || @.key == "gpt" || @.key == "gptHelpers").value
  ? (@.type() != "number" || @ < 0 || @ > 9007199254740991 || @ != @.floor())') then nullif(${stored}, '{}'::jsonb) end`;
export function modelLimitsSql() {
  return sql<ModelSlots | null>`(select ${limits} from ${instanceSettings} where ${instanceSettings.singletonKey} = 'default')`;
}

export type ModelSlotWatch = { limited: boolean; changedAt: number | null };
export function modelSlotWatchSql() {
  return sql<ModelSlotWatch | null>`(select jsonb_build_object('limited', ${limits} is not null,
    'changedAt', ${instanceSettings.general}->'runSlotsByModelChangedAt')
    from ${instanceSettings} where ${instanceSettings.singletonKey} = 'default')`;
}
