import type { Db } from "@paperclipai/db";
import { instanceSettingsService } from "../services/instance-settings.js";

/** The switch "Smarts", as the database has it now: whoever writes past a draft or into one mustn't go by a copy that is some seconds old. */
export const smartsAreOn = async (db: Db): Promise<boolean> => Boolean((await instanceSettingsService(db).getExperimentalReadOnly()).enableSmarts);
