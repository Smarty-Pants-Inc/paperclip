import type { PluginEvent } from "@paperclipai/plugin-sdk";

export interface ActivityPublication {
  companyId: string;
  activityId?: string;
  payload: Record<string, unknown>;
  pluginEvent: PluginEvent | null;
}
