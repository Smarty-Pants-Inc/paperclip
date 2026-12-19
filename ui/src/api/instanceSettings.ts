import type {
  InstanceExperimentalSettingsWithManaged,
  InstanceGeneralSettings,
  InstanceSettings,
  PatchInstanceSettings,
  PatchInstanceGeneralSettings,
  PatchInstanceExperimentalSettings,
} from "@paperclipai/shared";
import { instanceExperimentalSettingsSchema } from "@paperclipai/shared";
import { earlyAgentChat, takeEarlyShellRead } from "@/lib/issue-detail-preload-events";
import { api, type RequestOptions } from "./client";

export const instanceSettingsApi = {
  get: () =>
    api.get<InstanceSettings>("/instance/settings"),
  update: (patch: PatchInstanceSettings) =>
    api.patch<InstanceSettings>("/instance/settings", patch),
  getGeneral: () =>
    api.get<InstanceGeneralSettings>("/instance/settings/general"),
  updateGeneral: (patch: PatchInstanceGeneralSettings) =>
    api.patch<InstanceGeneralSettings>("/instance/settings/general", patch),
  getExperimental: async (options?: RequestOptions) => {
    if (!options && earlyAgentChat()?.experimental) {
      const early = await takeEarlyShellRead("experimental");
      if (early && typeof early.enableStreamlinedUi === "boolean") {
        const { managedKeys: _managedKeys, ...settings } = early;
        if (instanceExperimentalSettingsSchema.safeParse(settings).success) return early;
      }
    }
    return api.get<InstanceExperimentalSettingsWithManaged>("/instance/settings/experimental", options);
  },
  updateExperimental: (patch: PatchInstanceExperimentalSettings) =>
    api.patch<InstanceExperimentalSettingsWithManaged>("/instance/settings/experimental", patch),
};
