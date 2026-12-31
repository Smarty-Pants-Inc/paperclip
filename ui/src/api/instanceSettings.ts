import type {
  InstanceExperimentalSettingsWithManaged,
  InstanceGeneralSettings,
  InstanceSettings,
  PatchInstanceSettings,
  PatchInstanceGeneralSettings,
  PatchInstanceExperimentalSettings,
} from "@paperclipai/shared";
import { api, type RequestOptions } from "./client";

export const instanceSettingsApi = {
  get: () =>
    api.get<InstanceSettings>("/instance/settings"),
  getPrimaryAgentLinkControls: async (signal?: AbortSignal) => {
    // Read both switches together, never joining a request that predates a write.
    const { experimental, general } = await api.get<InstanceSettings>("/instance/settings", {
      signal, fresh: true, cache: "no-store",
    });
    return {
      enabled: experimental.enablePrimaryAgentLinks,
      stopped: general.primaryAgentLinksStopped === true,
    };
  },
  update: (patch: PatchInstanceSettings) =>
    api.patch<InstanceSettings>("/instance/settings", patch),
  getGeneral: () =>
    api.get<InstanceGeneralSettings>("/instance/settings/general"),
  updateGeneral: (patch: PatchInstanceGeneralSettings) =>
    api.patch<InstanceGeneralSettings>("/instance/settings/general", patch),
  getExperimental: (options?: RequestOptions) =>
    api.get<InstanceExperimentalSettingsWithManaged>("/instance/settings/experimental", options),
  updateExperimental: (patch: PatchInstanceExperimentalSettings) =>
    api.patch<InstanceExperimentalSettingsWithManaged>("/instance/settings/experimental", patch),
};
