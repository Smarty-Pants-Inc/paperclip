// The first-party offline sandbox plugin, except that a box with the image "unavailable" never comes up.
import { definePlugin, runWorker, type PaperclipPlugin } from "@paperclipai/plugin-sdk";

const source = new URL("../../../../../../packages/plugins/paperclip-plugin-fake-sandbox/src/plugin.ts", import.meta.url);
const { default: fake }: { default: PaperclipPlugin } = await import(source.href);

const plugin = definePlugin({
  ...fake.definition,
  async onEnvironmentRealizeWorkspace(params) {
    if (params.config.image === "unavailable") throw new Error("The box did not come up");
    return fake.definition.onEnvironmentRealizeWorkspace!(params);
  },
});
export default plugin;
runWorker(plugin, import.meta.url);
