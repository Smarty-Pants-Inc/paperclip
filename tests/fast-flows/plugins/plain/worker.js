import { definePlugin, runWorker } from '../../../../packages/plugins/sdk/dist/index.js';

const plugin = definePlugin({ async setup() {}, async onHealth() { return { status: 'ok' }; } });
export default plugin;
runWorker(plugin, import.meta.url);
