import { definePlugin, runWorker } from '../../../../packages/plugins/sdk/dist/index.js';

const plugin = definePlugin({
  async setup(ctx) {
    ctx.jobs.register('count', async () => { ctx.logger.info('200 leaflets counted'); });
    ctx.logger.info('the counter is ready');
  },
  async onHealth() { return { status: 'ok', message: 'counting' }; },
});
export default plugin;
runWorker(plugin, import.meta.url);
