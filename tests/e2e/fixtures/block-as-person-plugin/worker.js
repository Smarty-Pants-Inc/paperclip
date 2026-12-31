import { definePlugin, runWorker } from "../../../../packages/plugins/sdk/dist/index.js";

const plugin = definePlugin({
  async setup(ctx) {
    ctx.actions.register("block", async ({ issueId, companyId, userId }) => {
      const issue = await ctx.issues.update(issueId, { status: "blocked" }, companyId, { actorUserId: userId });
      return { status: issue.status };
    });
  },
});

export default plugin;
runWorker(plugin, import.meta.url);
