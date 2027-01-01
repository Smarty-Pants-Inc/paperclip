// A real gateway in a disposable process. The parent interrupts it at a database or HTTP event.
import { randomUUID } from "node:crypto";
import { createDb } from "@paperclipai/db";
import { createToolGatewayService } from "../../services/tool-gateway.js";
import { createLiveAssignedMcpTools } from "../../services/native-runtime/live-assigned-mcp-tools.js";
import { PaperclipRunnerToolAuthority } from "../../services/native-runtime/paperclip-runner-tool-authority.js";

type Input = {
  connectionString: string;
  toolActionSigningSecret: string;
  binding: { companyId: string; issueId: string; agentId: string; runId: string };
  workspaceRoot: string;
  approval?: { id: string; tool: string; server: boolean };
  args: Record<string, unknown>;
  answering: boolean;
};

process.once("message", async (input: Input) => {
  const { binding, approval, args } = input;
  const db = createDb(input.connectionString);
  const gateway = createToolGatewayService(db, { toolActionSigningSecret: input.toolActionSigningSecret });
  const tools = new PaperclipRunnerToolAuthority(db, {
    ...binding, executionTargetKind: "local", workspaceRoot: input.workspaceRoot,
    assignedMcpTools: createLiveAssignedMcpTools({ db, binding, gateway, budget: { toolCatalog: undefined } }),
  });
  async function execute(answering: boolean) {
    try {
      if (approval?.server && !answering) {
        await gateway.approveActionRequest({ companyId: binding.companyId, actionRequestId: approval.id, actor: { userId: "board-user" } });
      } else if (approval && !approval.server) {
        const session = await gateway.createSession(binding);
        await gateway.executeTool({ sessionToken: session.token, tool: approval.tool, approvedActionRequestId: approval.id, parameters: args });
      } else {
        const result = await tools.execute({ tool: "paperclip_search_assigned_tools", callId: randomUUID(), arguments: { query: "save_clip" } }) as
          { tools: Array<{ name: string; ref: string }> };
        const tool = result.tools.find(item => /save[_-]clip/.test(item.name))!;
        await tools.execute({ tool: "paperclip_call_assigned_tool", callId: randomUUID(), arguments: { name: tool.name, ref: tool.ref, arguments: args } });
      }
      process.send!({ result: "returned" });
    } catch (error) {
      process.send!({ result: (error as { reasonCode?: string }).reasonCode ?? "failed" });
    }
  }
  await tools.prepareDirectTools();
  process.once("message", () => void execute(true));
  await execute(input.answering);
});
