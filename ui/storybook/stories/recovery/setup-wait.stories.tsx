import type { Meta, StoryObj } from "@storybook/react-vite";
import type { TaskInterruptionPresentation } from "@paperclipai/shared";
import { expect, within } from "storybook/test";
import { ExecutionBlockerNotice } from "@/components/ExecutionBlockerNotice";

const card = (setupWait: NonNullable<TaskInterruptionPresentation["setupWait"]>): TaskInterruptionPresentation => ({
  intentId: null, responsibility: "system", state: "failed", nextRetryAt: null, canRetry: true, userAction: null,
  sourceRunIds: ["unstarted-run"], observedRunId: "unstarted-run", observedRunStatus: "failed", setupWait,
});
const meta = {
  id: "task-setup-wait",
  title: "Projects and execution/Recovery/Task chat/Waiting for a computer",
  component: ExecutionBlockerNotice,
  parameters: { paperclip: {
    capabilities: ["recovery/diagnosis", "recovery/exhaustion"], implementation: "production", boundary: "fixtures",
    notes: "A run got no computer, or its workspace could not be set up. While Paperclip tries again by itself the line is quiet; after about a day the person decides.",
  } },
  decorators: [(Story) => <div className="mx-auto flex w-full max-w-2xl flex-col gap-4"><Story /></div>],
  args: { canRetry: true, onRetry: () => {}, agentConfigHref: "/agents/worker/runtime", presentation: null },
} satisfies Meta<typeof ExecutionBlockerNotice>;
export default meta;
type Story = StoryObj<typeof meta>;

export const WaitingForAComputer: Story = {
  args: { presentation: card({ state: "waiting", title: "Waiting for a computer",
    message: "This run couldn’t get a computer yet. Your message is saved, and the agent starts automatically as soon as there is one." }) },
  play: async ({ canvasElement }) => { await expect(within(canvasElement).getByRole("button", { name: "Try now" })).toBeVisible(); },
};
export const NoComputerAfterADay: Story = {
  args: { presentation: card({ state: "stopped", title: "Still no computer after 24 hours",
    message: "Paperclip has stopped trying. Your message is saved, but nothing starts until you press Retry." }) },
  play: async ({ canvasElement }) => { await expect(within(canvasElement).getByRole("button", { name: "Retry" })).toBeVisible(); },
};
export const WaitingToStart: Story = {
  args: { presentation: card({ state: "waiting", title: "Waiting to start",
    message: "This task’s workspace couldn’t be set up yet, so no work has started. Your message is saved, and Paperclip tries again automatically." }) },
};
export const BlockedByAPerson: Story = {
  args: { presentation: card({ state: "blocked", title: "This task is blocked", message: "Nothing starts until it’s unblocked. Your message is saved." }) },
};
const workspaceStopped = card({ state: "stopped", title: "This task’s workspace couldn’t be set up", checkEnvironment: true,
  message: "Paperclip tried for 24 hours and stopped. Your message is saved, but nothing starts until you press Retry." });
export const WorkspaceStopped: Story = {
  args: { presentation: workspaceStopped },
  play: async ({ canvasElement }) => {
    await expect(within(canvasElement).getByText(/ask an admin to check the agent’s environment/)).toBeVisible();
    await expect(within(canvasElement).queryByRole("link")).not.toBeInTheDocument();
  },
};
export const WorkspaceStoppedForAnAdmin: Story = {
  args: { presentation: workspaceStopped, canChangeEnvironment: true },
  play: async ({ canvasElement }) => { await expect(within(canvasElement).getByRole("link", { name: "check the agent’s environment" })).toBeVisible(); },
};
