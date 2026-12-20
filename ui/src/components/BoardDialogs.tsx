import { lazy, useContext, useEffect } from "react";
import { QueryClientContext } from "@tanstack/react-query";
import { useDialogActions, useDialogState } from "../context/DialogContext";
import { useIsAgentChatRoute } from "../hooks/useChatInitialLoadSettled";
import { whenPageSettles } from "../lib/when-page-settles";
import { DeferredOverlay } from "./DeferredOverlay";
import { GitHubStarPrompt } from "./GitHubStarPrompt";

let newIssueDialogImport: Promise<{ default: typeof import("./NewIssueDialog").NewIssueDialog }> | null = null;

export function preloadNewIssueDialog() {
  if (!newIssueDialogImport) {
    newIssueDialogImport = import("./NewIssueDialog")
      .then((module) => ({ default: module.NewIssueDialog }))
      .catch((error) => {
        newIssueDialogImport = null;
        throw error;
      });
  }
  return newIssueDialogImport;
}

export function warmNewIssueDialog() {
  // A speculative failure resets the import above. Opening the dialog can try again.
  void preloadNewIssueDialog().catch(() => {});
}

const NewIssueDialog = lazy(preloadNewIssueDialog);
const NewProjectDialog = lazy(() => import("./NewProjectDialog").then((module) => ({ default: module.NewProjectDialog })));
const NewGoalDialog = lazy(() => import("./NewGoalDialog").then((module) => ({ default: module.NewGoalDialog })));
const NewAgentDialog = lazy(() => import("./NewAgentDialog").then((module) => ({ default: module.NewAgentDialog })));

export function BoardDialogs() {
  const queryClient = useContext(QueryClientContext);
  const onAgentChat = useIsAgentChatRoute();
  const { newIssueOpen, newProjectOpen, newGoalOpen, newAgentOpen } = useDialogState();
  const { closeNewIssue, closeNewProject, closeNewGoal, closeNewAgent } = useDialogActions();

  useEffect(() => {
    // In chat, inserting preload links just after reveal restyles the whole transcript.
    if (!queryClient || onAgentChat) return;
    return whenPageSettles(queryClient, warmNewIssueDialog);
  }, [queryClient, onAgentChat]);

  return <>
    <DeferredOverlay requested={newIssueOpen} title="New task" onClose={closeNewIssue}><NewIssueDialog /></DeferredOverlay>
    <DeferredOverlay requested={newProjectOpen} title="New project" onClose={closeNewProject}><NewProjectDialog /></DeferredOverlay>
    <DeferredOverlay requested={newGoalOpen} title="New goal" onClose={closeNewGoal}><NewGoalDialog /></DeferredOverlay>
    <DeferredOverlay requested={newAgentOpen} title="New agent" onClose={closeNewAgent}><NewAgentDialog /></DeferredOverlay>
    <GitHubStarPrompt />
  </>;
}
