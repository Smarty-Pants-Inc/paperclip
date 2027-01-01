import { createContext, useContext } from "react";

type SetNewIssueAssignee = (agentId: string | undefined) => void;

/** Fork: the open chat's agent is the default assignee of a new task. Kept apart from the upstream dialog actions. */
export const NewIssueAssigneeContext = createContext<SetNewIssueAssignee>(() => undefined);

export const useSetNewIssueAssignee = () => useContext(NewIssueAssigneeContext);
