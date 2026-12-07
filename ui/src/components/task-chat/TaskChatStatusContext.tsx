import { createContext, useCallback, useContext, useLayoutEffect, useId, useMemo, useRef, useState, type ReactNode } from "react";
export function TaskChatStatusProvider({ children, canRetry, taskId, draftTaskId }: {
  children: ReactNode; canRetry: boolean; taskId?: string; draftTaskId?: string;
}) {
  const previousTaskId = useRef(taskId);
  const [reportEpoch, setReportEpoch] = useState(0);
  useLayoutEffect(() => {
    const previous = previousTaskId.current;
    previousTaskId.current = taskId;
    // Persisting a draft gives this same chat an id, not a new surface.
    if (previous === taskId || previous === draftTaskId) return;
    setCopies({});
    setHeldOwners({});
    // Mounted presenters report again after the in-place reset.
    setReportEpoch(epoch => epoch + 1);
  }, [taskId, draftTaskId]);
  }, [reportEpoch]);
  }, [reportEpoch]);
