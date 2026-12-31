import { useEffect, useRef } from "react";
import { createPortal } from "react-dom";
import { SmartDocument } from "./SmartDocument";
import { dock, useWholeScreen } from "./whole-screen";

/** A living document on a page of its own, with one step to the whole screen and back. On a phone it covers the app from the start. */
export function SmartOnPage({ id, mobile, onClose, onTitle, onEnded }: {
  id: string;
  mobile: boolean;
  onClose: () => void;
  onTitle?: (title: string) => void;
  onEnded?: () => void;
}) {
  const screen = useWholeScreen();
  const full = screen.id === id;
  useEffect(() => dock(id), [id]);
  // A phone has only the one view, so an address for the whole screen loses that part, and one step back is enough.
  const leaveScreen = useRef(screen.leave);
  leaveScreen.current = screen.leave;
  useEffect(() => { if (mobile && full) leaveScreen.current(); }, [mobile, full]);
  if (mobile) return createPortal(<SmartDocument id={id} view="full" onView={onClose} onClose={onClose} onTitle={onTitle} onEnded={onEnded} />, document.body);
  return <SmartDocument id={id} view={full ? "full" : "side"} onView={view => (view === "full" ? screen.open(id) : screen.leave())} onClose={full ? screen.leave : onClose} onTitle={onTitle} onEnded={onEnded} />;
}
