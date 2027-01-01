import type { ReactNode } from "react";
import { useSidebar } from "@/context/SidebarContext";
import { isFloat } from "./float";
import "./parts.css";
import "./dashboard.css";

/**
 * The Dashboard in the column every Float page stands in, so that it starts at the same edge and height as the others.
 * The column is for a computer: a phone already has one edge. Without the mark the box is today's.
 */
export function FloatDashboardColumn({ className, children }: { className: string; children: ReactNode }) {
  return isFloat() ? <Column className={className}>{children}</Column> : <div className={className}>{children}</div>;
}

function Column({ className, children }: { className: string; children: ReactNode }) {
  const { isMobile } = useSidebar();
  return <div className={`${isMobile ? "" : "fl-page "}fl-dash ${className}`}>{children}</div>;
}
