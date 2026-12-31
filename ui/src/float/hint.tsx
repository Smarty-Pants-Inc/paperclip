import { HelpCircle } from "lucide-react";
import { Tooltip, TooltipContent, TooltipTrigger } from "@/components/ui/tooltip";
import "./settings-pages.css";

/** The "?" beside a name, with its text as its name: today's mark has none with the refresh off, and Float turns it off. */
export function FloatHint({ text }: { text: string }) {
  return (
    <Tooltip>
      <TooltipTrigger asChild>
        <button type="button" className="fl-hint" aria-label={text}>
          <HelpCircle size={13} aria-hidden />
        </button>
      </TooltipTrigger>
      <TooltipContent side="top" className="max-w-xs">{text}</TooltipContent>
    </Tooltip>
  );
}
