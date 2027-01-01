import { normalizeEscapedLineBreaks } from "@paperclipai/shared/validators/text";
import type { NextFunction, Request, Response } from "express";
import { unprocessable } from "../errors.js";

// An agent that posts `$(cat file)` sends the shell's error line when the file is gone. Only a text that is nothing but
// that one line counts: it starts with the program's name ("cat: ", "bash: ") and ends with the shell's message. A first
// word with a capital letter ("Blocked: ") is not a program's name.
const SHELL_ERROR_LINE =
  /^[^\s:A-Z][^\s:]*: (?:.*: )?(?:No such file or directory|Permission denied|Is a directory|Not a directory|command not found)$/;

export function refuseShellErrorText(text: unknown): void {
  // A final newline from a file must not disable escape decoding. Trim again for escaped trailing breaks.
  if (typeof text !== "string" || !SHELL_ERROR_LINE.test(normalizeEscapedLineBreaks(text.trim()).trim())) return;
  throw unprocessable(
    "Nothing was saved. This text is only a shell error, so the file you wanted to send was probably not there. "
      + "Check the text and send it again. To report the error itself, add a sentence of your own.",
    { code: "text_is_shell_error" },
  );
}

/** For routes an agent writes through. A person's text is never refused. */
export const refuseAgentShellErrorText = (field: "body" | "comment" | "description") =>
  (req: Request, _res: Response, next: NextFunction) => {
    if (req.actor.type === "agent") refuseShellErrorText(req.body?.[field]);
    next();
  };
