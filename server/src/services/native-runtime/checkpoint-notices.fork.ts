import type { UnreadCheckpoint } from "./checkpoint-file.fork.js";

type Kind = UnreadCheckpoint["kind"];
export const checkpointWait = "native_runner_checkpoint_wait";
export const exhausted = "Check the file storage, then press Retry or send a message. No new conversation was started.";
export const openingExpired = "File storage could not supply the saved conversation within ten minutes. This turn stopped. The conversation was kept. Retry or send a message.";
export const fetching = "Fetching the agent's saved conversation from file storage.";
const messages = {
  away: "The file storage cannot be reached at the moment.",
  refused: "The file storage rejected Paperclip's storage credentials.",
  damaged: "The agent's saved conversation is missing or damaged in the file storage.",
};
export function notice(kind: Kind, brief: boolean) {
  return brief ? "Waiting for file storage to fetch the agent's saved conversation."
    : messages[kind] + " Your messages and files are still here. No new conversation was started. Paperclip tries again by itself.";
}

export const checkpointNotices = [openingExpired, exhausted, notice("away", true), notice("away", false), notice("refused", false), notice("damaged", false)];
