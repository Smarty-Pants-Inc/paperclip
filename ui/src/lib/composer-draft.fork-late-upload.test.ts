// @vitest-environment jsdom
import { expect, it } from "vitest";
import { addFinishedDraftUpload, loadDraftAttachments, saveDraftAttachments } from "./composer-draft";

it("a late upload cannot erase a full draft", () => {
  const key = "paperclip:issue-comment-draft:full";
  const files = Array.from({ length: 21 }, (_, i) => {
    const attachmentId = `00000000-0000-4000-8000-${String(i).padStart(12, "0")}`;
    return { attachmentId, name: `${i}.txt`, inline: false, contentPath: `/api/attachments/${attachmentId}/content` };
  });
  saveDraftAttachments(key, files.slice(0, 20));
  addFinishedDraftUpload(key, files[20]!);
  expect(loadDraftAttachments(key).slice(0, 20)).toEqual(files.slice(0, 20));
});
