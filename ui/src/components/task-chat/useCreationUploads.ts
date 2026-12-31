import { useMemo, useReducer } from "react";

type StagedFile = { id: string; file: File };
type Upload<T> = { status: "uploading" | "error" } | { status: "attached"; receipt: T };

export interface CreationUploads {
  key: string;
  pending: boolean;
  failed: boolean;
  ready: boolean;
  start: (id?: string) => void;
  status: (id: string) => Upload<unknown>["status"] | undefined;
}

// Creation forms stage files locally until Send. Keep successful receipts for an
// explicit retry, but never carry them to a different recipient or account.
export function useCreationUploads<T>(
  scope: string,
  files: readonly StagedFile[],
  upload: (file: File) => Promise<T>,
) {
  const cache = useMemo(() => new WeakMap<File, Upload<T>>(), [scope]);
  const [, refresh] = useReducer(n => n + 1, 0);
  const entries = files.map(({ file }) => cache.get(file));
  const statuses = new Map(files.map((item, i) => [item.id, entries[i]?.status]));
  const uploads: CreationUploads = {
    key: JSON.stringify([scope, ...files.map(item => item.id)]),
    pending: entries.some(entry => entry?.status === "uploading"),
    failed: entries.some(entry => entry?.status === "error"),
    ready: entries.every(entry => entry?.status === "attached"),
    status: id => statuses.get(id),
    start(id) {
      for (const item of files) {
        if (id && item.id !== id) continue;
        const file = item.file;
        const previous = cache.get(file);
        if (previous && previous.status !== "error") continue;
        cache.set(file, { status: "uploading" });
        void upload(file).then(
          receipt => cache.set(file, { status: "attached", receipt }),
          () => cache.set(file, { status: "error" }),
        ).then(() => refresh());
      }
      refresh();
    },
  };
  return {
    uploads,
    receipts: entries.flatMap(entry => entry?.status === "attached" ? [entry.receipt] : []),
  };
}
