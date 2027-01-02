import { useContext } from "react";
import { Trash2 } from "lucide-react";
import { PersonDeleteContext, type FileOfTask } from "@/context/PersonDeleteContext";

/** Stands at a file of the task, wherever the page shows one. The page asks the question: the row can leave before the delete is done. */
export function DeleteFileButton({ className, ...file }: FileOfTask & { className: string }) {
  const ask = useContext(PersonDeleteContext)?.askToDeleteFile;
  return ask ? (
    <button type="button" className={className} aria-label={`Delete ${file.filename}`} title="Delete" onClick={() => ask(file)}>
      <Trash2 className="h-3 w-3" aria-hidden="true" />
    </button>
  ) : null;
}
