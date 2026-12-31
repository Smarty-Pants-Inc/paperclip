import { useState, type FormEvent } from "react";
import { useMutation, useQuery, useQueryClient } from "@tanstack/react-query";
import type { Smart } from "@paperclipai/shared";
import { describeError } from "@/api/errors";
import { smartsApi } from "@/api/smarts";
import { Button } from "@/components/ui/button";
import { Dialog, DialogContent, DialogHeader, DialogTitle } from "@/components/ui/dialog";
import { Input } from "@/components/ui/input";
import { Label } from "@/components/ui/label";
import { NativeSelect } from "@/components/ui/select";
import { companyProjectsQuery } from "@/lib/company-projects-query";
import { queryKeys } from "@/lib/queryKeys";

/** Mount it only while it's open, so each New starts empty. */
export function NewSmartDialog({ companyId, onClose, onCreated }: {
  companyId: string;
  onClose: () => void;
  onCreated: (smart: Smart) => void;
}) {
  const client = useQueryClient();
  const [title, setTitle] = useState("");
  const [projectId, setProjectId] = useState("");
  const projects = useQuery(companyProjectsQuery(companyId));
  const project = projects.data?.find(item => item.id === projectId);
  const create = useMutation({
    mutationFn: () => smartsApi.create(companyId, { title: title.trim(), projectId: projectId || null }),
    onSuccess: (smart) => {
      client.setQueryData(queryKeys.smarts.detail(companyId, smart.id), smart);
      void client.invalidateQueries({ queryKey: queryKeys.smarts.all(companyId) });
    },
  });

  function submit(event: FormEvent) {
    event.preventDefault();
    // Only while this dialog is open: whoever has closed it, or begun another one, stays where they are.
    if (title.trim() && !create.isPending) create.mutate(undefined, { onSuccess: onCreated });
  }

  return (
    <Dialog open onOpenChange={(open) => { if (!open) onClose(); }}>
      <DialogContent aria-describedby={undefined} className="sm:max-w-md">
        <DialogHeader>
          <DialogTitle>New Smart</DialogTitle>
        </DialogHeader>
        <form onSubmit={submit} className="space-y-4">
          <div className="space-y-1.5">
            <Label htmlFor="new-smart-title">Name</Label>
            <Input id="new-smart-title" value={title} onChange={event => setTitle(event.target.value)} maxLength={200} autoFocus />
          </div>
          <div className="space-y-1.5">
            <Label htmlFor="new-smart-project">Project</Label>
            <NativeSelect id="new-smart-project" value={projectId} onChange={event => setProjectId(event.target.value)}
              aria-describedby="new-smart-readers">
              <option value="">None</option>
              {projects.data?.map(item => <option key={item.id} value={item.id}>{item.name}</option>)}
            </NativeSelect>
            <p id="new-smart-readers" className="text-xs text-muted-foreground">
              {project?.visibility === "private"
                ? "Only people who may open this project can open it."
                : "Everybody in the organization can open it."}
            </p>
            {projects.error && <p role="alert" className="text-xs text-destructive">Couldn’t load the projects. Close this and try again.</p>}
          </div>
          {create.error && <p role="alert" className="text-sm text-destructive">{describeError(create.error).body}</p>}
          <div className="flex items-center justify-between gap-2">
            <Button type="button" variant="ghost" onClick={onClose}>Cancel</Button>
            <Button type="submit" disabled={!title.trim() || create.isPending}>{create.isPending ? "Creating…" : "Create"}</Button>
          </div>
        </form>
      </DialogContent>
    </Dialog>
  );
}
