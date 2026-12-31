import { useQuery } from "@tanstack/react-query";
import { accessApi } from "@/api/access";
import { describeError } from "@/api/errors";
import { queryKeys } from "@/lib/queryKeys";
import { FloatHint } from "./hint";

/**
 * The line "Default decision owner" for somebody who may not read the member list: the person's name, without the
 * choice. The name comes from the directory that every member may read.
 */
export function OrgOwnerName({ companyId, userId }: { companyId: string; userId: string | null }) {
  const directory = useQuery({
    queryKey: queryKeys.access.companyUserDirectory(companyId),
    queryFn: () => accessApi.listUserDirectory(companyId),
    enabled: !!userId,
  });
  const user = directory.data?.users.find((entry) => entry.principalId === userId)?.user;
  const name = !userId
    ? "Unassigned (no default owner)"
    : user?.name || user?.email || (directory.data ? "Somebody who is no longer a member" : "…");
  return (
    <div className="fl-field">
      <span>
        Default decision owner
        <FloatHint text="When a card needs a person but has no explicit owner, it goes to this user's For you list." />
      </span>
      <span className="fl-set-value">{name}</span>
      {directory.error ? <span role="alert" className="fl-set-note fl-set-problem">{describeError(directory.error).body}</span> : null}
    </div>
  );
}
