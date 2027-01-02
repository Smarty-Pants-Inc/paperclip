import { useLayoutEffect, useRef } from "react";
import { useQuery } from "@tanstack/react-query";
import { accessApi } from "@/api/access";
import { ApiError } from "@/api/client";
import { useCompany } from "@/context/CompanyContext";
import { queryKeys } from "@/lib/queryKeys";
import { isFloat } from "./float";
import "./settings-pages.css";

const refused = (error: unknown) => error instanceof ApiError && error.status === 403;

/** Whether the server lets this person keep keys of his own: a viewer may write nothing. Unknown until it has answered. */
function useMayHaveOwnKeys(enabled: boolean): boolean | undefined {
  const { selectedCompanyId } = useCompany();
  const { data: access } = useQuery({
    queryKey: queryKeys.access.currentBoardAccess,
    queryFn: () => accessApi.getCurrentBoardAccess(),
    staleTime: 30_000,
    enabled,
  });
  if (!access) return undefined;
  if (access.source === "local_implicit" || access.isInstanceAdmin) return true;
  return access.memberships?.find((membership) => membership.companyId === selectedCompanyId)?.membershipRole !== "viewer";
}

/**
 * In Float a Settings row whose page only refuses this person is left out. This decides what is drawn and changes no
 * right: each address still opens, and the server answers it as before.
 *
 * - People: the page asks for the list of members and shows nothing else if that is refused. The server is asked the
 *   same question, because a member can hold the right without the role.
 * - Keys: a viewer gets a refusal on the shared keys and can write none of his own.
 */
export function useRowsThatAnswer<T extends { key: string }>(rows: T[]): T[] {
  const float = isFloat();
  const { selectedCompanyId } = useCompany();
  const mayHaveOwnKeys = useMayHaveOwnKeys(float);
  const { data: access } = useQuery({
    queryKey: queryKeys.access.currentBoardAccess,
    queryFn: () => accessApi.getCurrentBoardAccess(),
    staleTime: 30_000,
    enabled: float,
  });
  const members = useQuery({
    queryKey: queryKeys.access.companyMembers(selectedCompanyId ?? ""),
    queryFn: () => accessApi.listMembers(selectedCompanyId!),
    enabled: float && !!selectedCompanyId,
    staleTime: 60_000,
    refetchOnWindowFocus: false,
    retry: (count, error) => !refused(error) && count < 2,
  });
  if (!float) return rows;

  const serverAdmin = access?.source === "local_implicit" || access?.isInstanceAdmin === true;
  const role = access?.memberships?.find((membership) => membership.companyId === selectedCompanyId)?.membershipRole;
  // Until the server has answered, only somebody who almost surely may use People sees its row: it must not flash.
  const people = members.data !== undefined
    || (members.isError ? !refused(members.error) : serverAdmin || role === "owner" || role === "admin");
  return rows.filter((row) => (row.key !== "people" || people) && (row.key !== "keys" || mayHaveOwnKeys === true));
}

/**
 * Keys opens on a person's own keys when the shared list refuses him. Once per visit, and never over an address that
 * asks for something in particular.
 */
export function useOwnKeysFirst(refusal: unknown, askedForSomething: boolean, openOwnKeys: () => void) {
  const done = useRef(false);
  const mayHaveOwnKeys = useMayHaveOwnKeys(isFloat() && refused(refusal));
  useLayoutEffect(() => {
    if (done.current || !isFloat() || askedForSomething || !refused(refusal) || mayHaveOwnKeys !== true) return;
    done.current = true;
    openOwnKeys();
  }, [refusal, askedForSomething, mayHaveOwnKeys, openOwnKeys]);
}
