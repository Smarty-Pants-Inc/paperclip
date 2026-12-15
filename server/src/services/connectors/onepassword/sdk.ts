import { createClient, type Client, type ItemCreateParams, type ItemField } from "@1password/sdk";
import { ONEPASSWORD_LIST_ITEMS_DEFAULT_LIMIT, onePasswordArguments } from "./catalog.js";

/** Filter a vault's item summaries by title before they leave the worker, so finding one item stays small. */
export function selectItemSummaries<T extends { title: string }>(items: T[], title: string | undefined, limit: number | undefined) {
  if (title === undefined && limit === undefined) return items; // A vault-only call keeps upstream's plain array.
  const wanted = title?.trim().toLowerCase();
  const matches = wanted
    ? items.filter(item => item.title.toLowerCase().includes(wanted))
      .sort((a, b) => Number(b.title.toLowerCase() === wanted) - Number(a.title.toLowerCase() === wanted))
    : items;
  const cap = limit ?? ONEPASSWORD_LIST_ITEMS_DEFAULT_LIMIT;
  return { items: matches.slice(0, cap), matched: matches.length, truncated: matches.length > cap };
}

export async function executeOnePasswordSdk(token: string, tool: string, parameters: unknown,
  authenticate: (token: string) => Promise<Client> = token => createClient({ auth: token, integrationName: "Paperclip", integrationVersion: "1.0.0" })) {
  const args = onePasswordArguments(tool, parameters);
  const client = await authenticate(token);
  const vaultId = args.vaultId as string, itemId = args.itemId as string;
  switch (tool) {
    case "onepassword_list_vaults": return client.vaults.list();
    case "onepassword_list_items": return selectItemSummaries(await client.items.list(vaultId), args.title as string | undefined, args.limit as number | undefined);
    case "onepassword_get_item": return client.items.get(vaultId, itemId);
    case "onepassword_resolve_secret": return { value: await client.secrets.resolve(args.reference as string) };
    case "onepassword_create_item": return client.items.create(args as unknown as ItemCreateParams);
    case "onepassword_update_item": {
      const current = await client.items.get(vaultId, itemId);
      return client.items.put({ ...current,
        ...(args.title !== undefined ? { title: args.title as string } : {}),
        ...(args.notes !== undefined ? { notes: args.notes as string } : {}),
        ...(args.fields !== undefined ? { fields: args.fields as ItemField[] } : {}),
        ...(args.tags !== undefined ? { tags: args.tags as string[] } : {}),
      });
    }
    case "onepassword_archive_item": await client.items.archive(vaultId, itemId); return { archived: true };
    case "onepassword_delete_item": await client.items.delete(vaultId, itemId); return { deleted: true };
    default: throw new Error("Unknown 1Password action");
  }
}
