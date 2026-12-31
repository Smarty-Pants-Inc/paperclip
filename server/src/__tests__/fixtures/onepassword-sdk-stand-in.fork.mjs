// Fork: stands in for the `@1password/sdk` package inside the provider's worker (see helpers/onepassword-stand-in.fork.ts). An item comes
// from the test's own small 1Password, whose address is in this module's URL. The error classes are the package's own.
import sdk from "../../../node_modules/@1password/sdk/dist/sdk.js";

export const { AuthExpiredError, DesktopSessionExpiredError, RateLimitExceededError } = sdk;
const address = new URL(import.meta.url).searchParams.get("address");

export async function createClient() {
  return {
    items: {
      async get(vaultId, itemId) {
        const response = await fetch(`${address}/${vaultId}/${itemId}`);
        if (!response.ok) throw new Error(await response.text());
        return response.json();
      },
    },
  };
}
