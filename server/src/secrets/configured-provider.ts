import { SECRET_PROVIDERS, type SecretProvider } from "@paperclipai/shared";

// The `onepassword` provider links existing items only, so it can never be the deployment's default for new values.
const LINK_ONLY_PROVIDERS: ReadonlySet<SecretProvider> = new Set(["onepassword"]);

export function getConfiguredSecretProvider(): SecretProvider {
  const configuredProvider = process.env.PAPERCLIP_SECRETS_PROVIDER;
  return configuredProvider && SECRET_PROVIDERS.includes(configuredProvider as SecretProvider)
    && !LINK_ONLY_PROVIDERS.has(configuredProvider as SecretProvider)
    ? configuredProvider as SecretProvider
    : "local_encrypted";
}
