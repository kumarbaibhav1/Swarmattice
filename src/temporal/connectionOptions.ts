// Shared by the web tier's Temporal client and the always-on Worker, so both
// sides of a deployment dial the same server the same way. Kept out of
// constants.ts on purpose: workflow code is bundled into Temporal's sandbox and
// must not read process.env.

export interface TemporalConnectionOptions {
  address: string;
  tls?: true;
  apiKey?: string;
}

const TRUE_VALUES = new Set(["1", "true", "yes"]);

/**
 * Local Compose runs Temporal without TLS. Temporal Cloud requires TLS plus an
 * API key, so setting TEMPORAL_API_KEY turns TLS on implicitly; TEMPORAL_TLS=1
 * covers a self-hosted server behind TLS without an API key.
 */
export function temporalConnectionOptions(
  env: Readonly<Record<string, string | undefined>> = process.env,
): TemporalConnectionOptions {
  const address = env.TEMPORAL_ADDRESS?.trim() || "localhost:7233";
  const apiKey = env.TEMPORAL_API_KEY?.trim() || undefined;
  const tls = Boolean(apiKey) || TRUE_VALUES.has(env.TEMPORAL_TLS?.trim().toLowerCase() ?? "");

  return {
    address,
    ...(tls ? { tls: true as const } : {}),
    ...(apiKey ? { apiKey } : {}),
  };
}
