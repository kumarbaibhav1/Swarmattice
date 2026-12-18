import { describe, expect, it } from "vitest";
import { temporalConnectionOptions } from "./connectionOptions";

describe("temporalConnectionOptions", () => {
  it("defaults to the local plaintext server", () => {
    expect(temporalConnectionOptions({})).toEqual({ address: "localhost:7233" });
  });

  it("enables TLS whenever a Temporal Cloud API key is present", () => {
    expect(
      temporalConnectionOptions({
        TEMPORAL_ADDRESS: " us-east-1.aws.api.temporal.io:7233 ",
        TEMPORAL_API_KEY: " key ",
      }),
    ).toEqual({ address: "us-east-1.aws.api.temporal.io:7233", tls: true, apiKey: "key" });
  });

  it("supports TLS without an API key for self-hosted servers", () => {
    expect(temporalConnectionOptions({ TEMPORAL_TLS: "true" })).toEqual({
      address: "localhost:7233",
      tls: true,
    });
    expect(temporalConnectionOptions({ TEMPORAL_TLS: "0", TEMPORAL_API_KEY: "  " })).toEqual({
      address: "localhost:7233",
    });
  });
});
