import { describe, expect, it } from "vitest";

import { assertTrustedPublishingNpm } from "../../../scripts/publish/require-npm.ts";

describe("assertTrustedPublishingNpm", () => {
  it.each(["11.5.1", "11.19.1", "11.19.1\n", "11.10.0", "12.0.0"])("accepts npm %j", (version) => {
    expect(() => assertTrustedPublishingNpm(version)).not.toThrow();
  });

  it.each(["11.5.0", "11.4.9", "10.99.99", "9.9.9"])("refuses npm %s", (version) => {
    expect(() => assertTrustedPublishingNpm(version)).toThrow("predates trusted publishing");
  });

  it.each(["", "11.5", "v11.5.1", "11.19.1-pre.0"])("refuses malformed %j", (version) => {
    expect(() => assertTrustedPublishingNpm(version)).toThrow("unrecognized npm version");
  });
});
