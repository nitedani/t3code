import { describe, expect, it } from "vite-plus/test";

import { searchSettings } from "./settingsSearch";

describe("searchSettings (thread retention)", () => {
  it("finds the settled and archived threads section", () => {
    for (const [query, expectedId] of [
      ["Archive settled threads", "storage-threads"],
      ["Delete archived threads", "storage-threads"],
    ] as const) {
      expect(searchSettings(query)[0]?.id).toBe(expectedId);
    }
  });
});
