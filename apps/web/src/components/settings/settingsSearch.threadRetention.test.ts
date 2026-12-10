import { describe, expect, it } from "vite-plus/test";

import { searchSettings } from "./settingsSearch";

describe("thread retention search", () => {
  it("finds the thread rules by the titles shown on their page", () => {
    for (const title of ["Archive settled threads", "Delete archived threads"]) {
      expect(searchSettings(title)[0]?.id, title).toBe("storage-threads");
    }
  });
});
