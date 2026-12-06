import { expect, it } from "vite-plus/test";

import { DEFAULT_FOLLOW_UP_BEHAVIOR } from "./followUpBehavior";

it("defaults mobile follow-ups to queue", () => {
  expect(DEFAULT_FOLLOW_UP_BEHAVIOR).toBe("queue");
});
