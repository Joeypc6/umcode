import type { ThreadId } from "@t3tools/contracts";
import * as Effect from "effect/Effect";

import * as ThreadManagementService from "../../orchestration-v2/ThreadManagementService.ts";

const ACTIVE_STATUSES = new Set(["pending", "running", "waiting"]);

export const readLive = Effect.fn("fronts.readLive")(function* (threadId: ThreadId) {
  const threads = yield* ThreadManagementService.ThreadManagementService;
  const { subagents } = yield* threads.getThreadRecords(threadId, ["subagents"], {
    omitSettledSubagents: true,
  });
  const shell = yield* threads.getThreadShell(threadId);
  return {
    runningDelegates: subagents.filter(
      (subagent) =>
        subagent.origin === "app_owned" &&
        subagent.completedAt === null &&
        ACTIVE_STATUSES.has(subagent.status),
    ).length,
    watchedPullRequests: (shell?.pullRequests ?? []).filter((link) => link.watch !== undefined)
      .length,
  };
});
