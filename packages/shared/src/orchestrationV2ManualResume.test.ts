import { describe, expect, it } from "vite-plus/test";

import { canResumeThread, deriveResumableRunId } from "./orchestrationV2ManualContinuation.ts";

const run = (id: string, status: string) => ({
  id,
  status,
  startedAt: "2026-12-01T00:00:00.000Z",
  endedAt: "2026-12-01T00:01:00.000Z",
  createdAt: "2026-12-01T00:00:00.000Z",
});

const projection = (runs: ReadonlyArray<ReturnType<typeof run>>) =>
  ({
    runs,
    attempts: [],
    providerTurns: [],
    providerThreads: [],
    providerSessions: [],
    turnItems: [],
  }) as never;

describe("deriveResumableRunId", () => {
  it("resumes the latest run when it was interrupted", () => {
    expect(deriveResumableRunId(projection([run("run-1", "interrupted")]), null)).toBe("run-1");
  });

  it("has nothing to resume after a completed run or with no run at all", () => {
    expect(deriveResumableRunId(projection([run("run-1", "completed")]), null)).toBeNull();
    expect(deriveResumableRunId(projection([]), null)).toBeNull();
  });

  it("resumes a failed run only for a usage limit", () => {
    expect(deriveResumableRunId(projection([run("run-1", "failed")]), null)).toBeNull();
  });
});

describe("canResumeThread", () => {
  const pending = { runtimeRequests: [{ status: "pending" }] } as never;
  const none = { runtimeRequests: [] } as never;

  it("refuses a continuation while a request is pending", () => {
    expect(canResumeThread(pending, "run-1" as never, false)).toBe(false);
    expect(canResumeThread(none, "run-1" as never, false)).toBe(true);
  });

  it("falls back to the held queue when there is no run to continue", () => {
    expect(canResumeThread(none, null, true)).toBe(true);
    expect(canResumeThread(none, null, false)).toBe(false);
  });
});
