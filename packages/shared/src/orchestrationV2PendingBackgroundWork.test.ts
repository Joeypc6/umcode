import { describe, expect, it } from "vite-plus/test";
import { ProviderInstanceId, ProviderThreadId } from "@t3tools/contracts";
import {
  backgroundWorkHoldsCompletion,
  backgroundWorkIdentity,
  backgroundWorkParksThread,
  derivePendingBackgroundWork,
  monitorHoldsWakeCompletion,
  outlivingToolTaskId,
} from "./orchestrationV2PendingBackgroundWork.ts";

describe("backgroundWorkHoldsCompletion", () => {
  it.each([
    ["a dev server", false, [{ taskId: "dev", kind: "command" }]],
    ["a dev server's watchdog monitor", false, [{ taskId: "watch", kind: "monitor" }]],
    ["a command the agent waits on", true, [{ taskId: "tests", kind: "command", awaited: true }]],
    ["a subagent", true, [{ taskId: "review", kind: "subagent" }]],
  ] as const)("with %s pending, holds completion: %s", (_case, holds, tasks) => {
    expect(backgroundWorkHoldsCompletion(tasks)).toBe(holds);
  });
});

describe("backgroundWorkParksThread", () => {
  const subagent = [{ kind: "subagent" as const }];
  it.each([
    [
      "no run is active",
      { activeRunId: null, status: "completed", pendingBackgroundTasks: subagent },
      true,
    ],
    [
      "a run is active",
      { activeRunId: "run-1", status: "running", pendingBackgroundTasks: subagent },
      false,
    ],
    [
      "a follow-up is queued",
      { activeRunId: null, status: "queued", pendingBackgroundTasks: subagent },
      false,
    ],
    [
      "the thread is waiting on an awaited command",
      {
        activeRunId: null,
        status: "waiting",
        pendingBackgroundTasks: [{ kind: "command" as const, awaited: true as const }],
      },
      true,
    ],
    [
      "only an unawaited command remains",
      {
        activeRunId: null,
        status: "completed",
        pendingBackgroundTasks: [{ kind: "command" as const }],
      },
      false,
    ],
    ["no roster is supplied", { activeRunId: null, status: "completed" }, false],
  ])("when %s: %s", (_case, thread, parks) => {
    expect(backgroundWorkParksThread(thread)).toBe(parks);
  });
});

describe("derivePendingBackgroundWork", () => {
  it("takes each subagent item's instance from its joined owner", () => {
    const owner = ProviderInstanceId.make("claude-owner");
    const tasks = derivePendingBackgroundWork({
      latestRun: { id: "run-1" as never, ordinal: 1, status: "completed" },
      providerThreads: [],
      turnItems: [
        {
          id: "owned-item",
          owningProviderInstanceId: owner,
          type: "subagent",
          status: "running",
          title: null,
        },
        { id: "unknown-item", type: "subagent", status: "running", title: null },
      ],
    });
    expect(tasks).toEqual([
      { taskId: "owned-item", kind: "subagent", providerInstanceId: owner },
      { taskId: "unknown-item", kind: "subagent" },
    ]);
  });

  it("takes a roster subagent's instance from its owning provider thread", () => {
    const owner = ProviderInstanceId.make("claude-owner");
    const tasks = derivePendingBackgroundWork({
      latestRun: { id: "run-1" as never, ordinal: 1, status: "completed" },
      providerThreads: [
        {
          id: ProviderThreadId.make("pt-owner"),
          providerInstanceId: owner,
          pendingBackgroundTasks: [
            {
              taskId: "roster-item",
              kind: "subagent",
              providerInstanceId: ProviderInstanceId.make("other"),
            },
          ],
        },
      ],
      turnItems: [],
    });
    expect(tasks).toEqual([{ taskId: "roster-item", kind: "subagent", providerInstanceId: owner }]);
  });

  describe("while a run is live", () => {
    const run1 = { id: "run-1" as never, ordinal: 1, status: "running" as const };
    const run2 = { id: "run-2" as never, ordinal: 2, status: "running" as const };
    const doneRun1 = { ...run1, status: "completed" as const };
    const command = (id: string, runId: string, status: "running" | "completed" = "running") => ({
      id: `item-${id}` as never,
      type: "command_execution" as const,
      status,
      title: id,
      runId,
      nativeItemRef: { nativeId: id },
      input: id,
    });

    it("lists a roster task the first live run launched and hides that run's own command", () => {
      const tasks = derivePendingBackgroundWork({
        latestRun: run1,
        providerThreads: [
          {
            id: "pt-1" as never,
            pendingBackgroundTasks: [{ taskId: "bg-1", description: "sleep 20", kind: "command" }],
          },
        ],
        turnItems: [command("cmd-1", "run-1")],
        runs: [run1],
      });
      expect(tasks).toEqual([{ taskId: "bg-1", description: "sleep 20", kind: "command" }]);
    });

    it("keeps excluding the latest running run's items when activeRunId is omitted", () => {
      expect(
        derivePendingBackgroundWork({
          latestRun: run1,
          providerThreads: [],
          turnItems: [command("cmd-1", "run-1")],
        }),
      ).toEqual([]);
    });

    it("lists a prior run's command while a later run is live and hides the live run's", () => {
      const tasks = derivePendingBackgroundWork({
        latestRun: run2,
        providerThreads: [],
        turnItems: [command("old", "run-1"), command("live", "run-2")],
        activeRunId: "run-2",
        runs: [doneRun1, run2],
      });
      expect(tasks.map((task) => task.taskId)).toEqual(["old"]);
    });

    it("drops a roster task whose taskId names a live run's active item", () => {
      const tasks = derivePendingBackgroundWork({
        latestRun: run2,
        providerThreads: [
          { id: "pt-1" as never, pendingBackgroundTasks: [{ taskId: "live", kind: "command" }] },
        ],
        turnItems: [command("live", "run-2")],
        activeRunId: "run-2",
        runs: [doneRun1, run2],
      });
      expect(tasks).toEqual([]);
    });

    it("keeps a roster task rolled back with its run while a later run is completed or live", () => {
      const rolledBack = { ...run1, status: "rolled_back" as const };
      const providerThreads = [
        {
          id: "pt-1" as never,
          pendingBackgroundTasks: [
            { taskId: "bg-1", kind: "command" as const, runId: "run-1" as never },
          ],
        },
      ];
      const completed = { ...run2, status: "completed" as const };
      expect(
        derivePendingBackgroundWork({
          latestRun: completed,
          providerThreads,
          turnItems: [],
          runs: [completed],
        }).map((task) => task.taskId),
      ).toEqual(["bg-1"]);
      expect(
        derivePendingBackgroundWork({
          latestRun: run2,
          providerThreads,
          turnItems: [],
          activeRunId: "run-2",
          runs: [run2],
        }).map((task) => task.taskId),
      ).toEqual(["bg-1"]);
      expect(
        derivePendingBackgroundWork({
          latestRun: rolledBack,
          providerThreads,
          turnItems: [],
          runs: [rolledBack],
          pullRequests: [],
        }),
      ).toEqual([]);
    });

    it("never matches a roster task's nativeItemId against live items", () => {
      const tasks = derivePendingBackgroundWork({
        latestRun: run2,
        providerThreads: [
          {
            id: "pt-1" as never,
            pendingBackgroundTasks: [
              { taskId: "task-1", nativeItemId: "X", kind: "background_task" },
            ],
          },
        ],
        turnItems: [command("X", "run-2")],
        activeRunId: "run-2",
        runs: [run2],
      });
      expect(tasks.map((task) => task.taskId)).toEqual(["task-1"]);
    });

    it("lists the roster task once its live item settles before the roster clears", () => {
      const tasks = derivePendingBackgroundWork({
        latestRun: run2,
        providerThreads: [
          { id: "pt-1" as never, pendingBackgroundTasks: [{ taskId: "X", kind: "command" }] },
        ],
        turnItems: [command("X", "run-2", "completed")],
        activeRunId: "run-2",
        runs: [run2],
      });
      expect(tasks.map((task) => task.taskId)).toEqual(["X"]);
    });

    it("does not let a live non-background item filter the roster", () => {
      const tasks = derivePendingBackgroundWork({
        latestRun: run2,
        providerThreads: [
          { id: "pt-1" as never, pendingBackgroundTasks: [{ taskId: "X", kind: "command" }] },
        ],
        turnItems: [
          {
            id: "item-search" as never,
            type: "file_search",
            status: "running",
            title: null,
            runId: "run-2",
            nativeItemRef: { nativeId: "X" },
          },
        ],
        activeRunId: "run-2",
        runs: [run2],
      });
      expect(tasks.map((task) => task.taskId)).toEqual(["X"]);
    });

    it("treats a queued latest run as live for its own items only", () => {
      const queued = { id: "run-3" as never, ordinal: 3, status: "queued" as const };
      const tasks = derivePendingBackgroundWork({
        latestRun: queued,
        providerThreads: [],
        turnItems: [command("old", "run-1"), command("queued-item", "run-3")],
        runs: [doneRun1, queued],
      });
      expect(tasks.map((task) => task.taskId)).toEqual(["old"]);
    });
  });

  it("does not keep a settled parent waiting for an idle child", () => {
    expect(
      derivePendingBackgroundWork({
        latestRun: { id: "run-1" as never, ordinal: 1, status: "completed" },
        providerThreads: [],
        turnItems: [{ id: "idle-child", type: "subagent", status: "idle", title: "Review" }],
      }),
    ).toEqual([]);
  });

  it("returns pending work when the latest run is waiting (post-success, pre-checkpoint)", () => {
    const tasks = derivePendingBackgroundWork({
      latestRun: { id: "run-1" as never, ordinal: 1, status: "waiting" },
      providerThreads: [{ id: "pt-1" as never }],
      turnItems: [
        {
          id: "item-1" as never,
          type: "command_execution",
          status: "running",
          title: "npm test",
          nativeItemRef: { nativeId: "cmd-1" },
          input: "npm test",
        },
      ],
    });
    expect(tasks).toEqual([{ taskId: "cmd-1", description: "npm test", kind: "command" }]);
  });

  it("excludes rolled_back items when the latest run is waiting", () => {
    const tasks = derivePendingBackgroundWork({
      latestRun: { id: "run-2" as never, ordinal: 2, status: "waiting" },
      providerThreads: [{ id: "pt-1" as never }],
      runs: [
        { id: "run-1" as never, ordinal: 1, status: "rolled_back" },
        { id: "run-2" as never, ordinal: 2, status: "waiting" },
      ],
      turnItems: [
        {
          id: "item-old" as never,
          type: "command_execution",
          status: "running",
          title: "from rolled-back run",
          runId: "run-1",
          nativeItemRef: { nativeId: "cmd-old" },
          input: "sleep 99",
        },
        {
          id: "item-new" as never,
          type: "command_execution",
          status: "running",
          title: "still pending",
          runId: "run-2",
          nativeItemRef: { nativeId: "cmd-new" },
          input: "npm test",
        },
      ],
    });
    expect(tasks).toEqual([
      {
        taskId: "cmd-new",
        description: "still pending",
        kind: "command",
      },
    ]);
  });

  it("includes nonterminal turn items and excludes completed ones", () => {
    const tasks = derivePendingBackgroundWork({
      latestRun: { id: "run-1" as never, ordinal: 1, status: "completed" },
      providerThreads: [{ id: "pt-1" as never }],
      turnItems: [
        {
          id: "item-1" as never,
          type: "command_execution",
          status: "running",
          title: "npm test",
          nativeItemRef: { nativeId: "cmd-1" },
          input: "npm test",
        },
        {
          id: "item-2" as never,
          type: "command_execution",
          status: "completed",
          title: "done",
          nativeItemRef: { nativeId: "cmd-2" },
          input: "echo done",
        },
      ],
    });
    expect(tasks).toEqual([{ taskId: "cmd-1", description: "npm test", kind: "command" }]);
  });

  it("dedupes roster entries against turn items by native task id", () => {
    const tasks = derivePendingBackgroundWork({
      latestRun: { id: "run-1" as never, ordinal: 1, status: "completed" },
      providerThreads: [
        {
          id: "pt-1" as never,
          pendingBackgroundTasks: [
            { taskId: "task-9", description: "Agent review", kind: "background_task" },
          ],
        },
      ],
      turnItems: [
        {
          id: "item-sub" as never,
          type: "subagent",
          status: "running",
          title: "Agent review",
          nativeItemRef: { nativeId: "task-9" },
          prompt: "review the plan",
        },
      ],
    });
    expect(tasks).toEqual([
      { taskId: "task-9", description: "Agent review", kind: "background_task" },
    ]);
  });

  it("excludes Grok persistent monitors", () => {
    const tasks = derivePendingBackgroundWork({
      latestRun: { id: "run-1" as never, ordinal: 1, status: "completed" },
      providerThreads: [{ id: "pt-1" as never }],
      turnItems: [
        {
          id: "item-1" as never,
          type: "dynamic_tool",
          status: "running",
          title: "monitor logs",
          nativeItemRef: { nativeId: "mon-1" },
          input: { persistent: true, command: "tail -f" },
        },
        {
          id: "item-2" as never,
          type: "dynamic_tool",
          status: "running",
          title: "finite monitor",
          nativeItemRef: { nativeId: "mon-2" },
          input: { persistent: false, command: "sleep 5" },
        },
      ],
    });
    expect(tasks).toEqual([
      { taskId: "mon-2", description: "finite monitor", kind: "background_task" },
    ]);
  });

  it("returns empty when the latest run is rolled_back even with a nonempty roster", () => {
    const tasks = derivePendingBackgroundWork({
      latestRun: { id: "run-1" as never, ordinal: 1, status: "rolled_back" },
      providerThreads: [
        {
          id: "pt-1" as never,
          pendingBackgroundTasks: [{ taskId: "bg-1", description: "sleep 20", kind: "command" }],
        },
      ],
      turnItems: [
        {
          id: "item-1" as never,
          type: "command_execution",
          status: "running",
          title: "abandoned",
          runId: "run-1",
          nativeItemRef: { nativeId: "cmd-1" },
          input: "sleep 99",
        },
      ],
    });
    expect(tasks).toEqual([]);
  });

  it("does not reclassify an older active run's own items as background work", () => {
    const tasks = derivePendingBackgroundWork({
      latestRun: { id: "run-2" as never, ordinal: 2, status: "cancelled" },
      providerThreads: [
        {
          id: "pt-1" as never,
          pendingBackgroundTasks: [{ taskId: "provider-task", kind: "background_task" }],
        },
      ],
      runs: [
        { id: "run-1" as never, ordinal: 1, status: "running" },
        { id: "run-2" as never, ordinal: 2, status: "cancelled" },
      ],
      turnItems: [
        {
          id: "item-active" as never,
          type: "command_execution",
          status: "running",
          title: "foreground work",
          runId: "run-1",
          nativeItemRef: { nativeId: "cmd-active" },
          input: "vp check",
        },
      ],
    });

    expect(tasks).toEqual([{ taskId: "provider-task", kind: "background_task" }]);
  });

  it("includes items with a null run id even when runs list has rolled_back rows", () => {
    const tasks = derivePendingBackgroundWork({
      latestRun: { id: "run-1" as never, ordinal: 1, status: "completed" },
      providerThreads: [{ id: "pt-1" as never }],
      runs: [{ id: "run-1" as never, ordinal: 1, status: "rolled_back" }],
      turnItems: [
        {
          id: "item-null-run" as never,
          type: "command_execution",
          status: "running",
          title: "orphan item",
          runId: null,
          nativeItemRef: { nativeId: "cmd-null" },
          input: "echo orphan",
        },
      ],
    });
    expect(tasks).toEqual([
      {
        taskId: "cmd-null",
        description: "orphan item",
        kind: "command",
      },
    ]);
  });
});

describe("derivePendingBackgroundWork kinds", () => {
  it("keeps the roster's kinds and names turn items by their type", () => {
    const tasks = derivePendingBackgroundWork({
      latestRun: { id: "run-1" as never, ordinal: 1, status: "completed" },
      providerThreads: [
        {
          id: "pt-1" as never,
          pendingBackgroundTasks: [
            { taskId: "bash", kind: "command" },
            { taskId: "tests", kind: "command", awaited: true },
            { taskId: "watch", kind: "monitor" },
            { taskId: "workflow", kind: "background_task" },
            {
              taskId: "followup",
              kind: "subagent",
              description: "Review src/math.ts",
              childThreadId: "thread:child" as never,
            },
          ],
        },
      ],
      turnItems: [
        {
          id: "item-sub" as never,
          type: "subagent",
          status: "running",
          title: "Review src/math.ts",
          nativeItemRef: { nativeId: "sub" },
          childThreadId: "thread:child" as never,
        },
        {
          id: "item-sub-followup" as never,
          type: "subagent",
          status: "waiting",
          title: "Review src/math.ts",
          childThreadId: "thread:child" as never,
        },
        {
          id: "item-sub-other" as never,
          type: "subagent",
          status: "running",
          title: "Review src/math.ts",
          childThreadId: "thread:other" as never,
        },
        {
          id: "item-cmd" as never,
          type: "command_execution",
          status: "running",
          title: null,
          nativeItemRef: { nativeId: "cmd" },
          input: "npm test",
        },
      ],
    });
    expect(tasks).toEqual([
      { taskId: "bash", kind: "command" },
      { taskId: "tests", kind: "command", awaited: true },
      { taskId: "watch", kind: "monitor" },
      { taskId: "workflow", kind: "background_task" },
      {
        taskId: "followup",
        description: "Review src/math.ts",
        kind: "subagent",
        childThreadId: "thread:child",
      },
      {
        taskId: "item-sub-other",
        description: "Review src/math.ts",
        kind: "subagent",
        childThreadId: "thread:other",
      },
      { taskId: "cmd", description: "npm test", kind: "command" },
    ]);
  });

  describe("pull request watches", () => {
    const watch = {
      startedAt: "2026-10-05T00:00:00.000Z",
      headSha: null,
      failedChecks: [],
      passed: false,
      passedChecks: [],
      remarksThrough: "2026-10-05T00:00:00.000Z",
      remarkIds: [],
      conflicting: false,
      wakes: 0,
    };
    const link = (
      number: number,
      extra: {
        source?: "agent" | "stack-dismissed";
        watched?: boolean;
        state?: "open" | "closed" | "merged";
      },
    ) => ({
      host: "github.com",
      repository: "acme/app",
      number,
      url: `https://github.com/acme/app/pull/${number}`,
      source: extra.source ?? "agent",
      snapshot: extra.state === undefined ? null : { state: extra.state },
      ...(extra.watched === false ? {} : { watch }),
    });
    const pullRequests = [
      link(1, {}),
      link(2, { watched: false }),
      link(3, { source: "stack-dismissed" }),
      link(4, { state: "merged" }),
      link(5, { state: "closed" }),
    ];

    it("keeps a settled run waiting on each visible watch, as an awaited monitor", () => {
      const tasks = derivePendingBackgroundWork({
        latestRun: { id: "run-1" as never, ordinal: 1, status: "completed" },
        providerThreads: [],
        turnItems: [],
        pullRequests,
      });
      expect(tasks).toEqual([
        {
          taskId: "pull-request-watch:github.com/acme/app#1",
          description: "Watching pull request #1",
          kind: "monitor",
          awaited: true,
        },
        {
          taskId: "pull-request-watch:github.com/acme/app#4",
          description: "Watching pull request #4",
          kind: "monitor",
          awaited: true,
        },
        {
          taskId: "pull-request-watch:github.com/acme/app#5",
          description: "Watching pull request #5",
          kind: "monitor",
          awaited: true,
        },
      ]);
      expect(backgroundWorkHoldsCompletion(tasks)).toBe(true);
    });

    it("keeps a thread that never ran waiting on its watch", () => {
      expect(
        derivePendingBackgroundWork({
          latestRun: null,
          providerThreads: [],
          turnItems: [],
          pullRequests,
        }).map((task) => task.taskId),
      ).toEqual([
        "pull-request-watch:github.com/acme/app#1",
        "pull-request-watch:github.com/acme/app#4",
        "pull-request-watch:github.com/acme/app#5",
      ]);
    });

    it("keeps watching after a rewind while dropping the rolled-back run's work", () => {
      const tasks = derivePendingBackgroundWork({
        latestRun: { id: "run-2" as never, ordinal: 2, status: "rolled_back" },
        providerThreads: [
          {
            id: "pt-1" as never,
            pendingBackgroundTasks: [{ taskId: "bg-1", description: "sleep 20", kind: "command" }],
          },
        ],
        turnItems: [
          {
            id: "item-1" as never,
            type: "command_execution",
            status: "running",
            title: "abandoned",
            runId: "run-2",
            nativeItemRef: { nativeId: "cmd-1" },
            input: "sleep 99",
          },
        ],
        pullRequests: [link(1, { state: "open" })],
      });
      expect(tasks).toEqual([
        {
          taskId: "pull-request-watch:github.com/acme/app#1",
          description: "Watching pull request #1",
          kind: "monitor",
          awaited: true,
        },
      ]);
      expect(backgroundWorkHoldsCompletion(tasks)).toBe(true);
    });

    it("stops a watch whose checks all finished from holding the thread, while still listing it", () => {
      const tasks = derivePendingBackgroundWork({
        latestRun: { id: "run-1" as never, ordinal: 1, status: "completed" },
        providerThreads: [],
        turnItems: [],
        pullRequests: [{ ...link(1, {}), watch: { ...watch, passed: true, checksPending: false } }],
      });
      expect(tasks).toEqual([
        {
          taskId: "pull-request-watch:github.com/acme/app#1",
          description: "Watching pull request #1",
          kind: "monitor",
        },
      ]);
      expect(backgroundWorkHoldsCompletion(tasks)).toBe(false);
      // Unlike a monitor that wakes per line, it lets a comment wake's run complete too.
      expect(
        monitorHoldsWakeCompletion({
          latestRunBackgroundWake: true,
          pendingBackgroundTasks: tasks,
        }),
      ).toBe(false);
      expect(
        monitorHoldsWakeCompletion({
          latestRunBackgroundWake: true,
          pendingBackgroundTasks: [...tasks, { taskId: "tail", kind: "monitor" }],
        }),
      ).toBe(true);

      const running = derivePendingBackgroundWork({
        latestRun: { id: "run-1" as never, ordinal: 1, status: "completed" },
        providerThreads: [],
        turnItems: [],
        pullRequests: [{ ...link(1, {}), watch: { ...watch, checksPending: true } }],
      });
      expect(backgroundWorkHoldsCompletion(running)).toBe(true);

      // Its watch has yet to wake the agent with the merge, so settling on merge waits for it.
      const merged = derivePendingBackgroundWork({
        latestRun: { id: "run-1" as never, ordinal: 1, status: "completed" },
        providerThreads: [],
        turnItems: [],
        pullRequests: [
          {
            ...link(1, { state: "merged" }),
            watch: { ...watch, passed: true, checksPending: false },
          },
        ],
      });
      expect(backgroundWorkHoldsCompletion(merged)).toBe(true);

      const untilMerged = derivePendingBackgroundWork({
        latestRun: { id: "run-1" as never, ordinal: 1, status: "completed" },
        providerThreads: [],
        turnItems: [],
        pullRequests: [
          {
            ...link(1, { state: "open" }),
            watch: { ...watch, passed: true, checksPending: false, until: "merged" as const },
          },
        ],
      });
      expect(backgroundWorkHoldsCompletion(untilMerged)).toBe(true);
    });

    it("keeps listing watches while a run is active", () => {
      expect(
        derivePendingBackgroundWork({
          latestRun: { id: "run-1" as never, ordinal: 1, status: "running" },
          providerThreads: [],
          turnItems: [],
          pullRequests,
        }).map((task) => task.taskId),
      ).toEqual(
        derivePendingBackgroundWork({
          latestRun: { id: "run-1" as never, ordinal: 1, status: "completed" },
          providerThreads: [],
          turnItems: [],
          pullRequests,
        }).map((task) => task.taskId),
      );
    });
  });
});

describe("backgroundWorkIdentity", () => {
  it("strips only the outliving prefix", () => {
    expect(backgroundWorkIdentity({ taskId: outlivingToolTaskId("call-1") })).toBe("call-1");
    expect(backgroundWorkIdentity({ taskId: "call-1" })).toBe("call-1");
    expect(backgroundWorkIdentity({ taskId: "mock-session-1/task-2" })).toBe(
      "mock-session-1/task-2",
    );
  });

  it("keeps a Claude task's own id even though its native item id differs", () => {
    const task = { taskId: "b1htjkjev", nativeItemId: "toolu-1" };
    expect(backgroundWorkIdentity(task)).toBe("b1htjkjev");
  });
});

describe("derivePendingBackgroundWork outliving tools", () => {
  const priorItem = {
    id: "item-held" as never,
    runId: "run-1" as never,
    type: "command_execution" as const,
    status: "running" as const,
    title: "sleep 120",
    nativeItemRef: { nativeId: "T" },
    input: "sleep 120",
  };
  const latestRun = { id: "run-2" as never, ordinal: 2, status: "completed" as const };

  it("lists one entry when an outliving roster task and its prior-run item coexist", () => {
    const tasks = derivePendingBackgroundWork({
      latestRun,
      providerThreads: [
        {
          id: "pt-1" as never,
          pendingBackgroundTasks: [
            {
              taskId: outlivingToolTaskId("T"),
              nativeItemId: "T",
              kind: "command",
              description: "sleep 120",
              awaited: true,
            },
          ],
        },
      ],
      turnItems: [priorItem],
    });
    expect(tasks).toEqual([
      {
        taskId: "outliving:T",
        nativeItemId: "T",
        kind: "command",
        description: "sleep 120",
        awaited: true,
      },
    ]);
  });

  it("lists both when a non-outliving roster task only shares the item's native id", () => {
    const tasks = derivePendingBackgroundWork({
      latestRun,
      providerThreads: [
        {
          id: "pt-1" as never,
          pendingBackgroundTasks: [{ taskId: "b1", nativeItemId: "T", kind: "command" }],
        },
      ],
      turnItems: [priorItem],
    });
    expect(tasks.map((task) => task.taskId)).toEqual(["b1", "T"]);
  });
});
