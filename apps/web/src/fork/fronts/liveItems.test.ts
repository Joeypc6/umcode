import { describe, expect, it } from "vite-plus/test";
import { Atom, AtomRegistry } from "effect/reactivity";
import { scopeThreadRef } from "@t3tools/client-runtime/environment";
import { threadKey } from "@t3tools/client-runtime/state/entities";
import type { EnvironmentId, ThreadId } from "@t3tools/contracts";

import {
  makeFrontsLiveAtomFamily,
  selectLiveFronts,
  type LiveFronts,
  type QuietSources,
} from "./liveItems";

type Details = ReturnType<QuietSources["details"]> extends Atom.Atom<infer V> ? V : never;
type Shell = ReturnType<QuietSources["shells"]> extends Atom.Atom<infer V> ? V : never;
import { countOpen } from "./wire";

const subagent = (over: Record<string, unknown> = {}) =>
  ({
    id: "node-1",
    origin: "app_owned",
    status: "running",
    completedAt: null,
    title: "Inspect",
    prompt: "first line\nsecond",
    childThreadId: "thread-child",
    ...over,
  }) as never;

const structure = (subagents: ReadonlyArray<unknown>, extra: Record<string, unknown> = {}) =>
  ({ environmentId: "env", projection: { subagents, ...extra } }) as never;

const link = (over: Record<string, unknown> = {}) =>
  ({
    url: "https://github.com/o/r/pull/1",
    repository: "o/r",
    number: 1,
    source: "agent",
    snapshot: { title: "Fix" },
    watch: {},
    ...over,
  }) as never;

describe("selectLiveFronts", () => {
  it("keeps only running app-owned delegates", () => {
    const live = selectLiveFronts(
      structure([
        subagent(),
        subagent({ id: "n2", status: "waiting", title: null }),
        subagent({ id: "n3", status: "completed" }),
        subagent({ id: "n4", completedAt: {} }),
        subagent({ id: "n5", origin: "provider_native" }),
        subagent({ id: "n6", remoteChild: { environmentId: "e2", threadId: "t2" } }),
      ]),
      null,
    );
    expect(live.runningDelegates.map((delegate) => [delegate.id, delegate.title])).toEqual([
      ["node-1", "Inspect"],
      ["n2", "first line"],
      ["n6", "Inspect"],
    ]);
    expect(live.runningDelegates[2]?.remoteChild).toEqual({ environmentId: "e2", threadId: "t2" });
  });

  it("separates watched, unwatched and dismissed pull requests, and tolerates missing issues", () => {
    const live = selectLiveFronts(null, {
      pullRequests: [
        link(),
        link({ url: "u2", watch: undefined }),
        link({ url: "u3", source: "stack-dismissed" }),
      ],
      issues: undefined,
    } as never);
    expect(live.watchedPullRequests.map((pr) => pr.url)).toEqual(["https://github.com/o/r/pull/1"]);
    expect(live.linkedIssues).toEqual([]);
  });

  it("counts like the server", () => {
    const live = selectLiveFronts(structure([subagent()]), { pullRequests: [link()] } as never);
    expect(
      countOpen([{ state: "parked" }], {
        runningDelegates: live.runningDelegates.length,
        watchedPullRequests: live.watchedPullRequests.length,
      }).total,
    ).toBe(3);
  });
});

describe("the live atom", () => {
  const ref = scopeThreadRef("env" as EnvironmentId, "thread" as ThreadId);
  const setup = () => {
    const details = Atom.make(structure([subagent()], { streamed: "a" }) as Details);
    const shells = Atom.make({ pullRequests: [], issues: [] } as Shell);
    const family = makeFrontsLiveAtomFamily({
      details: () => details,
      shells: () => shells,
    });
    const registry = AtomRegistry.make();
    const atom = family(threadKey(ref));
    const unmount = registry.mount(atom);
    return { registry, atom, details, shells, unmount };
  };

  it("returns the same object while only streamed data changes", () => {
    const { registry, atom, details, shells } = setup();
    const before = registry.get(atom);
    registry.set(
      details,
      structure([subagent()], { streamed: "ab", updatedAt: "later" }) as Details,
    );
    registry.set(shells, { pullRequests: [], issues: [], latestRun: "later" } as Shell);
    expect(registry.get(atom)).toBe(before);
  });

  it("returns a new object when a delegate changes or a PR becomes watched", () => {
    const { registry, atom, details, shells } = setup();
    const before: LiveFronts = registry.get(atom);
    registry.set(details, structure([subagent({ status: "waiting" })]) as Details);
    const afterStatus = registry.get(atom);
    expect(afterStatus).not.toBe(before);
    registry.set(shells, { pullRequests: [link()], issues: [] } as unknown as Shell);
    expect(registry.get(atom)).not.toBe(afterStatus);
    expect(registry.get(atom).watchedPullRequests).toHaveLength(1);
  });
});
