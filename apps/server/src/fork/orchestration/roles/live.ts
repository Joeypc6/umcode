import { ThreadId, type RuntimeMode } from "@t3tools/contracts";
import * as Cause from "effect/Cause";
import * as DateTime from "effect/DateTime";
import * as Duration from "effect/Duration";
import * as Effect from "effect/Effect";
import * as Layer from "effect/Layer";
import * as Option from "effect/Option";
import * as Queue from "effect/Queue";
import * as Stream from "effect/Stream";

import * as ThreadManagementService from "../../../orchestration-v2/ThreadManagementService.ts";
import * as ProjectService from "../../../project/ProjectService.ts";
import * as ProviderRegistry from "../../../provider/ProviderRegistry.ts";
import * as ServerSettingsService from "../../../serverSettings.ts";
import * as Bus from "../bus.ts";
import { OrchStore } from "../store.ts";
import type { RoleRoute, RootRoles } from "../wire.ts";
import { cacheRootRoles, keepRoots, setProviders } from "./cache.ts";
import { cooldownView } from "./cooldowns.ts";
import { resolveRoleTarget } from "./resolve.ts";
import { guidelineSummaries } from "./guidelines.ts";
import { loadRoles, rootRoleViews, withGuidelines } from "./store.ts";

const COALESCE = Duration.seconds(1);

export interface RootLaunch {
  readonly projectId: string | null;
  readonly cwd: string | null;
  readonly runtimeMode: RuntimeMode;
}

/** The root thread's project, folder and mode: the launch a displayed route previews. */
export const rootLaunchOf = Effect.fn("OrchRoles.rootLaunch")(function* (rootThreadId: string) {
  const threads = yield* ThreadManagementService.ThreadManagementService;
  const projects = yield* ProjectService.ProjectService;
  const shell = yield* threads
    .getThreadShell(ThreadId.make(rootThreadId))
    .pipe(Effect.orElseSucceed(() => null));
  if (shell === null || shell === undefined) {
    return { projectId: null, cwd: null, runtimeMode: "full-access" } satisfies RootLaunch;
  }
  const project = yield* projects.getById(shell.projectId).pipe(
    Effect.map(Option.getOrUndefined),
    Effect.orElseSucceed(() => undefined),
  );
  return {
    projectId: shell.projectId,
    cwd: shell.worktreePath ?? project?.workspaceRoot ?? null,
    runtimeMode: shell.runtimeMode,
  } satisfies RootLaunch;
});

/** Roles, displayed routes and cooldowns for one root; a preview reads snapshots and never refreshes a provider. */
export const computeRootRoles = Effect.fn("OrchRoles.rootRoles")(function* (rootThreadId: string) {
  const store = yield* OrchStore;
  const launch = yield* rootLaunchOf(rootThreadId);
  const summaries = yield* guidelineSummaries({
    root: rootThreadId,
    cwd: launch.cwd,
    roles: (yield* loadRoles()).map((row) => ({ slug: row.slug, base: row.inheritsFrom })),
  });
  const roles = withGuidelines(yield* rootRoleViews(rootThreadId), summaries);
  const routes: Record<string, RoleRoute> = {};
  for (const role of roles) {
    routes[role.slug] = yield* resolveRoleTarget(rootThreadId, role.slug, {
      projectId: launch.projectId,
      cwd: launch.cwd,
      callerRuntimeMode: launch.runtimeMode,
      refresh: false,
    });
  }
  const now = DateTime.formatIso(yield* DateTime.now);
  const cooldowns = (yield* store.listCooldowns(now)).map(cooldownView);
  return { roles, routes, cooldowns, shared: summaries.shared } satisfies RootRoles;
});

const earliestUntil = (roles: RootRoles, now: number): number | undefined => {
  const times = [
    ...roles.cooldowns.map((cooldown) => cooldown.until),
    ...Object.values(roles.routes).flatMap((route) =>
      route.skipped.flatMap((skip) => (skip.until === undefined ? [] : [skip.until])),
    ),
  ]
    .map((until) => Date.parse(until))
    .filter((at) => Number.isFinite(at) && at > now);
  return times.length === 0 ? undefined : Math.min(...times);
};

const recompute = Effect.fn("OrchRoles.recompute")(function* () {
  const store = yield* OrchStore;
  const registry = yield* ProviderRegistry.ProviderRegistry;
  setProviders(yield* registry.getProviders);
  yield* loadRoles();
  const now = yield* DateTime.now;
  yield* store.pruneCooldowns(DateTime.formatIso(now));
  const enabled = (yield* store.listModes()).filter(
    (mode) => mode.enabled && mode.deletedAt === null,
  );
  keepRoots(new Set(enabled.map((mode) => mode.threadId)));
  let next: number | undefined;
  for (const mode of enabled) {
    const roles = yield* computeRootRoles(mode.threadId);
    if (cacheRootRoles(mode.threadId, roles)) {
      Bus.publish({ type: "ops", rootThreadId: mode.threadId, sections: ["roles"] });
    }
    const at = earliestUntil(roles, now.epochMilliseconds);
    if (at !== undefined && (next === undefined || at < next)) next = at;
  }
  return next === undefined ? undefined : next - now.epochMilliseconds;
});

/** Keeps displayed routes true: role and cooldown changes, provider and settings changes, and the next expiry, coalesced at one second. */
export const liveRolesLayer = Layer.effectDiscard(
  Effect.gen(function* () {
    const registry = yield* ProviderRegistry.ProviderRegistry;
    const settings = yield* ServerSettingsService.ServerSettingsService;
    const dirty = yield* Queue.sliding<true>(1);
    const mark = Queue.offer(dirty, true).pipe(Effect.asVoid);
    const feed = yield* Bus.subscribe;
    yield* Effect.forkScoped(
      Stream.runForEach(
        feed.pipe(Stream.filter((event) => event.type === "roles" || event.type === "mode")),
        () => mark,
      ),
    );
    yield* Effect.forkScoped(Stream.runForEach(registry.streamChanges, () => mark));
    yield* Effect.forkScoped(Stream.runForEach(settings.streamChanges, () => mark));
    yield* Effect.forkScoped(
      Effect.gen(function* () {
        let timer: Effect.Effect<void> = Effect.never;
        for (;;) {
          yield* Effect.raceFirst(Queue.take(dirty), timer);
          yield* Effect.sleep(COALESCE);
          yield* Queue.poll(dirty);
          const wait = yield* recompute().pipe(
            Effect.catchCause((cause) =>
              Cause.hasInterruptsOnly(cause)
                ? Effect.failCause(cause as Cause.Cause<never>)
                : Effect.logWarning("Could not recompute orchestration routes.", {
                    cause: Cause.pretty(cause),
                  }).pipe(Effect.as(undefined)),
            ),
          );
          timer = wait === undefined ? Effect.never : Effect.sleep(Duration.millis(wait + 1));
        }
      }),
    );
    yield* mark;
  }),
);
