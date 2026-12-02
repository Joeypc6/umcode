import * as Context from "effect/Context";
import * as Effect from "effect/Effect";
import * as Layer from "effect/Layer";
import * as Scope from "effect/Scope";

import * as ThreadManagementService from "../../orchestration-v2/ThreadManagementService.ts";
import { engineTag, type WorkflowDefinition } from "../../workflows/workflow.ts";
import type * as WorkflowRuntime from "../../workflows/WorkflowRuntime.ts";
import * as Workflows from "../../workflows/Workflows.ts";
import { liveDefaultModel } from "./defaultModel.ts";
import { makeDefinitions } from "./definitions.ts";
import { makeDriver } from "./driver.ts";
import { storeLayer, WorkflowsJobStore } from "./store.ts";
import { makeWakeNotifier, type WakeNotifier } from "./wake.ts";
import { type DefaultModel, HOST_TAGS, RESERVED } from "./wire.ts";

type Make = typeof WorkflowRuntime.make;

export const reservedNotes = { names: [] as ReadonlyArray<string> };

const reservedText = (definition: Pick<WorkflowDefinition, "name" | "version">) =>
  `Workflow "${engineTag(definition)}" is reserved by this Umcode build and was not registered. Rename it in your definitions file.`;

const withoutHostRuns = (service: Workflows.Workflows["Service"]) =>
  Workflows.Workflows.of({
    ...service,
    unfinished: Effect.map(service.unfinished, (rows) =>
      rows.filter((row) => !HOST_TAGS.has(engineTag({ name: row.workflow, version: row.version }))),
    ),
  });

const hostEngine = <E, R>(
  factory: (
    definitions: ReadonlyArray<WorkflowDefinition>,
  ) => Layer.Layer<Workflows.Workflows, E, R>,
  definitions: ReadonlyArray<WorkflowDefinition>,
  store: WorkflowsJobStore["Service"],
  wakes: WakeNotifier,
  threads: ThreadManagementService.ThreadManagementService["Service"],
  defaultModel: DefaultModel,
) => {
  const dropped = definitions.filter((definition) => RESERVED.has(definition.name));
  const kept = definitions.filter((definition) => !RESERVED.has(definition.name));
  const engine = factory([...kept, ...makeDefinitions(store)]);
  const filtered = Layer.effect(
    Workflows.Workflows,
    Effect.map(Effect.service(Workflows.Workflows), withoutHostRuns),
  ).pipe(Layer.provide(engine));
  const driver = Layer.effectDiscard(
    Effect.gen(function* () {
      const workflows = yield* Workflows.Workflows;
      const scope = yield* Scope.Scope;
      for (const definition of dropped) yield* Effect.logError(reservedText(definition));
      yield* Effect.acquireRelease(
        Effect.sync(() => {
          reservedNotes.names = dropped.map(reservedText);
        }),
        () =>
          Effect.sync(() => {
            reservedNotes.names = [];
          }),
      );
      yield* makeDriver({ store, workflows, wakes, threads, defaultModel, scope }).boot;
    }),
  );
  return driver.pipe(Layer.provideMerge(filtered));
};

const hostedMake = Effect.fn("forkWorkflows.hosted")(function* <E, R, RS, RM>(
  make: Make,
  store: Layer.Layer<WorkflowsJobStore, never, RS>,
  models: Effect.Effect<DefaultModel, never, RM>,
  engine: Effect.Effect<
    (definitions: ReadonlyArray<WorkflowDefinition>) => Layer.Layer<Workflows.Workflows, E, R>
  >,
  where: string,
  kept: Effect.Effect<boolean>,
) {
  const built = yield* Layer.build(store);
  const jobs = Context.get(built, WorkflowsJobStore);
  const threads = yield* ThreadManagementService.ThreadManagementService;
  const wakes = makeWakeNotifier(jobs, threads);
  const defaultModel = yield* models;
  return yield* make(
    Effect.map(
      engine,
      (factory) => (definitions: ReadonlyArray<WorkflowDefinition>) =>
        hostEngine(factory, definitions, jobs, wakes, threads, defaultModel),
    ),
    where,
    Effect.as(kept, true),
  );
});

export const hostedWith =
  <RS, RM>(
    make: Make,
    store: Layer.Layer<WorkflowsJobStore, never, RS>,
    models: Effect.Effect<DefaultModel, never, RM>,
  ) =>
  <E, R>(
    engine: Effect.Effect<
      (definitions: ReadonlyArray<WorkflowDefinition>) => Layer.Layer<Workflows.Workflows, E, R>
    >,
    where: string,
    kept: Effect.Effect<boolean>,
  ) =>
    hostedMake(make, store, models, engine, where, kept);

export const hosted = (make: Make) => hostedWith(make, storeLayer, liveDefaultModel);
