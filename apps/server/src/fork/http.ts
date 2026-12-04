import * as Layer from "effect/Layer";

import * as AChatHttp from "./achat/http.ts";
import { achatListenerLayer } from "./achat/listener.ts";
import { antigravityQueuedReleaseLayer } from "./acp/antigravityQueuedRelease.ts";
import * as Fronts from "./fronts/http.ts";
import * as Orchestration from "./orchestration/http.ts";
import { storeLayer as orchStoreLayer } from "./orchestration/store.ts";
import * as Workflows from "./workflows/http.ts";

export const routeLayer = Layer.mergeAll(
  Fronts.routeLayer,
  Workflows.routeLayer,
  Orchestration.routeLayer,
  AChatHttp.routeLayer,
  achatListenerLayer.pipe(Layer.provide(orchStoreLayer)),
  antigravityQueuedReleaseLayer,
);
