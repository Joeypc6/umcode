import * as Layer from "effect/Layer";

import * as Fronts from "./fronts/http.ts";
import * as Orchestration from "./orchestration/http.ts";
import * as Workflows from "./workflows/http.ts";

export const routeLayer = Layer.mergeAll(
  Fronts.routeLayer,
  Workflows.routeLayer,
  Orchestration.routeLayer,
);
