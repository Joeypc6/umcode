import * as Effect from "effect/Effect";
import * as Fiber from "effect/Fiber";
import { HttpClient } from "effect/http";
import { Atom } from "effect/reactivity";

import * as PrimaryEnvironmentHttpLayer from "../../environments/primary/httpLayer";
import { resolvePrimaryEnvironmentHttpUrl } from "../../environments/primary/target";
import type { PutAChatBindingRequest } from "../orchestration/wire";
import {
  achatBindingPath,
  achatFilePath,
  achatPath,
  type AChatFetched,
  type BindingMutation,
  fetchAChatChannelsAt,
  fetchAChatHistoryAt,
  fetchAChatIdentitiesAt,
  type HistoryQuery,
  historyParams,
  joinAChatChannelAt,
  leaveAChatChannelAt,
  openAChatStream,
  putAChatBindingAt,
} from "./client";
import type { AChatJoinChannelRequest, AChatLeaveChannelRequest, AChatStreamEvent } from "./wire";

const OFF = "primary environment off" as const;
const OFF_MESSAGE = "The primary environment is off.";

const achatRuntime = Atom.runtime(PrimaryEnvironmentHttpLayer.layer);

const offFetched = (): AChatFetched<never> => ({ _tag: "Failed", message: OFF_MESSAGE });

const readAt = <A, R>(
  path: string,
  read: (url: string) => Effect.Effect<AChatFetched<A>, never, R>,
  params?: Record<string, string>,
) =>
  Effect.try({ try: () => resolvePrimaryEnvironmentHttpUrl(path, params), catch: () => OFF }).pipe(
    Effect.flatMap(read),
    Effect.orElseSucceed(offFetched),
  );

export const achatIdentitiesAtom = achatRuntime
  .atom(readAt("/api/fork/achat/identities", fetchAChatIdentitiesAt))
  .pipe(Atom.withLabel("fork-achat:identities"));

export const achatChannelsAtomFamily = Atom.family((key: string) => {
  const { threadId } = JSON.parse(key) as { readonly threadId: string; readonly revision: number };
  return achatRuntime
    .atom(readAt(achatPath(threadId, "channels"), fetchAChatChannelsAt))
    .pipe(Atom.withLabel(`fork-achat:channels:${key}`));
});

export const channelsKey = (threadId: string, revision: number) =>
  JSON.stringify({ threadId, revision });

/** The newest page of one channel, or of the whole feed when `channel` is empty. */
export const achatHistoryAtomFamily = Atom.family((key: string) => {
  const { threadId, query } = JSON.parse(key) as {
    readonly threadId: string;
    readonly revision: number;
    readonly query: HistoryQuery;
  };
  return achatRuntime
    .atom(readAt(achatPath(threadId, "history"), fetchAChatHistoryAt, historyParams(query)))
    .pipe(Atom.withLabel(`fork-achat:history:${key}`));
});

export const historyKey = (threadId: string, query: HistoryQuery, revision: number) =>
  JSON.stringify({ threadId, revision, query });

export interface PutAChatBindingInput {
  readonly threadId: string;
  readonly request: PutAChatBindingRequest;
}

export const putAChatBindingAtom = achatRuntime.fn<PutAChatBindingInput>()(
  ({ threadId, request }) =>
    Effect.try({
      try: () => resolvePrimaryEnvironmentHttpUrl(achatBindingPath(threadId)),
      catch: () => OFF,
    }).pipe(
      Effect.flatMap((url) => putAChatBindingAt(url, request)),
      Effect.orElseSucceed((): BindingMutation => ({ _tag: "Failed", message: OFF_MESSAGE })),
    ),
);

/** An older page; paging is a one-off read, so it is not an atom. */
export const loadAChatHistory = (threadId: string, query: HistoryQuery) =>
  Effect.runPromise(
    readAt(achatPath(threadId, "history"), fetchAChatHistoryAt, historyParams(query)).pipe(
      Effect.provide(PrimaryEnvironmentHttpLayer.layer),
    ),
  );

export const joinAChatChannel = (threadId: string, request: AChatJoinChannelRequest) =>
  Effect.runPromise(
    readAt(achatPath(threadId, "channels/join"), (url) => joinAChatChannelAt(url, request)).pipe(
      Effect.provide(PrimaryEnvironmentHttpLayer.layer),
    ),
  );

export const leaveAChatChannel = (threadId: string, request: AChatLeaveChannelRequest) =>
  Effect.runPromise(
    readAt(achatPath(threadId, "channels/leave"), (url) => leaveAChatChannelAt(url, request)).pipe(
      Effect.provide(PrimaryEnvironmentHttpLayer.layer),
    ),
  );

/** The file route's URL, which a chip links to; the bytes stream through the fork route only. */
export function achatFileUrl(threadId: string, fileId: string, fileName?: string): string {
  const path = achatFilePath(threadId, fileId);
  const params = fileName === undefined ? undefined : { name: fileName };
  try {
    return resolvePrimaryEnvironmentHttpUrl(path, params);
  } catch {
    return fileName === undefined ? path : `${path}?name=${encodeURIComponent(fileName)}`;
  }
}

/** Fetches a file through the authenticated primary HTTP layer for bearer-token desktop clients. */
export async function fetchAChatFileBlob(threadId: string, fileId: string): Promise<Blob | null> {
  const url = achatFileUrl(threadId, fileId);
  return Effect.runPromise(
    Effect.gen(function* () {
      const client = yield* HttpClient.HttpClient;
      const response = yield* client.get(url, { headers: { "cache-control": "no-store" } });
      if (response.status !== 200) return null;
      const bytes = yield* response.arrayBuffer;
      const type = response.headers["content-type"] ?? "application/octet-stream";
      return new Blob([bytes], { type });
    }).pipe(
      Effect.orElseSucceed(() => null),
      Effect.provide(PrimaryEnvironmentHttpLayer.layer),
    ),
  );
}

/** Opens the live stream for a thread; the returned function closes it. */
export function openAChatEvents(
  threadId: string,
  onEvent: (event: AChatStreamEvent) => void,
): () => void {
  let url: string;
  try {
    url = resolvePrimaryEnvironmentHttpUrl(achatPath(threadId, "events"));
  } catch {
    return () => undefined;
  }
  const fiber = Effect.runFork(
    openAChatStream(url, onEvent).pipe(Effect.provide(PrimaryEnvironmentHttpLayer.layer)),
  );
  return () => {
    Effect.runFork(Fiber.interrupt(fiber));
  };
}
