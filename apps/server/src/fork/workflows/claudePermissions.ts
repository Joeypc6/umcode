import * as Effect from "effect/Effect";
import * as Ref from "effect/Ref";
import type * as Scope from "effect/Scope";

export interface ClaudePermissionQueryState {
  readonly receivedInit: boolean;
  readonly permissionMode: string | undefined;
  readonly stopping: boolean;
}

export interface ClaudePermissionTurnState {
  readonly queryPolicy: {
    readonly permissionMode: string;
    readonly installPermissionCallback: boolean;
  };
}

type PermissionCheck = () => boolean;

const readers = new Map<string, PermissionCheck>();

export const registerClaudePermissionReader = <
  Q extends ClaudePermissionQueryState,
  T extends ClaudePermissionTurnState,
>(
  providerSessionId: string,
  queryContext: Ref.Ref<Q | null>,
  activeTurn: Ref.Ref<T | null>,
): Effect.Effect<void, never, Scope.Scope> =>
  Effect.acquireRelease(
    Effect.sync(() => {
      const check: PermissionCheck = () => {
        const live = Ref.getUnsafe(queryContext);
        const turn = Ref.getUnsafe(activeTurn);
        return (
          live !== null &&
          !live.stopping &&
          live.receivedInit &&
          live.permissionMode === "bypassPermissions" &&
          turn !== null &&
          turn.queryPolicy.permissionMode === "bypassPermissions" &&
          !turn.queryPolicy.installPermissionCallback
        );
      };
      readers.set(providerSessionId, check);
      return check;
    }),
    (check) =>
      Effect.sync(() => {
        if (readers.get(providerSessionId) === check) readers.delete(providerSessionId);
      }),
  ).pipe(Effect.asVoid);

export const isClaudeSessionBypassingPermissions = (
  providerSessionId: string | null | undefined,
): boolean => {
  if (providerSessionId === null || providerSessionId === undefined) return false;
  return readers.get(providerSessionId)?.() === true;
};
