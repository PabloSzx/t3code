import { createContext, use, useContext, type ReactNode } from "react";
import { RegistryContext, useAtomValue } from "@effect/atom-react";
import type { EnvironmentId, ThreadId } from "@t3tools/contracts/baseSchemas";
import type { WorkspaceAvailability } from "@t3tools/contracts/workspaceAccess";
import {
  rebaseWorkspaceInput,
  runAtomCommand,
  scopeWorkspaceQuery,
} from "@t3tools/client-runtime/state/runtime";
import { resumeWorkspaceForAction } from "@t3tools/client-runtime/state/shell";
import * as AsyncResult from "effect/reactivity/AsyncResult";
import * as Atom from "effect/reactivity/Atom";
import * as AtomRegistry from "effect/reactivity/AtomRegistry";
import * as Effect from "effect/Effect";
import * as Option from "effect/Option";
import { shellEnvironment } from "./shell";

export interface WorkspaceSource {
  readonly environmentId: EnvironmentId;
  readonly threadId: ThreadId;
  readonly root: string;
}
export const WorkspaceContext = createContext<WorkspaceSource | null>(null);
const EMPTY = Atom.make<AsyncResult.AsyncResult<WorkspaceAvailability, never>>(
  AsyncResult.initial(),
);
export function useWorkspaceSource() {
  return use(WorkspaceContext);
}
export function useWorkspaceAvailability() {
  const source = useWorkspaceSource();
  const value = useAtomValue(
    source === null
      ? EMPTY
      : shellEnvironment.workspaceAvailability({
          environmentId: source.environmentId,
          input: { threadId: source.threadId },
        }),
  );
  return source === null ? null : Option.getOrNull(AsyncResult.value(value));
}
export function useScopedWorkspaceQuery<A, E>(
  atom: Atom.Atom<AsyncResult.AsyncResult<A, E>> | null,
) {
  const source = useWorkspaceSource();
  const availability = useWorkspaceAvailability();
  return source === null
    ? atom
    : scopeWorkspaceQuery({
        atom,
        environmentId: source.environmentId,
        threadId: source.threadId,
        root: source.root,
        availability,
      });
}
export function useScopedVcsRevalidationTarget(
  target: { readonly environmentId: EnvironmentId; readonly cwd: string } | null,
) {
  const source = useWorkspaceSource();
  const availability = useWorkspaceAvailability();
  if (target === null) return null;
  if (source === null || source.environmentId !== target.environmentId) return target;
  if (availability?.cwd == null) return null;
  const rebased = rebaseWorkspaceInput({
    input: { cwd: target.cwd },
    from: source.root,
    to: availability.cwd,
  });
  return {
    environmentId: target.environmentId,
    cwd: rebased.cwd,
    workspace: availability.context,
  };
}
export function WorkspaceProvider({
  source,
  children,
}: {
  readonly source: WorkspaceSource | null;
  readonly children: ReactNode;
}) {
  return <WorkspaceContext value={source}>{children}</WorkspaceContext>;
}

const silent = { reportFailure: false, reportDefect: false };

/** Returns a callback that resumes this view's returned workspace before an explicit action. */
export function useResumeWorkspace() {
  const registry = useContext(RegistryContext);
  const source = use(WorkspaceContext);
  const availability = useWorkspaceAvailability();
  return () =>
    source === null
      ? Promise.resolve(true)
      : resumeWorkspaceForAction({
          availability,
          resolveAvailability: () =>
            Effect.runPromise(
              AtomRegistry.getResult(
                registry,
                shellEnvironment.workspaceAvailability({
                  environmentId: source.environmentId,
                  input: { threadId: source.threadId },
                }),
              ).pipe(Effect.orElseSucceed(() => null)),
            ),
          prepare: () =>
            runAtomCommand(
              registry,
              shellEnvironment.prepareWorkspaceAction,
              { environmentId: source.environmentId, input: { threadId: source.threadId } },
              silent,
            ),
          complete: (reservationId) =>
            runAtomCommand(
              registry,
              shellEnvironment.completeWorkspaceAction,
              { environmentId: source.environmentId, input: { reservationId } },
              silent,
            ),
        });
}
