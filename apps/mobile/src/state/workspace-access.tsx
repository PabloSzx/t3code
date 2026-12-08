import { createContext, use, useContext, type ReactNode } from "react";
import { RegistryContext, useAtomValue } from "@effect/atom-react";
import type { EnvironmentId, ThreadId, WorkspaceAvailability } from "@t3tools/contracts";
import { runAtomCommand, scopeWorkspaceQuery } from "@t3tools/client-runtime/state/runtime";
import { resumeWorkspaceForAction } from "@t3tools/client-runtime/state/shell";
import { AsyncResult, Atom, AtomRegistry } from "effect/reactivity";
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
