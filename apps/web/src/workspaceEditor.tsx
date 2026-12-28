import { use } from "react";
import * as Cause from "effect/Cause";
import { AuthOrchestrationOperateScope } from "@t3tools/contracts/auth";
import type { EnvironmentId } from "@t3tools/contracts/baseSchemas";
import {
  type WorkspaceEditorInput,
  type WorkspaceEditorResult,
  WorkspaceUnavailableError,
} from "@t3tools/contracts/workspaceAccess";
import { runWorkspaceEditorHandoff } from "@t3tools/client-runtime/state/shell";
import * as AsyncResult from "effect/reactivity/AsyncResult";
import { shellEnvironment } from "./state/shell";
import { useAtomCommand } from "./state/use-atom-command";
import { readEnvironmentScope } from "./state/session";
import { openRemoteEditorUrl, useRemoteOpenState } from "./remoteOpen";

import { WorkspaceContext } from "./workspaceContext";

export function useWorkspaceEditorAction(
  environmentId: EnvironmentId | null,
  options: { readonly isFile?: boolean } = {},
) {
  const source = use(WorkspaceContext);
  const remote = useRemoteOpenState(environmentId);
  const run = useAtomCommand(shellEnvironment.openInEditor, { reportFailure: false });
  const complete = useAtomCommand(shellEnvironment.completeWorkspaceAction, {
    reportFailure: false,
  });
  return (target: {
    readonly environmentId: EnvironmentId;
    readonly input: WorkspaceEditorInput;
    /** Overrides the hook's `isFile` for this open. */
    readonly isFile?: boolean;
  }) =>
    runWorkspaceEditorHandoff({
      run: () =>
        remote.mode === "remote-unavailable"
          ? Promise.resolve(
              AsyncResult.failure<WorkspaceEditorResult, WorkspaceUnavailableError>(
                Cause.fail(new WorkspaceUnavailableError({ reason: "unavailable" })),
              ),
            )
          : run({
              environmentId: target.environmentId,
              input: {
                ...target.input,
                ...(source?.environmentId === target.environmentId
                  ? { workspace: { threadId: source.threadId, root: source.root } }
                  : {}),
                ...(remote.mode === "remote-links"
                  ? {
                      remote: {
                        host: remote.host.host,
                        ...(remote.host.username === undefined
                          ? {}
                          : { username: remote.host.username }),
                        isFile: target.isFile ?? options.isFile ?? true,
                      },
                      activate: readEnvironmentScope(
                        target.environmentId,
                        AuthOrchestrationOperateScope,
                      ),
                    }
                  : {}),
              },
            }),
      complete: (reservationId) =>
        complete({ environmentId: target.environmentId, input: { reservationId } }),
      openUrl: openRemoteEditorUrl,
    });
}
