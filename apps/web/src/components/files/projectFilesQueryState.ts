import { useState } from "react";
import { thrownErrorMessage } from "@t3tools/client-runtime/errors";
import { useAtomRefresh, useAtomValue } from "@effect/atom-react";
import { useMessages, msg } from "gt-react";
import type { EnvironmentId, ThreadId } from "@t3tools/contracts/baseSchemas";
import {
  type ProjectListEntriesResult,
  type ProjectReadFileResult,
  ProjectReadFileError,
} from "@t3tools/contracts/project";
import { T3_PROJECT_FILE_NAME } from "@t3tools/contracts/t3ProjectFile";
import type { WorkspaceOperationContext } from "@t3tools/contracts/workspaceAccess";
import * as Cause from "effect/Cause";
import * as Option from "effect/Option";
import * as Schema from "effect/Schema";
import * as AsyncResult from "effect/reactivity/AsyncResult";
import * as Atom from "effect/reactivity/Atom";

import type { MessageResolver } from "~/i18n/messages";
import { appAtomRegistry } from "~/rpc/atomRegistry";
import { useFilesystemReadAccess } from "~/state/filesystem";
import { projectEnvironment } from "~/state/projects";
import type { OptimisticProjectFile } from "@t3tools/client-runtime/state/projects";
import { useProjectPathSearch } from "~/state/queries";
import { revisionedQuery } from "@t3tools/client-runtime/state/revisionedQuery";
import {
  useWorkspaceSource,
  useScopedWorkspaceQuery,
  useWorkspaceAvailability,
} from "~/workspaceContext";
import { fileContentRevision } from "@t3tools/shared/fileContentRevision";

const EMPTY_PROJECT_FILE_PATH = "";
const EMPTY_PROJECT_ENTRIES_QUERY_ATOM = Atom.make(
  AsyncResult.initial<ProjectListEntriesResult, never>(false),
);
const EMPTY_PROJECT_FILE_QUERY_ATOM = Atom.make(
  AsyncResult.initial<ProjectReadFileResult, never>(false),
).pipe(Atom.withLabel("project-file-query:empty"));
export function optimisticFileAtom(
  environmentId: EnvironmentId,
  cwd: string,
  relativePath: string,
) {
  return projectEnvironment.optimisticFile({ environmentId, cwd, relativePath });
}

// Dirty contents must survive a closed preview, including failed or unauthorized saves.
const unsavedFileMounts = new Map<ReturnType<typeof optimisticFileAtom>, () => void>();

function releaseUnsavedFile(atom: ReturnType<typeof optimisticFileAtom>): void {
  const unmount = unsavedFileMounts.get(atom);
  unsavedFileMounts.delete(atom);
  unmount?.();
}

export interface ProjectFileScopeOptions {
  readonly environmentId: EnvironmentId;
  readonly cwd: string;
  readonly relativePath: string;
  readonly threadId?: ThreadId;
  readonly workspace?: WorkspaceOperationContext;
}

export function createProjectFileScope(options: ProjectFileScopeOptions) {
  const { environmentId, cwd, relativePath, threadId, workspace } = options;
  const optimistic = projectEnvironment.optimisticFile({
    environmentId,
    cwd,
    relativePath,
    ...(threadId === undefined ? {} : { threadId }),
  });
  let readQuery: ReturnType<typeof projectEnvironment.readFile> | undefined;
  // Build lazily: constructing the family member is a read request owner, so it must not exist without read access.
  const query = () =>
    (readQuery ??= projectEnvironment.readFile({
      environmentId,
      input: {
        cwd,
        relativePath,
        ...(relativePath === T3_PROJECT_FILE_NAME ? { allowMissing: true } : {}),
      },
      ...(workspace === undefined ? {} : { workspace }),
    }));
  const sameGeneration = (other: WorkspaceOperationContext | undefined) =>
    other?.threadId === workspace?.threadId && other?.generation === workspace?.generation;
  const draft = () => appAtomRegistry.get(optimistic);
  const data = () => {
    const value = draft();
    return !value?.saved || sameGeneration(value.workspace) ? (value?.data ?? null) : null;
  };
  return {
    optimistic,
    threadId,
    query,
    data,
    workspace,
    contents: () => {
      const value = data();
      if (value) return value.contents;
      const read = Option.getOrUndefined(AsyncResult.value(appAtomRegistry.get(query())));
      return read?.exists === false ? undefined : read?.contents;
    },
    unsaved: () => {
      const value = draft();
      return value?.saved === false && sameGeneration(value.workspace) ? value : null;
    },
    requiresRetry: () => {
      const value = draft();
      return value?.saved === false && !sameGeneration(value.workspace);
    },
    change: (contents: string, shown?: string) => {
      if (!unsavedFileMounts.has(optimistic))
        unsavedFileMounts.set(optimistic, appAtomRegistry.mount(optimistic));
      const previous = draft();
      const captured = workspace ?? previous?.workspace;
      const keepReplaces = previous?.saved === false && sameGeneration(previous.workspace);
      appAtomRegistry.set(optimistic, {
        ...(keepReplaces
          ? previous
          : {
              saved: false as const,
              replaces: shown === undefined ? null : [fileContentRevision(shown)],
              changedOnDisk: false,
            }),
        ...(captured === undefined ? {} : { workspace: captured }),
        data: {
          relativePath,
          contents,
          byteLength: new TextEncoder().encode(contents).byteLength,
          truncated: false,
        },
      });
    },
    updateUnsaved: (update: Partial<Pick<UnsavedProjectFile, "replaces" | "changedOnDisk">>) => {
      const value = draft();
      if (value?.saved !== false || !sameGeneration(value.workspace)) return;
      appAtomRegistry.set(optimistic, { ...value, ...update });
    },
    clear: () => {
      appAtomRegistry.set(optimistic, null);
      releaseUnsavedFile(optimistic);
    },
    confirm: (contents: string) => {
      const value = draft();
      if (!sameGeneration(value?.workspace)) return false;
      if (value?.data.contents !== contents) {
        if (value?.saved === false) {
          appAtomRegistry.set(optimistic, {
            ...value,
            replaces: [fileContentRevision(contents)],
            changedOnDisk: false,
          });
        }
        return false;
      }
      const queryAtom = query();
      appAtomRegistry.set(optimistic, { ...value, saved: true, confirmingQuery: queryAtom });
      appAtomRegistry.refresh(queryAtom);
      releaseUnsavedFile(optimistic);
      return true;
    },
  };
}

export function useProjectFileScope(
  options: Omit<ProjectFileScopeOptions, "threadId" | "workspace">,
) {
  const source = useWorkspaceSource();
  const availability = useWorkspaceAvailability();
  const threadId = source?.environmentId === options.environmentId ? source.threadId : undefined;
  const workspace =
    threadId !== undefined && availability?.cwd != null ? availability.context : undefined;
  const scoped: ProjectFileScopeOptions = {
    ...options,
    ...(threadId === undefined ? {} : { threadId }),
    ...(workspace === undefined ? {} : { workspace }),
  };
  // The save session keys on scope identity; rebuild only when the file or lease generation changes.
  const [current, setCurrent] = useState(() => ({
    options: scoped,
    scope: createProjectFileScope(scoped),
  }));
  const previous = current.options;
  if (
    previous.environmentId !== scoped.environmentId ||
    previous.cwd !== scoped.cwd ||
    previous.relativePath !== scoped.relativePath ||
    previous.threadId !== scoped.threadId ||
    previous.workspace?.generation !== scoped.workspace?.generation
  ) {
    const next = { options: scoped, scope: createProjectFileScope(scoped) };
    setCurrent(next);
    return next.scope;
  }
  return current.scope;
}

interface ProjectQueryState<A> {
  readonly data: A | null;
  readonly error: string | null;
  readonly isPending: boolean;
  readonly refresh: () => void;
}

interface ProjectFileQueryState extends ProjectQueryState<ProjectReadFileResult> {
  /** The workspace-scoped read this state shows; mutation refreshes must target it. */
  readonly query: Atom.Atom<AsyncResult.AsyncResult<ProjectReadFileResult, unknown>> | null;
  readonly readError: ProjectReadFileError | null;
  readonly isNotFile: boolean;
  readonly isFile: boolean;
  /** A save was refused, because the file has another text on disk. */
  readonly changedOnDisk: boolean;
  /** The person decided to save over that text, and the save has no answer yet. */
  readonly isOverwriting: boolean;
}

function getProjectEntriesQueryAtom(
  environmentId: EnvironmentId,
  cwd: string,
  directoryPath?: string,
) {
  return projectEnvironment.listEntries({
    environmentId,
    input: { cwd, ...(directoryPath !== undefined ? { directoryPath } : {}) },
  });
}

export function getProjectFileQueryAtom(
  environmentId: EnvironmentId,
  cwd: string,
  relativePath: string | null,
) {
  return projectEnvironment.readFile({
    environmentId,
    input: {
      cwd,
      relativePath: relativePath ?? EMPTY_PROJECT_FILE_PATH,
      ...(relativePath === T3_PROJECT_FILE_NAME ? { allowMissing: true } : {}),
    },
  });
}

/** `shown` is the text that the edit was made in, which is what its save may replace on disk. */
export function setProjectFileQueryData(
  environmentId: EnvironmentId,
  cwd: string,
  relativePath: string,
  contents: string,
  shown: string,
): void {
  const atom = optimisticFileAtom(environmentId, cwd, relativePath);
  const previous = appAtomRegistry.get(atom);
  if (!unsavedFileMounts.has(atom)) {
    unsavedFileMounts.set(atom, appAtomRegistry.mount(atom));
  }
  appAtomRegistry.set(atom, {
    ...(previous?.saved === false
      ? previous
      : { saved: false, replaces: [fileContentRevision(shown)], changedOnDisk: false }),
    data: {
      relativePath,
      contents,
      byteLength: new TextEncoder().encode(contents).byteLength,
      truncated: false,
    },
  });
}

export function getOptimisticProjectFileQueryData(
  environmentId: EnvironmentId,
  cwd: string,
  relativePath: string,
): ProjectReadFileResult | null {
  return appAtomRegistry.get(optimisticFileAtom(environmentId, cwd, relativePath))?.data ?? null;
}

export function getProjectFileContents(
  environmentId: EnvironmentId,
  cwd: string,
  relativePath: string,
): string | undefined {
  const optimistic = getOptimisticProjectFileQueryData(environmentId, cwd, relativePath);
  if (optimistic) return optimistic.contents;
  const result = appAtomRegistry.get(getProjectFileQueryAtom(environmentId, cwd, relativePath));
  const data = Option.getOrUndefined(AsyncResult.value(result));
  return data?.exists === false ? undefined : data?.contents;
}

type UnsavedProjectFile = OptimisticProjectFile & { readonly saved: false };

export function getUnsavedProjectFile(
  environmentId: EnvironmentId,
  cwd: string,
  relativePath: string,
): UnsavedProjectFile | null {
  const optimistic = appAtomRegistry.get(optimisticFileAtom(environmentId, cwd, relativePath));
  return optimistic?.saved === false ? optimistic : null;
}

export function updateUnsavedProjectFile(
  environmentId: EnvironmentId,
  cwd: string,
  relativePath: string,
  update: Partial<Pick<UnsavedProjectFile, "replaces" | "changedOnDisk">>,
): void {
  const unsaved = getUnsavedProjectFile(environmentId, cwd, relativePath);
  if (unsaved === null) return;
  appAtomRegistry.set(optimisticFileAtom(environmentId, cwd, relativePath), {
    ...unsaved,
    ...update,
  });
}

/** Whether a file has typed text that is not on disk, going by the finished saves. */
export const hasUnsavedProjectFile = (): boolean =>
  [...unsavedFileMounts.keys()].some((atom) => {
    const file = appAtomRegistry.get(atom);
    if (file?.saved !== false) return false;
    // An edit taken back leaves the text the file already holds.
    const revision = fileContentRevision(file.data.contents);
    const isFileText =
      !file.changedOnDisk &&
      !!file.replaces?.length &&
      file.replaces.every((replaced) => replaced === revision);
    return !isFileText;
  });

export function confirmProjectFileQueryData(
  environmentId: EnvironmentId,
  cwd: string,
  relativePath: string,
  contents: string,
): boolean {
  const atom = optimisticFileAtom(environmentId, cwd, relativePath);
  const optimisticFile = appAtomRegistry.get(atom);
  if (optimisticFile?.data.contents !== contents) {
    // A newer draft now replaces what this save left on disk.
    if (optimisticFile?.saved === false) {
      appAtomRegistry.set(atom, {
        ...optimisticFile,
        replaces: [fileContentRevision(contents)],
        changedOnDisk: false,
      });
    }
    return false;
  }

  const queryAtom = getProjectFileQueryAtom(environmentId, cwd, relativePath);
  appAtomRegistry.set(atom, {
    data: optimisticFile.data,
    saved: true,
    confirmingQuery: queryAtom,
  });
  // Refresh first: it restarts the idle read's TTL, so the read never outlives this overlay.
  appAtomRegistry.refresh(queryAtom);
  releaseUnsavedFile(atom);
  return true;
}

export function resolveProjectFileQueryData(
  environmentId: EnvironmentId,
  cwd: string,
  relativePath: string | null,
  data: ProjectReadFileResult | null,
): ProjectReadFileResult | null {
  if (relativePath === null) return data;
  return appAtomRegistry.get(optimisticFileAtom(environmentId, cwd, relativePath))?.data ?? data;
}

export function clearProjectFileQueryData(
  environmentId: EnvironmentId,
  cwd: string,
  relativePath: string,
): void {
  const atom = optimisticFileAtom(environmentId, cwd, relativePath);
  appAtomRegistry.set(atom, null);
  releaseUnsavedFile(atom);
}

function failureCause<A>(result: AsyncResult.AsyncResult<A, unknown>): unknown {
  return result._tag === "Failure" ? Cause.squash(result.cause) : null;
}

function errorMessage(cause: unknown, resolve: MessageResolver): string | null {
  if (cause === null) return null;
  return thrownErrorMessage(cause, resolve) ?? resolve(msg("Workspace query failed."));
}

const isProjectReadFileError = Schema.is(ProjectReadFileError);

/** `revision` is the workspace mutation id; a new one refetches the listing. */
export function useProjectEntriesQuery(
  environmentId: EnvironmentId,
  cwd: string,
  directoryPath?: string,
  revision?: string | null,
  providedResolve?: MessageResolver,
): ProjectQueryState<ProjectListEntriesResult> {
  const currentMessages = useMessages();
  const resolve = providedResolve ?? currentMessages;
  const fileAccess = useFilesystemReadAccess(environmentId, resolve);
  const { canReadFiles } = fileAccess;
  const scoped = useScopedWorkspaceQuery(
    canReadFiles ? getProjectEntriesQueryAtom(environmentId, cwd, directoryPath) : null,
  );
  const atom = canReadFiles && scoped !== null ? scoped : EMPTY_PROJECT_ENTRIES_QUERY_ATOM;
  const result = useAtomValue(revisionedQuery(atom, canReadFiles ? revision : undefined));
  const refreshAtom = useAtomRefresh(atom);
  const refresh = () => refreshAtom();
  return {
    data: AsyncResult.getOrElse(result, () => null),
    error: fileAccess.isPending
      ? null
      : canReadFiles
        ? errorMessage(failureCause(result), resolve)
        : (fileAccess.error ?? resolve(msg("This connection cannot read host files."))),
    isPending: fileAccess.isPending || result.waiting,
    refresh,
  };
}

/** Empty queries return frecency-ranked files without transferring the full workspace listing. */
export function useProjectFilePickerQuery(
  environmentId: EnvironmentId,
  cwd: string,
  query: string,
  limit: number,
  options?: { readonly imageOnly?: boolean },
  providedResolve?: MessageResolver,
) {
  const currentMessages = useMessages();
  const resolve = providedResolve ?? currentMessages;
  const search = useProjectPathSearch(
    {
      environmentId,
      cwd,
      query,
      kind: "file",
      ...(options?.imageOnly ? { imageOnly: true } : {}),
    },
    limit,
    { allowEmptyQuery: true },
    resolve,
  );

  // The debounce can still be returning the previous checkout under the new project's heading.
  if (search.searchedTarget.environmentId !== environmentId || search.searchedTarget.cwd !== cwd) {
    return { entries: [], error: null, isPending: true, matchedQuery: "" };
  }

  return {
    // Kept entries answer the earlier query, so pickers must not open one while this is pending.
    entries: search.entries,
    error: search.error,
    isPending: search.isPending,
    matchedQuery: search.searchedQuery,
  };
}

export function useProjectFileQuery(
  environmentId: EnvironmentId,
  cwd: string,
  relativePath: string | null,
  enabled = true,
  providedResolve?: MessageResolver,
): ProjectFileQueryState {
  const currentMessages = useMessages();
  const resolve = providedResolve ?? currentMessages;
  // Read media-like paths too; a failed read is how folders with those names are detected.
  const fileAccess = useFilesystemReadAccess(environmentId, resolve);
  const { canReadFiles } = fileAccess;
  const isQueryEnabled = enabled;
  const scope = useProjectFileScope({
    environmentId,
    cwd,
    relativePath: relativePath ?? EMPTY_PROJECT_FILE_PATH,
  });
  const scoped = useScopedWorkspaceQuery(enabled && canReadFiles ? scope.query() : null);
  const atom = enabled && canReadFiles && scoped !== null ? scoped : EMPTY_PROJECT_FILE_QUERY_ATOM;
  const result = useAtomValue(atom);
  const refreshAtom = useAtomRefresh(atom);
  const refresh = () => refreshAtom();
  const cause = failureCause(result);
  const readError = isProjectReadFileError(cause) ? cause : null;
  // The host rejected this path (gone, renamed, now a folder); kept contents would autosave it back.
  const readData = readError ? null : AsyncResult.getOrElse(result, () => null);
  const isMissing = readData?.exists === false;
  const optimisticResult = useAtomValue(scope.optimistic);
  const optimisticFile =
    !enabled || relativePath === null || (readError !== null && optimisticResult?.saved)
      ? null
      : optimisticResult;
  const sameGeneration =
    optimisticFile?.workspace?.threadId === scope.workspace?.threadId &&
    optimisticFile?.workspace?.generation === scope.workspace?.generation;
  const scopedData =
    optimisticFile === null || (optimisticFile.saved && !sameGeneration)
      ? null
      : optimisticFile.data;
  const data = canReadFiles ? (scopedData ?? (isMissing ? null : readData)) : null;
  const isNotFile = readError?.failure === "path_not_file";

  return {
    query: enabled && canReadFiles ? scoped : null,
    data,
    error:
      !isQueryEnabled || fileAccess.isPending
        ? null
        : canReadFiles
          ? isMissing && !optimisticFile
            ? resolve(msg`'${{ path: relativePath }}' does not exist.`)
            : scope.requiresRetry()
              ? resolve(
                  msg(
                    "Unsaved text is retained from an inactive workspace. Resume and edit to retry saving.",
                  ),
                )
              : errorMessage(cause, resolve)
          : (fileAccess.error ?? resolve(msg("This connection cannot read host files."))),
    isPending: isQueryEnabled && (fileAccess.isPending || result.waiting),
    readError,
    isNotFile,
    isFile: !isNotFile && (data !== null || readError?.failure === "binary_file"),
    changedOnDisk: optimisticFile?.saved === false && optimisticFile.changedOnDisk,
    isOverwriting: optimisticFile?.saved === false && optimisticFile.replaces === null,
    refresh,
  };
}
