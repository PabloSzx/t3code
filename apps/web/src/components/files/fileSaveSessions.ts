import { thrownErrorMessage } from "@t3tools/client-runtime/errors";
import { AuthFilesystemWriteScope } from "@t3tools/contracts/auth";
import type { EnvironmentId } from "@t3tools/contracts/baseSchemas";
import { ProjectWriteFileError } from "@t3tools/contracts/project";
import {
  type AtomCommandResult,
  type EnvironmentRpcTarget,
  isAtomCommandInterrupted,
  isAtomCommandOutcomeUnknown,
  runAtomCommand,
  squashAtomCommandFailure,
} from "@t3tools/client-runtime/state/runtime";
import { fileContentRevision } from "@t3tools/shared/fileContentRevision";
import * as Schema from "effect/Schema";
import * as AsyncResult from "effect/reactivity/AsyncResult";
import { getMessages, msg } from "gt-react";
import { useEffect, useState } from "react";

import { toastManager } from "~/components/ui/toast";

import { appAtomRegistry } from "~/rpc/atomRegistry";
import { useAtomCommand } from "~/state/use-atom-command";
import { projectEnvironment } from "~/state/projects";
import { environmentSession, readEnvironmentScope, sessionHasScope } from "~/state/session";

import { FileSaveCoordinator } from "./fileSaveCoordinator";
import {
  clearProjectFileQueryData,
  confirmProjectFileQueryData,
  getProjectFileQueryAtom,
  getUnsavedProjectFile,
  hasUnsavedProjectFile,
  updateUnsavedProjectFile,
  useProjectFileScope,
} from "./projectFilesQueryState";

export interface FileSaveTarget {
  readonly environmentId: EnvironmentId;
  readonly cwd: string;
  readonly relativePath: string;
  readonly scope?: ReturnType<typeof useProjectFileScope>;
}

export type FilePendingListener = (relativePath: string, pending: boolean) => void;

export interface FileSaveSessionDeps {
  readonly debounceMs: number;
  readonly canPersist: (target: FileSaveTarget) => boolean;
  /** Calls `onWritable` each time the target environment regains write access. */
  readonly subscribeWritable: (target: FileSaveTarget, onWritable: () => void) => () => void;
  readonly confirm: (target: FileSaveTarget, contents: string) => boolean;
  /**
   * Shows a failed write until the user or a timeout dismisses it, then calls `onDismissed`.
   * Returns a function that dismisses it early.
   */
  readonly reportFailure: (
    target: FileSaveTarget,
    result: AtomCommandResult<unknown, unknown>,
    onDismissed: () => void,
  ) => () => void;
  readonly readUnsaved: (target: FileSaveTarget) => string | null;
}

export type FileSavePersist = (options: {
  readonly target: FileSaveTarget;
  readonly contents: string;
  readonly explicitEdit: boolean;
}) => Promise<AtomCommandResult<unknown, unknown>>;

interface FileSaveSession {
  explicitEdit: boolean;
  readonly coordinator: FileSaveCoordinator;
  /** Lease count per listener; surfaces may share one listener. */
  readonly listeners: Map<FilePendingListener, number>;
  readonly unsubscribeWritable: () => void;
  leases: number;
  /** The last release flushed, and the session stays open until that settles. */
  flushingOnRelease: boolean;
}

/**
 * One save session, so one ordered write queue, per file. A released session
 * stays open until its flush settles, so a surface rejoining meanwhile reuses
 * it instead of racing the flush. A session that cannot write closes at once,
 * and the next one, or regained write access, resumes the unsaved draft.
 */
export function createFileSaveSessions(deps: FileSaveSessionDeps) {
  const sessions = new Map<string, FileSaveSession>();
  /** Dismisses each file's visible failure; it outlives the session that reported it. */
  const visibleFailures = new Map<string, () => void>();

  const recover = (target: FileSaveTarget, session: FileSaveSession) => {
    if (!deps.canPersist(target)) return;
    const unsaved = deps.readUnsaved(target);
    if (unsaved !== null) {
      session.explicitEdit = false;
      session.coordinator.change(unsaved);
    }
  };

  const create = (
    key: string,
    target: FileSaveTarget,
    persist: FileSavePersist,
  ): FileSaveSession => {
    const listeners = new Map<FilePendingListener, number>();
    const coordinator: FileSaveCoordinator = new FileSaveCoordinator({
      debounceMs: deps.debounceMs,
      canPersist: () => deps.canPersist(target),
      // The last surface's listeners outlive it: a flush that settles after
      // the session is released still has to clear the pending marker.
      onPendingChange: (pending) => {
        for (const listener of listeners.keys()) listener(target.relativePath, pending);
      },
      persist: (contents) => persist({ target, contents, explicitEdit: session.explicitEdit }),
      // A successful write means the file saves again, so an earlier failure is outdated.
      onConfirmed: (contents) => {
        const dismissFailure = visibleFailures.get(key);
        visibleFailures.delete(key);
        dismissFailure?.();
        return deps.confirm(target, contents);
      },
      // One visible error per file: a draft that keeps failing while the user types does not stack errors.
      onFailed: (result) => {
        if (visibleFailures.has(key)) return;
        // An open panel asks which text to keep. A closed one cannot, so that failure shows here.
        if (session.leases > 0 && isChangedOnDisk(result)) return;
        const dismiss = deps.reportFailure(target, result, () => {
          if (visibleFailures.get(key) === dismiss) visibleFailures.delete(key);
        });
        visibleFailures.set(key, dismiss);
      },
      onSettled: () => {
        if (!session.flushingOnRelease) return;
        session.flushingOnRelease = false;
        if (session.leases === 0) {
          if (sessions.get(key) === session) sessions.delete(key);
          session.unsubscribeWritable();
        } else if (coordinator.unconfirmedContents !== null) {
          // A surface rejoined while the release flush failed; retry it once.
          recover(target, session);
        }
      },
    });
    const unsubscribeWritable = deps.subscribeWritable(target, () => recover(target, session));
    const session: FileSaveSession = {
      coordinator,
      explicitEdit: false,
      listeners,
      unsubscribeWritable,
      leases: 0,
      flushingOnRelease: false,
    };
    return session;
  };

  const acquire = ({
    target,
    onPendingChange,
    persist,
  }: {
    readonly target: FileSaveTarget;
    readonly onPendingChange: FilePendingListener;
    readonly persist: FileSavePersist;
  }): (() => void) => {
    const key = fileSaveKey(target);
    const existing = sessions.get(key);
    const session = existing ?? create(key, target, persist);
    sessions.set(key, session);
    session.leases += 1;
    session.listeners.set(onPendingChange, (session.listeners.get(onPendingChange) ?? 0) + 1);
    if (!existing) recover(target, session);
    else if (session.coordinator.unconfirmedContents !== null) {
      onPendingChange(target.relativePath, true);
    }

    let released = false;
    return () => {
      if (released) return;
      released = true;
      session.leases -= 1;
      if (session.leases > 0) {
        const count = (session.listeners.get(onPendingChange) ?? 1) - 1;
        if (count > 0) session.listeners.set(onPendingChange, count);
        else session.listeners.delete(onPendingChange);
        return;
      }
      session.flushingOnRelease = true;
      session.coordinator.flush();
    };
  };

  return {
    /** Holds the file's session open until the returned release runs. */
    acquire,
    /** Edits for a file nobody holds open are dropped, so retired editors stay inert. */
    change(target: FileSaveTarget, contents: string, shown?: string): void {
      const session = sessions.get(fileSaveKey(target));
      if (session && session.leases > 0) {
        target.scope?.change(contents, shown);
        session.explicitEdit = true;
        session.coordinator.change(contents);
      }
    },
    /** Saves the file's unsaved draft at once, also when no surface holds the file open. */
    save(target: FileSaveTarget, onPendingChange: FilePendingListener): void {
      const key = fileSaveKey(target);
      const existing = sessions.get(key);
      const release = acquire({
        target,
        onPendingChange,
        persist: ({ target: currentTarget, contents }) =>
          persistFileTarget(currentTarget, contents),
      });
      const session = existing ?? sessions.get(key);
      if (session) {
        recover(target, session);
        session.coordinator.flush();
      }
      release();
    },
    /** Saves every open file's draft now instead of after the debounce. */
    flushAll(): void {
      for (const session of sessions.values()) session.coordinator.flush();
    },
    /** Whether a running save sends text that the person has changed since. */
    isWritingOlderDraft(): boolean {
      return [...sessions.values()].some((session) => session.coordinator.isWritingOlderDraft);
    },
    /** Forgets the file's unsaved draft and its visible failure. */
    discard(target: FileSaveTarget): void {
      const key = fileSaveKey(target);
      sessions.get(key)?.coordinator.discard();
      visibleFailures.get(key)?.();
      visibleFailures.delete(key);
    },
  };
}

const isProjectWriteFileError = Schema.is(ProjectWriteFileError);

function isChangedOnDisk(result: AtomCommandResult<unknown, unknown>): boolean {
  if (result._tag === "Success") return false;
  const error = squashAtomCommandFailure(result);
  return isProjectWriteFileError(error) && error.failure === "changed_on_disk";
}

function fileSaveKey({ environmentId, cwd, relativePath, scope }: FileSaveTarget): string {
  return JSON.stringify([
    environmentId,
    cwd,
    relativePath,
    scope?.threadId,
    scope?.workspace ?? null,
  ]);
}

function readUnsavedEntry(target: FileSaveTarget) {
  return target.scope
    ? target.scope.unsaved()
    : getUnsavedProjectFile(target.environmentId, target.cwd, target.relativePath);
}

function updateUnsavedEntry(
  target: FileSaveTarget,
  update: Parameters<typeof updateUnsavedProjectFile>[3],
) {
  if (target.scope) target.scope.updateUnsaved(update);
  else updateUnsavedProjectFile(target.environmentId, target.cwd, target.relativePath, update);
}

async function persistFileTarget(
  target: FileSaveTarget,
  contents: string,
  runWrite?: (
    input: EnvironmentRpcTarget<{
      readonly cwd: string;
      readonly relativePath: string;
      readonly contents: string;
      readonly ifRevisions?: ReadonlyArray<string> | undefined;
    }>,
  ) => Promise<AtomCommandResult<unknown, unknown>>,
): Promise<AtomCommandResult<unknown, unknown>> {
  const { environmentId, cwd, relativePath, scope } = target;
  const unsaved = readUnsavedEntry(target);
  // Without a draft there is nothing to save, and nothing that says what a save may replace.
  if (unsaved === null) return AsyncResult.success(undefined);
  const { replaces } = unsaved;
  const writePayload = {
    environmentId,
    input: {
      cwd,
      relativePath,
      contents,
      ...(replaces === null ? {} : { ifRevisions: replaces }),
    },
    ...(scope?.workspace === undefined ? {} : { workspace: scope.workspace }),
  };
  const result = runWrite
    ? await runWrite(writePayload)
    : await runAtomCommand(appAtomRegistry, projectEnvironment.writeFile, writePayload);
  if (result._tag === "Success") return result;
  if (replaces === null) {
    // The person's decision covers one save, so the question is open again.
    updateUnsavedEntry(target, { replaces: [] });
  } else if (isChangedOnDisk(result)) {
    updateUnsavedEntry(target, { changedOnDisk: true });
    appAtomRegistry.refresh(
      scope ? scope.query() : getProjectFileQueryAtom(environmentId, cwd, relativePath),
    );
  } else if (isAtomCommandInterrupted(result) || isAtomCommandOutcomeUnknown(result)) {
    // The save may have arrived without an answer, and must not look like somebody else's change.
    updateUnsavedEntry(target, {
      replaces: [...replaces, fileContentRevision(contents)],
    });
  }
  return result;
}

const fileSaveSessions = createFileSaveSessions({
  debounceMs: 500,
  canPersist: (target) => {
    if (!readEnvironmentScope(target.environmentId, AuthFilesystemWriteScope)) return false;
    const unsaved = readUnsavedEntry(target);
    return !unsaved?.changedOnDisk || unsaved.replaces === null;
  },
  subscribeWritable: ({ environmentId }, onWritable) => {
    const sessionStateAtom = environmentSession.sessionStateAtom(environmentId);
    // A dropped connection keeps the stale grant while waiting, and reconnecting
    // resolves the same grant, so only a settled grant counts as regained access.
    const settledWritable = (state: Parameters<typeof sessionHasScope>[0]) =>
      !state.waiting && sessionHasScope(state, AuthFilesystemWriteScope);
    let writable = settledWritable(appAtomRegistry.get(sessionStateAtom));
    return appAtomRegistry.subscribe(sessionStateAtom, (state) => {
      const next = settledWritable(state);
      if (next && !writable) onWritable();
      writable = next;
    });
  },
  confirm: (target, contents) =>
    target.scope
      ? target.scope.confirm(contents)
      : confirmProjectFileQueryData(
          target.environmentId,
          target.cwd,
          target.relativePath,
          contents,
        ),
  reportFailure: ({ relativePath }, result, onDismissed) => {
    let closed = false;
    let dismiss: (() => void) | undefined;
    void getMessages().then((m) => {
      if (closed) return;
      const reason = isChangedOnDisk(result)
        ? m(
            msg`${{ path: relativePath }} changed on disk while you were editing. Open it again to choose which version to keep.`,
          )
        : result._tag === "Failure" && !isAtomCommandInterrupted(result)
          ? thrownErrorMessage(squashAtomCommandFailure(result), m)
          : null;
      const toastId = toastManager.add({
        type: "error",
        title: m(msg("Could not save file")),
        description: reason ?? m(msg("Please try again.")),
        onRemove: onDismissed,
      });
      dismiss = () => toastManager.close(toastId);
    });
    return () => {
      closed = true;
      dismiss?.();
    };
  },
  readUnsaved: (target) => readUnsavedEntry(target)?.data.contents ?? null,
});

/** Holds the file's save session while the surface is mounted; the last surface to leave flushes. */
export function useFileSaveSession(
  { environmentId, cwd, relativePath }: FileSaveTarget,
  onPendingChange: FilePendingListener,
): FileSaveTarget {
  const scope = useProjectFileScope({ environmentId, cwd, relativePath });
  const writeFile = useAtomCommand(projectEnvironment.writeFileFromEdit);
  const recoverFile = useAtomCommand(projectEnvironment.writeFile);
  const [writer, setWriter] = useState(() => ({ scope, writeFile, recoverFile }));
  const current = writer.scope === scope ? writer : { scope, writeFile, recoverFile };
  if (current !== writer) setWriter(current);
  // oxlint-disable-next-line t3code/no-unreasoned-state-sync -- owns the external per-file save queue through unmount; its captured scope and writer must survive the final flush.
  useEffect(
    () =>
      fileSaveSessions.acquire({
        target: { environmentId, cwd, relativePath, scope },
        onPendingChange,
        persist: ({ target: currentTarget, contents, explicitEdit }) =>
          persistFileTarget(
            currentTarget,
            contents,
            explicitEdit ? current.writeFile : current.recoverFile,
          ),
      }),
    [environmentId, cwd, relativePath, scope, onPendingChange, current],
  );
  return { environmentId, cwd, relativePath, scope };
}

export function changeFileSaveSession(
  target: FileSaveTarget,
  contents: string,
  shown?: string,
): void {
  fileSaveSessions.change(target, contents, shown);
}

/** The person decided that their text wins, whatever the file holds by now. The question stays until the answer. */
export function saveOverChangedFile(
  target: FileSaveTarget,
  onPendingChange: FilePendingListener,
): void {
  updateUnsavedEntry(target, { replaces: null });
  fileSaveSessions.save(target, onPendingChange);
}

/** The person takes the text on disk, and their own is dropped. */
export function dropFileDraft(target: FileSaveTarget): void {
  fileSaveSessions.discard(target);
  if (target.scope) target.scope.clear();
  else clearProjectFileQueryData(target.environmentId, target.cwd, target.relativePath);
}

// A reload drops every draft, so save now and ask while one is not saved. No question on desktop,
// where a prevented unload keeps the window open without a word.
if (typeof window !== "undefined") {
  window.addEventListener?.("beforeunload", (event) => {
    fileSaveSessions.flushAll();
    if (window.desktopBridge !== undefined) return;
    // An edit taken back counts as saved, but not while its own save can still reach the file.
    if (hasUnsavedProjectFile() || fileSaveSessions.isWritingOlderDraft()) event.preventDefault();
  });
}
