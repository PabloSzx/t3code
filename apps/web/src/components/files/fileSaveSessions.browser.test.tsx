import { render, fakeTimers } from "../../../test/render";
import { AuthFilesystemWriteScope, type AuthSessionState } from "@t3tools/contracts/auth";
import { EnvironmentId, ThreadId } from "@t3tools/contracts/baseSchemas";
import { ProjectWriteFileError } from "@t3tools/contracts/project";
import type { WorkspaceAvailability } from "@t3tools/contracts/workspaceAccess";
import { fileContentRevision } from "@t3tools/shared/fileContentRevision";
import * as Cause from "effect/Cause";
import * as AsyncResult from "effect/reactivity/AsyncResult";
import { StrictMode, createRef, useImperativeHandle } from "react";
import { describe, expect, it, vi } from "vite-plus/test";

const state = vi.hoisted(() => ({
  write: vi.fn(),
  prepare: vi.fn(),
  complete: vi.fn(),
  sessionAtom: null as unknown,
  availability: null as WorkspaceAvailability | null,
  diskText: "read",
  useCustomScope: false,
  customScope: null as ReturnType<
    typeof import("./projectFilesQueryState").useProjectFileScope
  > | null,
}));

// Commands run as Effects; each mock resolves with its command's value.
vi.mock(import("~/state/projects"), async () => {
  const { catch: catchEffect, fail, interrupt, tryPromise } = await import("effect/Effect");
  const { AsyncResult: Result, Atom } = await import("effect/reactivity");
  const optimistic = Atom.family((_key: string) => Atom.make(null as unknown));
  const write = (...args: Array<unknown>) =>
    tryPromise({
      try: async () => {
        const result = await state.write(...args);
        if (result instanceof Error) throw result;
        return result;
      },
      // oxlint-disable-next-line effecttsgo/global-error-in-effect-failure -- test mock forwards rejected Error values as typed failures
      catch: (error): Error => (error instanceof Error ? error : new Error(String(error))),
    }).pipe(
      catchEffect((error) => (error.message.includes("interrupted") ? interrupt : fail(error))),
    );
  return {
    projectEnvironment: {
      optimisticFile: (target: {
        readonly environmentId: string;
        readonly cwd: string;
        readonly relativePath: string;
        readonly threadId?: string;
      }) =>
        optimistic(
          JSON.stringify([
            target.environmentId,
            target.threadId ?? target.cwd,
            target.relativePath,
          ]),
        ),
      readFile: Atom.family(() =>
        Atom.make(() => Result.success({ contents: state.diskText, truncated: false })),
      ) as never,
      writeFile: { label: "recover file", workspaceMode: "captured", run: write },
      writeFileFromEdit: { label: "edit file", workspaceMode: "activate", run: write },
    } as never,
  };
});
vi.mock(import("~/state/shell"), async () => {
  const { promise } = await import("effect/Effect");
  return {
    shellEnvironment: {
      prepareWorkspaceAction: {
        run: (...args: Array<unknown>) => promise(async () => state.prepare(...args)),
      },
      completeWorkspaceAction: {
        run: (...args: Array<unknown>) => promise(async () => state.complete(...args)),
      },
    } as never,
  };
});
vi.mock(import("~/workspaceContext"), async () => {
  const { createContext, useContext } = await import("react");
  const WorkspaceContext = createContext<{
    readonly environmentId: EnvironmentId;
    readonly threadId: ThreadId;
    readonly root: string;
  } | null>(null);
  return {
    WorkspaceContext,
    useWorkspaceSource: () => useContext(WorkspaceContext),
    useWorkspaceAvailability: () => state.availability,
  } as never;
});
// The real session atom boots the connection runtime, whose endless discovery poll
// would keep vi.runAllTimersAsync from ever draining once its timers are faked.
vi.mock(import("~/state/session"), async (original) => {
  const actual = await original();
  const reactivity = await import("effect/reactivity");
  const sessionAtom = reactivity.Atom.make(reactivity.AsyncResult.initial<AuthSessionState>());
  state.sessionAtom = sessionAtom;
  return {
    ...actual,
    environmentSession: { ...actual.environmentSession, sessionStateAtom: () => sessionAtom },
    readEnvironmentScope: () => true,
  };
});
vi.mock(import("./projectFilesQueryState"), async (original) => {
  const actual = await original();
  return {
    ...actual,
    useProjectFileScope: (options: Parameters<typeof actual.useProjectFileScope>[0]) =>
      state.useCustomScope ? state.customScope! : actual.useProjectFileScope(options),
  };
});
vi.mock("~/state/queries", () => ({
  useProjectPathSearch: () => ({ entries: [], error: null, isPending: false, searchedQuery: "" }),
}));
vi.mock("~/state/filesystem", () => ({
  useFilesystemReadAccess: () => ({ canReadFiles: true, isPending: false, error: null }),
}));

import { appAtomRegistry } from "~/rpc/atomRegistry";
import { WorkspaceContext } from "~/workspaceContext";
import {
  changeFileSaveSession,
  dropFileDraft,
  saveOverChangedFile,
  useFileSaveSession,
  type FileSaveTarget,
} from "./fileSaveSessions";

const target = {
  environmentId: EnvironmentId.make("file-save-sessions-browser"),
  cwd: "/workspace",
  relativePath: "README.md",
};
const threadId = ThreadId.make("save-session-thread");

const asksBeforeLeaving = () =>
  !window.dispatchEvent(new Event("beforeunload", { cancelable: true }));

function setup(options: { customScope?: boolean } = {}) {
  state.write.mockReset().mockResolvedValue(undefined);
  state.prepare.mockReset();
  state.complete.mockReset().mockResolvedValue(undefined);
  state.diskText = "read";
  state.useCustomScope = options.customScope ?? false;
  state.availability = {
    state: "active",
    cwd: target.cwd,
    context: { threadId, generation: "a".repeat(32) },
  } as WorkspaceAvailability;
  const confirm = vi.fn().mockReturnValue(true);
  let unsavedEntry: {
    readonly saved: false;
    readonly replaces: ReadonlyArray<string> | null;
    readonly changedOnDisk: boolean;
    readonly data: { readonly contents: string };
  } | null = null;
  const scope = {
    threadId,
    workspace: { threadId, generation: "a".repeat(32) },
    unsaved: () => unsavedEntry,
    change: (contents: string, shown?: string) => {
      unsavedEntry = {
        saved: false,
        replaces: shown === undefined ? null : [fileContentRevision(shown)],
        changedOnDisk: false,
        data: { contents },
      };
    },
    updateUnsaved: (update: {
      replaces?: ReadonlyArray<string> | null;
      changedOnDisk?: boolean;
    }) => {
      if (unsavedEntry) unsavedEntry = { ...unsavedEntry, ...update };
    },
    clear: () => {
      unsavedEntry = null;
    },
    query: () => ({}),
    confirm,
  } as unknown as ReturnType<typeof import("./projectFilesQueryState").useProjectFileScope>;
  state.customScope = scope;
  const pending = vi.fn();
  const editor = createRef<FileSaveTarget>();
  function EditorSurface() {
    const saveTarget = useFileSaveSession(target, pending);
    useImperativeHandle(editor, () => saveTarget, [saveTarget]);
    return <div>editor</div>;
  }
  function MarkdownSurface() {
    const saveTarget = useFileSaveSession(target, pending);
    useImperativeHandle(editor, () => saveTarget, [saveTarget]);
    return <div>markdown</div>;
  }
  const ui = (markdown = false) => (
    <StrictMode>
      <WorkspaceContext value={{ environmentId: target.environmentId, threadId, root: target.cwd }}>
        {markdown ? <MarkdownSurface /> : <EditorSurface />}
      </WorkspaceContext>
    </StrictMode>
  );
  return {
    ui,
    editor,
    pending,
    scope,
    confirm,
    setUnsaved: (contents: string | null) => {
      unsavedEntry =
        contents === null
          ? null
          : { saved: false, replaces: null, changedOnDisk: false, data: { contents } };
    },
  };
}

describe("useFileSaveSession", () => {
  it("keeps one write queue across surface switches", async () => {
    const h = setup({ customScope: true });
    let finishWrite = () => {};
    state.write.mockImplementationOnce(
      () =>
        new Promise((resolve) => {
          finishWrite = () => resolve(undefined);
        }),
    );
    // The surfaces are bare save-session hosts and have no navigation.
    await using screen = await render(h.ui(), { router: false });
    using _timers = fakeTimers();
    changeFileSaveSession(h.editor.current!, "draft", "read");
    await screen.rerender(h.ui(true));
    finishWrite();
    await vi.runAllTimersAsync();
    expect(state.write.mock.calls.map(([, request]) => request)).toEqual([
      {
        environmentId: target.environmentId,
        input: {
          cwd: target.cwd,
          relativePath: target.relativePath,
          contents: "draft",
          ifRevisions: [fileContentRevision("read")],
        },
        workspace: h.scope.workspace,
      },
    ]);
    expect(h.pending).toHaveBeenLastCalledWith("README.md", false);
  });

  it("keeps recovered drafts captured and activates only a new edit", async () => {
    const h = setup({ customScope: true });
    h.setUnsaved("recovered draft");
    state.availability = { state: "released", cwd: null };
    state.customScope = { ...h.scope, workspace: undefined };
    state.prepare.mockResolvedValue({
      workspace: { cwd: "/resumed", context: { threadId, generation: "b".repeat(32) } },
      reservationId: "reservation",
    });
    // The save hook needs workspace context but no route.
    using _timers = fakeTimers();
    await using _screen = await render(h.ui(), { router: false });
    await vi.runAllTimersAsync();
    expect(state.prepare).not.toHaveBeenCalled();
    expect(state.write).not.toHaveBeenCalled();
    expect(h.confirm).not.toHaveBeenCalled();

    changeFileSaveSession(h.editor.current!, "explicit edit");
    await vi.runAllTimersAsync();
    expect(state.prepare).toHaveBeenCalledTimes(1);
    expect(state.write.mock.calls.map(([, request]) => request)).toEqual([
      {
        environmentId: target.environmentId,
        input: { cwd: "/resumed", relativePath: target.relativePath, contents: "explicit edit" },
        workspace: { threadId, generation: "b".repeat(32) },
      },
    ]);
    expect(state.complete).toHaveBeenCalledTimes(1);
  });

  it("separates a retired generation's in-flight write from edits after resume", async () => {
    const h = setup({ customScope: true });
    let finishOldWrite = () => {};
    state.write.mockImplementationOnce(
      () =>
        new Promise((resolve) => {
          finishOldWrite = () => resolve(undefined);
        }),
    );
    // This drives hook lifetime and generation changes without navigation.
    await using screen = await render(h.ui(), { router: false });
    using _timers = fakeTimers();
    const retired = h.editor.current!;
    changeFileSaveSession(retired, "old generation");
    await vi.advanceTimersByTimeAsync(500);
    const oldConfirm = h.confirm;
    const nextConfirm = vi.fn().mockReturnValue(true);
    let nextUnsaved: {
      readonly saved: false;
      readonly replaces: ReadonlyArray<string> | null;
      readonly changedOnDisk: boolean;
      readonly data: { readonly contents: string };
    } | null = null;
    state.customScope = {
      ...h.scope,
      workspace: { threadId, generation: "b".repeat(32) },
      unsaved: () => nextUnsaved,
      change: (contents: string) => {
        nextUnsaved = { saved: false, replaces: null, changedOnDisk: false, data: { contents } };
      },
      confirm: nextConfirm,
    } as unknown as typeof h.scope;
    state.availability = {
      state: "active",
      cwd: target.cwd,
      context: state.customScope.workspace!,
    };
    await screen.rerender(h.ui());
    changeFileSaveSession(retired, "retired callback");
    changeFileSaveSession(h.editor.current!, "new generation");
    await vi.advanceTimersByTimeAsync(500);
    expect(
      state.write.mock.calls.map(([, request]) => [
        request.workspace?.generation,
        request.input.contents,
      ]),
    ).toEqual([
      ["a".repeat(32), "old generation"],
      ["b".repeat(32), "new generation"],
    ]);
    expect(nextConfirm).toHaveBeenCalledWith("new generation");
    finishOldWrite();
    await vi.runAllTimersAsync();
    expect(oldConfirm).toHaveBeenCalledWith("old generation");
    expect(nextConfirm).toHaveBeenCalledTimes(1);
  });

  it("writes a draft that failed while disconnected once the environment reconnects", async () => {
    const h = setup();
    const session = {
      authenticated: true,
      permissions: [AuthFilesystemWriteScope],
    } as unknown as AuthSessionState;
    const sessionAtom = state.sessionAtom as Parameters<typeof appAtomRegistry.set>[0];
    appAtomRegistry.set(sessionAtom, AsyncResult.success(session));
    state.write
      .mockReset()
      .mockRejectedValueOnce(new Error("host is not connected"))
      .mockResolvedValue(undefined);
    await using _screen = await render(h.ui(), { router: false });
    using _timers = fakeTimers();

    // The socket is down, but the last session state still grants write access.
    appAtomRegistry.set(sessionAtom, AsyncResult.waiting(AsyncResult.success(session)));
    changeFileSaveSession(h.editor.current!, "- jam", "");
    await vi.runAllTimersAsync();
    expect(state.write).toHaveBeenCalledOnce();

    // Reconnecting fetches the same grant again; the unsaved draft must be written.
    appAtomRegistry.set(sessionAtom, AsyncResult.success(session));
    await vi.runAllTimersAsync();

    expect(state.write.mock.calls.map(([, request]) => request.input.contents)).toEqual([
      "- jam",
      "- jam",
    ]);
    expect(h.pending).toHaveBeenLastCalledWith("README.md", false);
  });

  it("saves and asks before the page closes only while typed text is not on disk", async () => {
    const h = setup();
    state.write.mockReset().mockRejectedValue(new Error("permission denied"));
    await using _screen = await render(h.ui(), { router: false });
    using _timers = fakeTimers();
    const saveTarget = h.editor.current!;
    expect(asksBeforeLeaving()).toBe(false);

    changeFileSaveSession(saveTarget, "read, mine", "read");
    expect(asksBeforeLeaving()).toBe(true);
    expect(state.write).toHaveBeenCalledOnce();
    await vi.runAllTimersAsync();
    expect(asksBeforeLeaving()).toBe(true);
    await vi.runAllTimersAsync();

    // Taken back to the text on disk.
    changeFileSaveSession(saveTarget, "read", "read, mine");
    expect(asksBeforeLeaving()).toBe(false);
    await vi.runAllTimersAsync();

    // Taken back while the save of the edit runs, which can still reach the file.
    const save = Promise.withResolvers<unknown>();
    state.write.mockReturnValueOnce(save.promise);
    changeFileSaveSession(saveTarget, "read, mine", "read");
    expect(asksBeforeLeaving()).toBe(true);
    changeFileSaveSession(saveTarget, "read", "read, mine");
    expect(asksBeforeLeaving()).toBe(true);
    save.reject(new Error("permission denied"));
    await vi.runAllTimersAsync();
    expect(asksBeforeLeaving()).toBe(false);
    await vi.runAllTimersAsync();

    state.write.mockResolvedValue(undefined);
    changeFileSaveSession(saveTarget, "read, mine again", "read");
    await vi.runAllTimersAsync();
    expect(asksBeforeLeaving()).toBe(false);
  });

  it("never writes over a change from outside until the person chooses", async () => {
    const h = setup();
    state.diskText = "read";
    state.write.mockReset().mockImplementation(async (_registry, { input }) => {
      if (input.ifRevisions && !input.ifRevisions.includes(fileContentRevision(state.diskText))) {
        throw new ProjectWriteFileError({
          cwd: "/",
          relativePath: "f",
          failure: "changed_on_disk",
        });
      }
      state.diskText = input.contents;
      return undefined;
    });
    await using _screen = await render(h.ui(), { router: false });
    using _timers = fakeTimers();
    const saveTarget = h.editor.current!;
    const draft = () => saveTarget.scope!.unsaved();
    changeFileSaveSession(saveTarget, "read, mine", "read");
    await vi.runAllTimersAsync();
    expect(state.diskText).toBe("read, mine");

    state.diskText = "from an agent";
    changeFileSaveSession(saveTarget, "read, mine, more", "read, mine");
    await vi.runAllTimersAsync();
    changeFileSaveSession(saveTarget, "read, mine, more, still", "read, mine, more");
    await vi.runAllTimersAsync();
    expect(state.diskText).toBe("from an agent");
    expect(draft()?.data.contents).toBe("read, mine, more, still");

    // The decision covers one save. If that one fails, the next must not remove a later change.
    state.write.mockRejectedValueOnce(new Error("host is not connected"));
    saveOverChangedFile(saveTarget, h.pending);
    await vi.runAllTimersAsync();
    state.diskText = "from an agent, later";
    changeFileSaveSession(saveTarget, "mine, still", "read, mine, more, still");
    await vi.runAllTimersAsync();
    expect(state.diskText).toBe("from an agent, later");

    // It writes at once, and the question stays until the answer.
    saveOverChangedFile(saveTarget, h.pending);
    expect(state.diskText).toBe("mine, still");
    expect(draft()?.changedOnDisk).toBe(true);
    await vi.runAllTimersAsync();
    expect(draft()).toBeNull();

    state.diskText = "from an agent again";
    changeFileSaveSession(saveTarget, "mine again", "mine, still");
    await vi.runAllTimersAsync();
    dropFileDraft(saveTarget);
    await vi.runAllTimersAsync();
    expect(state.diskText).toBe("from an agent again");
    expect(draft()).toBeNull();

    // A save can arrive while its answer is lost. The next one is not a conflict with itself.
    state.write.mockImplementationOnce(async (_registry, { input }) => {
      state.diskText = input.contents;
      throw Cause.squash(Cause.interrupt());
    });
    changeFileSaveSession(saveTarget, "arrived", "from an agent again");
    await vi.runAllTimersAsync();
    changeFileSaveSession(saveTarget, "arrived, more", "arrived");
    await vi.runAllTimersAsync();
    expect(state.diskText).toBe("arrived, more");
  });
});
