import { EnvironmentId, ThreadId } from "@t3tools/contracts/baseSchemas";
import type { VcsStatusResult } from "@t3tools/contracts/git";
import { scopeWorkspaceQuery } from "@t3tools/client-runtime/state/runtime";
import * as AsyncResult from "effect/reactivity/AsyncResult";
import * as Atom from "effect/reactivity/Atom";
import * as AtomRegistry from "effect/reactivity/AtomRegistry";
import { describe, expect, it, vi } from "vite-plus/test";

import { chatGitStatusAtom, vcsEnvironment } from "./vcs";

vi.mock("../connection/runtime", () => ({ connectionAtomRuntime: {} }));
vi.mock("@t3tools/client-runtime/state/vcs", () => ({
  createVcsActionManager: () => ({}),
  createVcsEnvironmentAtoms: () => ({
    status: (target: { readonly input: { readonly cwd: string }; readonly workspace?: unknown }) =>
      Atom.make(AsyncResult.success({ cwd: target.input.cwd, workspace: target.workspace })),
  }),
  createVcsStatusRevalidationAtomFamily: () => () => null,
}));

const status = (changes: Partial<VcsStatusResult> = {}) =>
  AsyncResult.success({
    isRepo: true,
    hasPrimaryRemote: true,
    isDefaultRef: true,
    refName: "main",
    hasWorkingTreeChanges: true,
    workingTree: { files: [], insertions: 1, deletions: 0 },
    hasUpstream: true,
    aheadCount: 0,
    behindCount: 0,
    pr: null,
    ...changes,
  } satisfies VcsStatusResult);

describe("chatGitStatusAtom", () => {
  it("notifies only when a field the chat view reads changes", () => {
    const registry = AtomRegistry.make();
    const source = Atom.make<AsyncResult.AsyncResult<VcsStatusResult, never>>(status());
    const selected = chatGitStatusAtom(source as never);
    const notified: unknown[] = [];
    const unsubscribe = registry.subscribe(selected, (value) => notified.push(value));
    registry.get(selected);
    notified.length = 0;

    registry.set(
      source,
      status({ workingTree: { files: [], insertions: 2, deletions: 0 }, aheadCount: 1 }),
    );
    expect(notified).toEqual([]);

    registry.set(source, status({ refName: "feature" }));
    expect(notified).toHaveLength(1);

    registry.set(source, status({ refName: "feature", hasWorkingTreeChanges: false }));
    expect(notified).toHaveLength(2);

    const pr = () => ({
      number: 42,
      title: "Feature PR",
      url: "https://github.com/pingdotgg/t3code/pull/42",
      baseRef: "main",
      headRef: "feature",
      state: "open" as const,
    });
    const linked = { refName: "feature", hasWorkingTreeChanges: false };
    registry.set(source, status({ ...linked, pr: pr() }));
    expect(notified).toHaveLength(3);

    // A new object with the same data, as each remote status refresh sends.
    registry.set(source, status({ ...linked, pr: pr() }));
    expect(notified).toHaveLength(3);
    unsubscribe();
  });

  it("keeps vcsEnvironment.status registered for workspace scoping", () => {
    const environmentId = EnvironmentId.make("env-1");
    const context = { threadId: ThreadId.make("thread-1"), generation: "a".repeat(32) };
    const raw = vcsEnvironment.status({ environmentId, input: { cwd: "/pool/1" } });
    const scoped = scopeWorkspaceQuery({
      atom: raw,
      environmentId,
      threadId: context.threadId,
      root: "/pool/1",
      availability: { state: "active", cwd: "/pool/2", context },
    });
    expect(scoped).not.toBeNull();
    expect(scoped).not.toBe(raw);
    const registry = AtomRegistry.make();
    expect(AsyncResult.getOrElse(registry.get(scoped!), () => null)).toEqual({
      cwd: "/pool/2",
      workspace: context,
    });
    registry.dispose();
  });
});
