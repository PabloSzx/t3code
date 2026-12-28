import { EnvironmentId, ThreadId } from "@t3tools/contracts/baseSchemas";
import type { ProjectReadFileResult } from "@t3tools/contracts/project";
import { fileContentRevision } from "@t3tools/shared/fileContentRevision";
import { afterEach, describe, expect, it, vi } from "vite-plus/test";

const registryTasks = vi.hoisted(() => new Set<() => void>());

vi.mock("~/rpc/atomRegistry", async () => {
  const { AtomRegistry } = await import("effect/reactivity");
  return {
    appAtomRegistry: AtomRegistry.make({
      scheduleTask: (task) => {
        registryTasks.add(task);
        return () => {
          registryTasks.delete(task);
        };
      },
    }),
  };
});
import {
  createProjectFileScope,
  clearProjectFileQueryData,
  confirmProjectFileQueryData,
  getOptimisticProjectFileQueryData,
  getUnsavedProjectFile,
  resolveProjectFileQueryData,
  setProjectFileQueryData,
} from "./projectFilesQueryState";

const environmentId = EnvironmentId.make("environment-project-files-query-test");

function drainRegistryTasks(): void {
  while (registryTasks.size > 0) {
    const tasks = [...registryTasks];
    registryTasks.clear();
    for (const task of tasks) task();
  }
}

describe("project files queries", () => {
  afterEach(() => {
    clearProjectFileQueryData(environmentId, "/repo", "convex.json");
    drainRegistryTasks();
    vi.useRealTimers();
    vi.unstubAllGlobals();
  });

  it("keeps the latest optimistic draft when an older write finishes", () => {
    vi.stubGlobal("window", {});
    const initial = {
      relativePath: "convex.json",
      contents: '{"nodeVersion":"20"}',
      byteLength: 20,
      truncated: false,
    } satisfies ProjectReadFileResult;
    const older = '{"nodeVersion":"220"}';
    const latest = '{"nodeVersion":"22"}';
    setProjectFileQueryData(environmentId, "/repo", "convex.json", older, initial.contents);
    setProjectFileQueryData(environmentId, "/repo", "convex.json", latest, older);
    // Nothing is saved yet, so a save still replaces the text that was read.
    expect(getUnsavedProjectFile(environmentId, "/repo", "convex.json")?.replaces).toEqual([
      fileContentRevision(initial.contents),
    ]);

    expect(getOptimisticProjectFileQueryData(environmentId, "/repo", "convex.json")?.contents).toBe(
      '{"nodeVersion":"22"}',
    );

    expect(
      confirmProjectFileQueryData(environmentId, "/repo", "convex.json", '{"nodeVersion":"220"}'),
    ).toBe(false);
    expect(getUnsavedProjectFile(environmentId, "/repo", "convex.json")?.replaces).toEqual([
      fileContentRevision(older),
    ]);

    expect(resolveProjectFileQueryData(environmentId, "/repo", "convex.json", initial)).toEqual({
      relativePath: "convex.json",
      contents: '{"nodeVersion":"22"}',
      byteLength: 20,
      truncated: false,
    });

    expect(
      confirmProjectFileQueryData(environmentId, "/repo", "convex.json", '{"nodeVersion":"22"}'),
    ).toBe(true);
    drainRegistryTasks();
    // With no preview open, the saved overlay stays after its unsaved mount is released.
    expect(getOptimisticProjectFileQueryData(environmentId, "/repo", "convex.json")?.contents).toBe(
      '{"nodeVersion":"22"}',
    );
  });
  it("keeps a returned workspace's unsaved draft out of the checkout that reuses its path", () => {
    vi.stubGlobal("window", {});
    const threadA = ThreadId.make("draft-owner-a");
    const generationA = "a".repeat(32);
    const scopeA = createProjectFileScope({
      environmentId,
      cwd: "/pool/1/repo",
      relativePath: "notes.md",
      threadId: threadA,
      workspace: { threadId: threadA, generation: generationA },
    });
    scopeA.change("unsaved from A");

    // A is returned, then resumed in a different physical slot with a new lease generation.
    const resumedA = createProjectFileScope({
      environmentId,
      cwd: "/pool/2/repo",
      relativePath: "notes.md",
      threadId: threadA,
      workspace: { threadId: threadA, generation: "b".repeat(32) },
    });
    expect(resumedA.data()?.contents).toBe("unsaved from A");
    expect(resumedA.unsaved()).toBeNull();
    expect(resumedA.requiresRetry()).toBe(true);
    expect(resumedA.confirm("unsaved from A")).toBe(false);

    // Another thread now leases A's old slot path; it never sees A's text.
    const threadB = ThreadId.make("slot-reuser-b");
    const scopeB = createProjectFileScope({
      environmentId,
      cwd: "/pool/1/repo",
      relativePath: "notes.md",
      threadId: threadB,
      workspace: { threadId: threadB, generation: "c".repeat(32) },
    });
    expect(scopeB.data()).toBeNull();
    expect(scopeB.unsaved()).toBeNull();

    // An explicit edit after resume adopts the text for the new generation and allows saving.
    resumedA.change("unsaved from A");
    expect(resumedA.unsaved()?.data.contents).toBe("unsaved from A");
    expect(resumedA.requiresRetry()).toBe(false);
  });
});
