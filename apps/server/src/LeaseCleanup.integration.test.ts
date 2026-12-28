import { assert, it } from "@effect/vitest";
import * as Context from "effect/Context";
import * as DateTime from "effect/DateTime";
import * as Effect from "effect/Effect";
import * as Layer from "effect/Layer";
import * as Schema from "effect/Schema";
import * as Stream from "effect/Stream";
import * as TestClock from "effect/testing/TestClock";
import * as IdAllocator from "@t3tools/provider-core/server/IdAllocator";
import * as EventSink from "./orchestration-v2/EventSink.ts";
import { ProjectId, ThreadId } from "@t3tools/contracts/baseSchemas";
import type { OrchestrationV2ThreadShell } from "@t3tools/contracts/orchestrationV2";
import { ProviderInstanceId } from "@t3tools/contracts/providerInstance";
import { ServerSettingsPatch } from "@t3tools/contracts/settings";
import * as HostProcess from "@t3tools/shared/HostProcess";
import * as ServerConfig from "./config.ts";
import * as ProcessRunner from "./processRunner.ts";
import * as ServerOwnership from "./serverOwnership.ts";
import * as ServerRuntimeState from "./serverRuntimeState.ts";
import * as StorageCleanup from "./storageCleanup.ts";
import * as ProjectStore from "./orchestration-v2/ProjectStore.ts";
import * as ProjectionStore from "./orchestration-v2/ProjectionStore.ts";
import * as ProviderSessionManager from "./orchestration-v2/ProviderSessionManager.ts";
import * as GitVcsDriver from "./vcs/GitVcsDriver.ts";
import * as GitManager from "./git/GitManager.ts";
import * as Sqlite from "./persistence/Sqlite.ts";
import * as Orchestrator from "./orchestration-v2/Orchestrator.ts";
import * as TerminalManager from "./terminal/Manager.ts";
import { ServerActivation } from "./serverActivation.ts";
import { fixture, testLayer } from "./vcs/TreehouseWorktrees.testkit.ts";
import * as GitWorkflowService from "./git/GitWorkflowService.ts";
import * as PendingSettleScripts from "./orchestration-v2/PendingSettleScripts.ts";
import * as ThreadManagement from "./orchestration-v2/ThreadManagementService.ts";
import * as ThreadCommandExecutor from "./orchestration-v2/ThreadCommandExecutor.ts";
import * as TaskFolders from "./workspace/TaskFolders.ts";

// Ports these fixtures never reach: no checkout belongs to a task folder or awaits a settle script.
const idleCleanupPorts = Layer.mergeAll(
  ThreadCommandExecutor.layer,
  IdAllocator.layer,
  Layer.mock(EventSink.EventSinkV2)({}),
  Layer.mock(GitWorkflowService.GitWorkflowService)({}),
  Layer.mock(PendingSettleScripts.PendingSettleScripts)({
    has: () => false,
    isQueued: () => false,
    track: () => (effect) => effect,
    unstarted: [],
  }),
  Layer.mock(TaskFolders.TaskFolders)({ find: () => Effect.succeed(null) }),
  Layer.mock(ThreadManagement.ThreadManagementService)({}),
);

const decodeSettingsPatch = Schema.decodeUnknownEffect(ServerSettingsPatch);

const makeCleanupPorts = (input: {
  readonly cwd: string;
  readonly driver: GitVcsDriver.GitVcsDriver["Service"];
  readonly threads?: readonly OrchestrationV2ThreadShell[];
}) => {
  const project = { id: ProjectId.make("project-code"), workspaceRoot: input.cwd };
  const threads = [...(input.threads ?? [])];
  return Layer.mergeAll(
    Layer.succeed(ProjectionStore.ProjectionStoreV2, {
      getShellSnapshot: () => Effect.succeed({ snapshotSequence: 1, threads, archivedThreads: [] }),
      // Parents of these fixtures were moved away or deleted.
      getThread: (threadId: ThreadId) =>
        Effect.fail(new ProjectionStore.ProjectionStoreThreadNotFoundError({ threadId })),
    } as unknown as ProjectionStore.ProjectionStoreV2["Service"]),
    Layer.mock(ProviderSessionManager.ProviderSessionManagerV2)({
      isLive: () => Effect.succeed(false),
    }),
    Layer.succeed(GitVcsDriver.GitVcsDriver, input.driver),
    Layer.mock(GitManager.GitManager)({
      invalidateStatus: () => Effect.void,
    }),
    Sqlite.layerMemory,
    Layer.succeed(ProjectStore.ProjectStoreV2, {
      listShells: () => Effect.succeed([project]),
      list: () => Effect.succeed([project]),
    } as unknown as ProjectStore.ProjectStoreV2["Service"]),
    Layer.mock(Orchestrator.OrchestratorV2)({
      streamDomainEvents: Stream.empty,
      dispatch: () => Effect.succeed({ sequence: 2 } as never),
    }),
    Layer.mock(TerminalManager.TerminalManager)({
      listMetadata: Effect.succeed([]),
      subscribeMetadata: () => Effect.succeed(() => {}),
      close: () => Effect.void,
    }),
    idleCleanupPorts,
  );
};

const subagentShell = (input: {
  readonly id: string;
  readonly parentThreadId: string;
  readonly rootThreadId: string;
  readonly worktreePath: string;
  readonly branch: string;
  readonly timestamp: string;
}): OrchestrationV2ThreadShell => {
  const at = DateTime.makeUnsafe(input.timestamp);
  return {
    id: ThreadId.make(input.id),
    projectId: ProjectId.make("project-code"),
    title: input.id,
    createdBy: "agent",
    creationSource: "mcp",
    providerInstanceId: ProviderInstanceId.make("pi"),
    modelSelection: { instanceId: ProviderInstanceId.make("pi"), model: "test" },
    runtimeMode: "full-access",
    interactionMode: "default",
    branch: input.branch,
    worktreePath: input.worktreePath,
    pullRequests: [],
    lineage: {
      parentThreadId: ThreadId.make(input.parentThreadId),
      rootThreadId: ThreadId.make(input.rootThreadId),
      relationshipToParent: "subagent",
    },
    forkedFrom: null,
    activeProviderThreadId: null,
    latestRunId: null,
    latestRunRequestedAt: at,
    latestRunStartedAt: at,
    latestRunCompletedAt: at,
    latestRunStopRequested: false,
    latestRunBackgroundWake: false,
    activeRunId: null,
    blockedOnThreadWait: false,
    activityRunStatus: null,
    activityRunStartedAt: null,
    status: "completed",
    lastError: null,
    lastErrorClass: null,
    usageLimitResetAt: null,
    pendingRuntimeRequest: null,
    pendingGuestMessageCount: 0,
    latestUserMessageAt: at,
    latestUserAuthoredMessageAt: at,
    hasActionableProposedPlan: false,
    pendingBackgroundTasks: [],
    providerInstanceHistory: [],
    goal: null,
    createdAt: at,
    updatedAt: at,
    archivedAt: null,
    settledAt: null,
    settledOverride: null,
    snoozedAt: null,
    snoozedUntil: null,
    pinnedAt: null,
    pinOrderKey: null,
    lastVisitedAt: at,
    deletedAt: null,
    itemCount: 0,
    runlessItemCount: 0,
  } as unknown as OrchestrationV2ThreadShell;
};

it.effect("does not reclaim an external lease using the retired acquisition-age policy", () =>
  Effect.gen(function* () {
    yield* TestClock.setTime(Date.parse("2026-01-10T00:00:00Z"));
    const f = yield* fixture();
    yield* f.settings.updateSettings(
      yield* decodeSettingsPatch({ storageCleanup: { leaseHardExpiryDays: 7 } }),
    );
    const runner = yield* ProcessRunner.ProcessRunner;
    assert.equal(
      (yield* runner.run({
        command: f.binary,
        args: ["get", "--lease", "--json", "--lease-holder", "external-task", "--no-fetch"],
        cwd: f.cwd,
        stdin: "",
      })).code,
      0,
    );
    yield* f.fs.writeFileString(f.path.join(f.slot, "local-work"), "preserve external work");
    const ports = Layer.mergeAll(
      Layer.mock(ProjectionStore.ProjectionStoreV2)({}),
      Layer.mock(ProviderSessionManager.ProviderSessionManagerV2)({}),
      Layer.mock(GitVcsDriver.GitVcsDriver)({}),
      Layer.mock(GitManager.GitManager)({}),
      Sqlite.layerMemory,
      Layer.mock(ProjectStore.ProjectStoreV2)({ listShells: () => Effect.succeed([]) }),
      Layer.mock(Orchestrator.OrchestratorV2)({ streamDomainEvents: Stream.empty }),
      Layer.mock(TerminalManager.TerminalManager)({
        listMetadata: Effect.succeed([]),
        subscribeMetadata: () => Effect.succeed(() => {}),
      }),
      idleCleanupPorts,
    );
    const context = yield* Layer.build(StorageCleanup.layer.pipe(Layer.provide(ports))).pipe(
      Effect.provideService(ServerActivation, Effect.never),
    );
    const cleanup = Context.get(context, StorageCleanup.StorageCleanup);
    const report = yield* cleanup.runNow;
    assert.equal(report.counts.removed, 0);
    assert.equal(
      yield* f.fs.readFileString(f.path.join(f.slot, "local-work")),
      "preserve external work",
    );
    assert.deepEqual(yield* cleanup.leaseTasks, []);
  }).pipe(Effect.provide(testLayer)),
);

it.effect(
  "reclaims an expired T3-owned Treehouse lease with no bound threads while preserving fresh ones",
  () =>
    Effect.gen(function* () {
      yield* TestClock.setTime(Date.parse("2026-01-01T00:00:00Z"));
      const f = yield* fixture();
      yield* f.settings.updateSettings(
        yield* decodeSettingsPatch({ storageCleanup: { worktreeAfterDays: 1 } }),
      );
      yield* f.driver.createWorktree({
        cwd: f.cwd,
        refName: f.parentSha,
        newRefName: "abandoned-orphan",
        path: null,
      });
      assert.isTrue(yield* f.fs.exists(f.slot));

      const context = yield* Layer.build(
        StorageCleanup.layer.pipe(
          Layer.provide(makeCleanupPorts({ cwd: f.cwd, driver: f.driver })),
        ),
      ).pipe(Effect.provideService(ServerActivation, Effect.never));
      const cleanup = Context.get(context, StorageCleanup.StorageCleanup);

      // Fresh unbound lease stays protected before the expiry window elapses.
      const freshReport = yield* cleanup.runNow;
      assert.equal(freshReport.counts.removed, 0);
      assert.isTrue(yield* f.fs.exists(f.slot));

      yield* TestClock.setTime(Date.parse("2026-01-10T00:00:00Z"));
      // No conversation can recover this checkout's own work, so expiry keeps it.
      yield* f.fs.writeFileString(f.path.join(f.slot, "file"), "uncommitted\n");
      const dirty = yield* cleanup.runNow;
      assert.equal(dirty.counts.removed, 0);
      assert.match(dirty.entries[0]?.reason ?? "", /uncommitted changes/);
      yield* f.git({ cwd: f.slot, args: ["checkout", "--", "file"] });
      yield* f.git({ cwd: f.slot, args: ["checkout", "--detach"] });
      yield* f.git({ cwd: f.slot, args: ["commit", "--allow-empty", "-m", "local only"] });
      const detached = yield* cleanup.runNow;
      assert.equal(detached.counts.removed, 0);
      assert.match(detached.entries[0]?.reason ?? "", /commits not on a remote-tracking ref/);
      yield* f.git({ cwd: f.slot, args: ["checkout", "abandoned-orphan"] });

      // An expired unbound lease without local work is reclaimed and its branch survives.
      const report = yield* cleanup.runNow;
      assert.equal(report.counts.removed, 1, JSON.stringify(report.entries));
      assert.isFalse(yield* f.fs.exists(f.slot));
      assert.equal(
        yield* f.git({ args: ["rev-parse", "refs/heads/abandoned-orphan"] }),
        f.parentSha,
      );
    }).pipe(Effect.provide(testLayer)),
);

it.effect(
  "reclaims an expired checkout shared only by idle sibling subagents whose parent moved away",
  () =>
    Effect.gen(function* () {
      yield* TestClock.setTime(Date.parse("2026-01-01T00:00:00Z"));
      const f = yield* fixture();
      yield* TestClock.setTime(Date.parse("2026-01-10T00:00:00Z"));
      yield* f.settings.updateSettings(
        yield* decodeSettingsPatch({ storageCleanup: { worktreeAfterDays: 1 } }),
      );
      yield* f.driver.createWorktree({
        cwd: f.cwd,
        refName: f.parentSha,
        newRefName: "abandoned-siblings",
        path: null,
      });
      yield* f.leases.bindThread({ path: f.slot, threadId: "sub-a", sequence: 1 });
      yield* f.leases.bindThread({ path: f.slot, threadId: "sub-b", sequence: 2 });
      const siblings = [
        subagentShell({
          id: "sub-a",
          parentThreadId: "moved-root",
          rootThreadId: "moved-root",
          worktreePath: f.slot,
          branch: "abandoned-siblings",
          timestamp: "2026-01-02T00:00:00Z",
        }),
        subagentShell({
          id: "sub-b",
          parentThreadId: "moved-root",
          rootThreadId: "moved-root",
          worktreePath: f.slot,
          branch: "abandoned-siblings",
          timestamp: "2026-01-02T00:00:00Z",
        }),
      ];
      const context = yield* Layer.build(
        StorageCleanup.layer.pipe(
          Layer.provide(makeCleanupPorts({ cwd: f.cwd, driver: f.driver, threads: siblings })),
        ),
      ).pipe(Effect.provideService(ServerActivation, Effect.never));
      const cleanup = Context.get(context, StorageCleanup.StorageCleanup);
      const report = yield* cleanup.runNow;
      assert.equal(report.counts.removed, 1);
      assert.isFalse(yield* f.fs.exists(f.slot));
      assert.isTrue(
        (yield* f.leases.releasedThread({ path: f.slot, threadId: "sub-a" }))?.record.returned,
      );
      assert.isTrue(
        (yield* f.leases.releasedThread({ path: f.slot, threadId: "sub-b" }))?.record.returned,
      );
    }).pipe(Effect.provide(testLayer)),
);

it.effect.each(["intact", "partial", "markerless", "repaired"] as const)(
  "preserves a prior server's interrupted Treehouse checkout (%s)",
  (state) =>
    Effect.gen(function* () {
      yield* TestClock.setTime(Date.parse("2026-01-01T00:00:00Z"));
      const f = yield* fixture();
      yield* TestClock.setTime(Date.parse("2026-01-10T00:00:00Z"));
      const config = yield* ServerConfig.ServerConfig;
      yield* f.settings.updateSettings(
        yield* decodeSettingsPatch({ storageCleanup: { worktreeAfterDays: 1 } }),
      );
      yield* f.driver.createWorktree({
        cwd: f.cwd,
        refName: f.parentSha,
        newRefName: "interrupted-destroy",
        path: null,
      });
      yield* f.leases.bindThread({ path: f.slot, threadId: "sub-c", sequence: 1 });
      const owned = yield* f.leases.read(f.slot);
      assert.isNotNull(owned);
      const owner = yield* ServerOwnership.acquireServerOwnership(
        config.serverRuntimeStatePath,
      ).pipe(
        Effect.provideService(HostProcess.HomeDirectory, f.root),
        Effect.provideService(HostProcess.Environment, {}),
      );
      yield* owner.publish(
        yield* ServerRuntimeState.makePersistedServerRuntimeState({
          config: { host: undefined, devUrl: undefined },
          port: 1234,
        }),
      );
      yield* f.fs.writeFileString(
        owned!.recordPath,
        JSON.stringify({
          ...owned!.record,
          pool: f.path.join(f.root, "pool"),
          recovered: state === "repaired",
          release:
            state === "repaired"
              ? undefined
              : {
                  projectPath: f.cwd,
                  repository: f.path.join(f.cwd, ".git"),
                  branch: "interrupted-destroy",
                  headSha: f.parentSha,
                  threadIds: ["sub-c"],
                  ownerPid: process.pid,
                  ownerId: "previous-server-owner",
                },
        }),
      );
      if (state === "partial") yield* f.fs.remove(f.path.join(f.slot, "file"));
      if (state === "markerless") yield* f.fs.remove(f.path.join(f.slot, ".git"));
      const child = subagentShell({
        id: "sub-c",
        parentThreadId: "root",
        rootThreadId: "root",
        worktreePath: f.slot,
        branch: "interrupted-destroy",
        timestamp: "2026-01-02T00:00:00Z",
      });
      const context = yield* Layer.build(
        StorageCleanup.layer.pipe(
          Layer.provide(makeCleanupPorts({ cwd: f.cwd, driver: f.driver, threads: [child] })),
        ),
      ).pipe(Effect.provideService(ServerActivation, Effect.never));
      const cleanup = Context.get(context, StorageCleanup.StorageCleanup);
      const report = yield* cleanup.runNow;
      assert.equal(report.counts.removed, 0, JSON.stringify(report.entries));
      assert.isTrue(yield* f.fs.exists(f.slot));
      if (state === "repaired") {
        assert.equal(report.counts.failed, 0, JSON.stringify(report.entries));
        yield* f.leases.assertThread({ path: f.slot, threadId: "sub-c" });
      } else {
        assert.equal(report.counts.failed, 1, JSON.stringify(report.entries));
        assert.equal(
          report.entries.find((entry) => entry.path === f.slot)?.outcome,
          "failed",
          JSON.stringify(report.entries),
        );
        assert.isFalse(
          (yield* f.leases.releasedThread({ path: f.slot, threadId: "sub-c" }))?.record.returned,
        );
      }
    }).pipe(Effect.provide(testLayer)),
);
