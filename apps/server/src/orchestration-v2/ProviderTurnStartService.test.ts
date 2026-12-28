import { it } from "@effect/vitest";
import { EventId, RunAttemptId, ThreadId } from "@t3tools/contracts/baseSchemas";
import * as IdAllocator from "@t3tools/provider-core/server/IdAllocator";
import * as Cause from "effect/Cause";
import * as Context from "effect/Context";
import * as DateTime from "effect/DateTime";
import * as Effect from "effect/Effect";
import * as FileSystem from "effect/FileSystem";
import * as Layer from "effect/Layer";
import * as Path from "effect/Path";
import * as PlatformError from "effect/PlatformError";
import * as Scope from "effect/Scope";
import { expect } from "vite-plus/test";

import * as ServerConfig from "../config.ts";
import * as Sqlite from "../persistence/Sqlite.ts";
import * as TreehouseWorktrees from "../vcs/TreehouseWorktrees.ts";
import { fixture, testLayer } from "../vcs/TreehouseWorktrees.testkit.ts";
import * as TreehouseLeases from "../workspace/treehouseLeases.ts";
import * as ContextHandoffService from "./ContextHandoffService.ts";
import * as EventSink from "./EventSink.ts";
import * as EventStore from "./EventStore.ts";
import * as ProjectionStore from "./ProjectionStore.ts";
import * as ProviderAdapterRegistry from "./ProviderAdapterRegistry.ts";
import * as ProviderSessionManager from "./ProviderSessionManager.ts";
import * as ProviderTurnStart from "./ProviderTurnStartService.ts";
import {
  dispatchFirstTurn,
  layerWithProject,
  makeRunningProvider,
} from "./ProviderTurnStartService.testkit.ts";
import * as RunExecutionService from "./RunExecutionService.ts";
import * as ProviderReplayHarness from "../../testkit/ProviderReplayHarness.ts";
import * as TurnItemPositionStore from "./TurnItemPositionStore.ts";

// Stop at the committed start command so the checkout can change before the worker claims it.
const layer = Layer.mergeAll(
  testLayer,
  Sqlite.layerMemory,
  Layer.unwrap(
    Effect.map(makeRunningProvider(), ({ adapter }) =>
      ProviderReplayHarness.layerWithRegistry(
        { name: "workspace-activation" },
        ProviderAdapterRegistry.layerSingle(adapter),
        { runEffectWorker: false, databaseLayer: Sqlite.layerMemory },
      ),
    ),
  ),
);

const prepare = Effect.fn("WorkspaceActivation.prepare")(function* (input: {
  worktreePath: string;
  workspaceRoot: string;
}) {
  const threadId = yield* dispatchFirstTurn({
    worktreePath: input.worktreePath,
    branch: "feature/restore",
  });
  const store = yield* ProjectionStore.ProjectionStoreV2;
  const projection = store.getThreadProjection(threadId);
  const initial = yield* projection;
  const run = initial.runs[0]!;
  expect(run.status).toBe("starting");
  // Rebind writes need the allocator fixture's lease registry, not the replay server's empty one.
  const sink = Context.get(
    yield* Layer.build(Layer.fresh(EventSink.layer.pipe(Layer.provide(EventStore.layer)))),
    EventSink.EventSinkV2,
  );
  const sessions = yield* ProviderSessionManager.ProviderSessionManagerV2;
  const adapter = yield* (yield* ProviderAdapterRegistry.ProviderAdapterRegistryV2).get(
    run.providerInstanceId,
  );
  const scope = yield* Effect.scope;
  const opened: Array<string | null> = [];
  const nativeChanges: string[] = [];
  const started: RunExecutionService.RunExecutionServiceV2StartRootRunInput[] = [];
  const start = (options: { willRetry?: boolean } = {}) =>
    ProviderTurnStart.ProviderTurnStartServiceV2.use((service) =>
      service.start({ threadId, runId: run.id, ...options }),
    ).pipe(
      Effect.provide(
        Layer.fresh(
          ProviderTurnStart.layer.pipe(
            Layer.provide(
              Layer.mergeAll(
                layerWithProject({
                  workspaceRoot: input.workspaceRoot,
                  onNativeChange: (operation) => nativeChanges.push(operation),
                }),
                ContextHandoffService.layer,
                TurnItemPositionStore.layer,
                Layer.succeed(EventSink.EventSinkV2, sink),
                Layer.succeed(ProviderSessionManager.ProviderSessionManagerV2, {
                  ...sessions,
                  open: Effect.fn("WorkspaceActivation.open")(function* (request) {
                    opened.push(request.runtimePolicy.cwd);
                    return yield* adapter
                      .openSession(request)
                      .pipe(Effect.provideService(Scope.Scope, scope), Effect.orDie);
                  }),
                }),
                Layer.succeed(RunExecutionService.RunExecutionServiceV2, {
                  forkBaseline: () => Effect.succeed(Effect.void),
                  startRootRun: (request) =>
                    Effect.sync(() => {
                      started.push(request);
                    }),
                }),
              ),
            ),
            Layer.provide(IdAllocator.layer),
          ),
        ),
      ),
    );
  return { threadId, initial, run, projection, sink, opened, started, nativeChanges, start };
});

it.effect.each(["current", "stopped", "replaced"] as const)(
  "preserves workspace activation interrupts and retries, settling only the current attempt (%s)",
  (state) =>
    Effect.gen(function* () {
      const fs = yield* FileSystem.FileSystem;
      const workspaceRoot = yield* fs.makeTempDirectoryScoped({ prefix: "t3-activation-failure-" });
      const worktreePath = (yield* Path.Path).join(workspaceRoot, "checkout");
      yield* fs.makeDirectory(worktreePath);
      const { threadId, run, initial, projection, sink, opened, started, start } = yield* prepare({
        worktreePath,
        workspaceRoot,
      });
      const afterSeed = yield* sink.latestSequence();
      const replacement = {
        ...initial.attempts[0]!,
        id: RunAttemptId.make("replacement"),
        attemptOrdinal: 2,
      };
      const race = yield* Effect.gen(function* () {
        const occurredAt = yield* DateTime.now;
        if (state === "current") return;
        const common = { threadId, runId: run.id, occurredAt };
        if (state === "replaced")
          yield* sink.write({
            events: [
              {
                ...common,
                id: EventId.make("replacement-attempt"),
                type: "run-attempt.created",
                payload: replacement,
              },
            ],
          });
        yield* sink.write({
          events: [
            {
              ...common,
              id: EventId.make("concurrent-update"),
              type: "run.updated",
              payload:
                state === "stopped"
                  ? { ...run, status: "interrupted", completedAt: occurredAt }
                  : { ...run, activeAttemptId: replacement.id },
            },
          ],
        });
      }).pipe(Effect.orDie, Effect.cached);
      const activate = (phase: "interrupt" | "retry" | "final") =>
        start({ willRetry: phase === "retry" }).pipe(
          Effect.provideService(FileSystem.FileSystem, {
            ...fs,
            realPath: (target) =>
              Effect.gen(function* () {
                if (target !== worktreePath) return yield* fs.realPath(target);
                if (phase === "interrupt") return yield* Effect.interrupt;
                if (phase === "final") yield* race;
                return yield* PlatformError.systemError({
                  _tag: "PermissionDenied",
                  module: "FileSystem",
                  method: "realPath",
                  pathOrDescriptor: target,
                  cause: "private filesystem diagnostic",
                });
              }),
          }),
        );
      const interrupted = yield* Effect.exit(activate("interrupt"));
      expect(interrupted._tag).toBe("Failure");
      if (interrupted._tag === "Failure")
        expect(Cause.hasInterruptsOnly(interrupted.cause)).toBe(true);
      expect(yield* activate("retry").pipe(Effect.result)).toMatchObject({
        _tag: "Failure",
        failure: { _tag: "ProviderTurnStartError" },
      });
      expect(yield* sink.latestSequence()).toBe(afterSeed);
      yield* activate("final");
      expect(opened).toHaveLength(0);
      expect(started).toHaveLength(0);
      const result = yield* projection;
      if (state === "current") {
        expect(result.runs[0]).toMatchObject({ status: "failed", startedAt: null });
        expect(result.attempts[0]).toMatchObject({ status: "failed", startedAt: null });
        expect(result.nodes[0]).toMatchObject({ status: "failed", startedAt: null });
        expect(result.turnItems).toContainEqual(
          expect.objectContaining({
            type: "error",
            title: "Couldn't activate thread workspace",
            failure: expect.objectContaining({ message: expect.stringContaining("(metadata)") }),
          }),
        );
      } else {
        expect(result.runs[0]).toMatchObject(
          state === "stopped"
            ? { status: "interrupted" }
            : { status: "starting", activeAttemptId: replacement.id },
        );
        expect(result.attempts.every((attempt) => attempt.status === "pending")).toBe(true);
        expect(result.turnItems).toEqual(initial.turnItems);
      }
      expect(JSON.stringify(result)).not.toContain("private filesystem diagnostic");
    }).pipe(Effect.provide(layer)),
);

const returned = Effect.fn("WorkspaceActivation.returned")(function* () {
  const f = yield* fixture();
  const treehouse = yield* TreehouseWorktrees.TreehouseWorktrees.pipe(
    Effect.provide(TreehouseWorktrees.layer),
  );
  const pending = yield* prepare({ workspaceRoot: f.cwd, worktreePath: f.slot });
  yield* f.driver.createWorktree({
    cwd: f.cwd,
    refName: f.parentSha,
    newRefName: "feature/restore",
    path: null,
  });
  const { threadId, initial, sink } = pending;
  yield* f.leases.bindThread({ path: f.slot, threadId, sequence: 1 });
  const childId = ThreadId.make("resume-child");
  const now = yield* DateTime.now;
  yield* sink.write({
    events: [
      {
        id: EventId.make("resume-child-created"),
        type: "thread.created",
        threadId: childId,
        occurredAt: now,
        payload: {
          ...initial.thread,
          id: childId,
          title: "Archived child",
          archivedAt: now,
          activeProviderThreadId: null,
          lineage: {
            rootThreadId: threadId,
            parentThreadId: threadId,
            relationshipToParent: "subagent",
          },
        },
      },
    ],
  });
  expect(
    yield* treehouse.returnIdle({
      cwd: f.cwd,
      path: f.slot,
      branch: "feature/restore",
      headSha: f.parentSha,
      threadIds: [threadId, childId],
      recheck: Effect.succeed(null),
    }),
  ).toBeNull();
  return { ...pending, f, childId, now };
});

it.live.each(["normal", "legacy", "occupied branch"] as const)(
  "starts a returned conversation in its rebound lease, not its recycled old path (%s)",
  (state) =>
    Effect.gen(function* () {
      const { f, threadId, childId, now, projection, opened, started, start } = yield* returned();
      if (state === "legacy") {
        const released = yield* f.leases.releasedThread({ path: f.slot, threadId });
        yield* f.fs.writeFileString(
          released!.recordPath,
          JSON.stringify({
            ...released!.record,
            release: { ...released!.record.release, resuming: true },
          }),
        );
      }
      yield* f.driver.createWorktree({
        cwd: f.cwd,
        refName: f.parentSha,
        newRefName: "unrelated",
        path: null,
      });
      yield* f.fs.writeFileString(f.path.join(f.root, "next-slot"), "");
      if (state === "occupied branch") {
        yield* f.git({ args: ["switch", "feature/restore"] });
        yield* f.fs.writeFileString(f.path.join(f.cwd, "keep-primary-work"), "primary edits");
      }
      yield* start();
      const replacement = f.path.join(f.root, "pool", "2", "repo");
      const branch = yield* f.git({ cwd: replacement, args: ["branch", "--show-current"] });
      expect((yield* projection).thread).toMatchObject({ worktreePath: replacement, branch });
      expect(opened).toEqual([replacement]);
      expect(started).toMatchObject([
        {
          appThread: { worktreePath: replacement, branch },
          runtimePolicy: { cwd: replacement },
          checkpointScope: { cwd: replacement },
          message: { text: "Continue" },
        },
      ]);
      expect(yield* f.git({ cwd: f.slot, args: ["branch", "--show-current"] })).toBe("unrelated");
      if (state === "occupied branch") {
        expect(branch).not.toBe("feature/restore");
        expect(yield* f.git({ args: ["branch", "--show-current"] })).toBe("feature/restore");
        expect(yield* f.fs.readFileString(f.path.join(f.cwd, "keep-primary-work"))).toBe(
          "primary edits",
        );
        expect(yield* f.git({ args: ["rev-parse", "feature/restore"] })).toBe(f.parentSha);
        expect(yield* f.git({ cwd: replacement, args: ["rev-parse", "HEAD"] })).toBe(f.parentSha);
      } else expect(branch).toBe("feature/restore");
      yield* f.leases.assertThread({ path: replacement, threadId });
      const child = yield* (yield* ProjectionStore.ProjectionStoreV2).getThread(childId);
      expect(child).toMatchObject({ worktreePath: replacement, branch, archivedAt: now });
      yield* f.leases.assertThread({ path: replacement, threadId: childId });
    }).pipe(Effect.provide(layer)),
);

it.live(
  "reports Treehouse pool exhaustion clearly when workspace resume cannot allocate a slot",
  () =>
    Effect.gen(function* () {
      const { f, start, opened, started, projection } = yield* returned();
      yield* f.fs.writeFileString(
        f.binary,
        `#!${process.execPath}
process.stderr.write("🌳 Setting up worktree...\\nall 80 worktrees are in use or dirty (max_trees = 80). Run 'treehouse status' to see details, or increase max_trees in treehouse.toml\\n");
process.exit(1);
`,
      );
      yield* start();
      expect(opened).toHaveLength(0);
      expect(started).toHaveLength(0);
      const result = yield* projection;
      expect(result.runs[0]).toMatchObject({ status: "failed", startedAt: null });
      expect(result.turnItems.find((item) => item.type === "error")).toMatchObject({
        title: "Couldn't activate thread workspace",
        failure: {
          message: expect.stringContaining(
            "Treehouse worktree pool is full: all 80 worktrees are in use or dirty (max_trees = 80)",
          ),
        },
      });
    }).pipe(Effect.provide(layer)),
);

it.effect.each(["missing", "recycled"])(
  "refuses native recovery for a %s Treehouse checkout",
  (state) =>
    Effect.gen(function* () {
      const fs = yield* FileSystem.FileSystem;
      const path = yield* Path.Path;
      const pool = (yield* ServerConfig.ServerConfig).worktreesDir;
      const worktreePath = path.join(pool, "slot");
      yield* fs.makeDirectory(worktreePath, { recursive: true });
      const lease = {
        path: worktreePath,
        lease_id: "a".repeat(32),
        lease_holder: "t3-code:test",
        leased_at: "2026-01-01T00:00:00Z",
      };
      const writeSnapshot = (leaseId: string) =>
        fs.writeFileString(
          path.join(pool, "treehouse-state.json"),
          JSON.stringify({
            version: 4,
            worktrees: [
              {
                path: worktreePath,
                leased: true,
                lease_id: leaseId,
                lease_holder: lease.lease_holder,
              },
            ],
          }),
        );
      const { threadId, opened, started, nativeChanges, projection, start, sink } = yield* prepare({
        worktreePath,
        workspaceRoot: yield* fs.makeTempDirectoryScoped({ prefix: "t3-treehouse-recovery-" }),
      });
      yield* writeSnapshot(lease.lease_id);
      const leases = yield* TreehouseLeases.TreehouseLeaseStore.pipe(
        Effect.provide(TreehouseLeases.layer),
      );
      yield* leases.register({ lease, binary: "treehouse", pool });
      yield* leases.bindThread({ path: worktreePath, threadId, sequence: 1 });
      if (state === "missing") yield* fs.remove(worktreePath, { recursive: true });
      else yield* writeSnapshot("b".repeat(32));
      const before = yield* sink.latestSequence();
      expect(yield* start({ willRetry: true }).pipe(Effect.result)).toMatchObject({
        _tag: "Failure",
        failure: { _tag: "ProviderTurnStartError" },
      });
      expect(yield* sink.latestSequence()).toBe(before);
      yield* start();
      const result = yield* projection;
      expect(result.runs[0]?.status).toBe("failed");
      expect(result.turnItems.find((item) => item.type === "error")).toMatchObject({
        failure: { message: expect.stringContaining("Treehouse workspace") },
      });
      expect(nativeChanges).toEqual([]);
      expect(yield* fs.exists(worktreePath)).toBe(state !== "missing");
      expect(opened).toHaveLength(0);
      expect(started).toHaveLength(0);
    }).pipe(Effect.provide(layer)),
);
