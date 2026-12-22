import {
  CommandId,
  MessageId,
  ProjectId,
  ProviderInstanceId,
  ProviderTurnId,
  SourceControlProviderError,
  SourceControlProviderKind,
  ThreadId,
} from "@t3tools/contracts";
import type * as ProviderAdapter from "@t3tools/provider-core/server/ProviderAdapter";
import * as DateTime from "effect/DateTime";
import * as Queue from "effect/Queue";
import * as Ref from "effect/Ref";
import * as Stream from "effect/Stream";
import * as EventSink from "./EventSink.ts";
import * as Orchestrator from "./Orchestrator.ts";
import {
  makeCapturingCodexAdapter,
  type CapturedTurn,
} from "../../testkit/CapturingCodexAdapter.ts";
import * as NodeCrypto from "@effect/platform-node/NodeCrypto";
import * as NodeServices from "@effect/platform-node/NodeServices";
import * as ServerConfig from "../config.ts";
import * as GitManager from "../git/GitManager.ts";
import * as GitVcsDriver from "../vcs/GitVcsDriver.ts";
import * as VcsDriverRegistry from "../vcs/VcsDriverRegistry.ts";
import * as VcsProjectConfig from "../vcs/VcsProjectConfig.ts";
import * as VcsProcess from "../vcs/VcsProcess.ts";
import * as ServerSettings from "../serverSettings.ts";
import * as ProjectSetupScriptRunner from "../project/ProjectSetupScriptRunner.ts";
import * as ProviderRegistry from "../provider/ProviderRegistry.ts";
import * as SourceControlProviderRegistry from "../sourceControl/SourceControlProviderRegistry.ts";
import * as TextGeneration from "../textGeneration/TextGeneration.ts";
import * as ProjectionStore from "./ProjectionStore.ts";
import * as ProjectStore from "./ProjectStore.ts";
import * as PullRequestService from "../pullRequest/PullRequestService.ts";
import * as Effect from "effect/Effect";
import * as Layer from "effect/Layer";

import * as GitWorkflow from "../git/GitWorkflowService.ts";
import * as ProjectService from "../project/ProjectService.ts";
import * as TaskFolders from "../workspace/TaskFolders.ts";

// No project in these tests tracks a repository, so no thread works in a task folder.
export const layerNoTaskFolders = Layer.mock(TaskFolders.TaskFolders)({
  plan: () => Effect.succeed(null),
  find: () => Effect.succeed(null),
});

export const layerWithProject = ({
  workspaceRoot,
  onNativeChange,
}: {
  workspaceRoot?: string;
  onNativeChange?: (operation: "prune" | "create") => void;
} = {}) =>
  Layer.mergeAll(
    Layer.mock(ProjectSetupScriptRunner.ProjectSetupScriptRunner)({
      runForThread: () => Effect.succeed({ status: "no-script" }),
    }),
    layerNoTaskFolders,
    Layer.mock(GitWorkflow.GitWorkflowService)({
      pruneWorktrees: () => Effect.sync(() => onNativeChange?.("prune")),
      createWorktree: () =>
        Effect.sync(() => {
          onNativeChange?.("create");
          return {} as never;
        }),
    }),
    Layer.mock(ProjectStore.ProjectStoreV2)({
      get: (projectId) =>
        workspaceRoot === undefined
          ? Effect.succeedNone
          : Effect.succeedSome({
              projectId,
              title: "Workspace",
              workspaceRoot,
              defaultModelSelection: null,
              scripts: [],
              createdAt: "2026-01-01T00:00:00Z",
              updatedAt: "2026-01-01T00:00:00Z",
              deletedAt: null,
            } as never),
    }),
    Layer.mock(ProjectService.ProjectService)({
      getById: (id) =>
        workspaceRoot === undefined
          ? Effect.succeedNone
          : Effect.succeedSome({
              id,
              title: "Workspace",
              workspaceRoot,
              defaultModelSelection: null,
              scripts: [],
              createdAt: "2026-01-01T00:00:00Z",
              updatedAt: "2026-01-01T00:00:00Z",
              deletedAt: null,
            }),
    }),
  );

export const layer = layerWithProject();

const modelSelection = { instanceId: ProviderInstanceId.make("codex"), model: "test-model" };

export const dispatchFirstTurn = Effect.fn("TurnStartTest.dispatchFirstTurn")(function* (
  input: { worktreePath?: string; branch?: string } = {},
) {
  const orchestrator = yield* Orchestrator.OrchestratorV2;
  const threadId = ThreadId.make("thread:turn-start");
  yield* orchestrator.dispatch({
    type: "thread.create",
    commandId: CommandId.make("create"),
    threadId,
    projectId: ProjectId.make("project:turn-start"),
    title: "Retained conversation",
    modelSelection,
    runtimeMode: "full-access",
    interactionMode: "default",
    branch: input.branch ?? null,
    worktreePath: input.worktreePath ?? null,
    createdBy: "user",
    creationSource: "web",
  });
  yield* orchestrator.dispatch({
    type: "message.dispatch",
    commandId: CommandId.make("first"),
    threadId,
    messageId: MessageId.make("first"),
    text: "Continue",
    attachments: [],
    dispatchMode: { type: "start_immediately" },
    createdBy: "user",
    creationSource: "web",
  });
  return threadId;
});

// A new queue per session keeps a dead process's events out of its replacement.
export const makeRunningProvider = Effect.fn("TurnStartTest.makeRunningProvider")(function* () {
  const base = makeCapturingCodexAdapter(yield* Ref.make<ReadonlyArray<CapturedTurn>>([]), {
    modelSelection,
    response: "",
  });
  const original = yield* base.getCapabilities();
  const capabilities = { ...original, turns: { ...original.turns, supportsDurableSteering: true } };
  const turns = yield* Queue.unbounded<{
    turn: ProviderAdapter.ProviderAdapterTurnInput;
    events: Queue.Queue<ProviderAdapter.ProviderAdapterEvent, ProviderAdapter.ProviderAdapterError>;
  }>();
  const adapter: ProviderAdapter.ProviderAdapter["Service"] = {
    ...base,
    getCapabilities: () => Effect.succeed(capabilities),
    openSession: Effect.fn("TurnStartTest.openSession")(function* (input) {
      const session = yield* base.openSession(input);
      const events = yield* Queue.unbounded<
        ProviderAdapter.ProviderAdapterEvent,
        ProviderAdapter.ProviderAdapterError
      >();
      return {
        ...session,
        providerSession: { ...session.providerSession, capabilities },
        events: Stream.fromQueue(events),
        startTurn: Effect.fn("TurnStartTest.startTurn")(function* (
          turn: ProviderAdapter.ProviderAdapterTurnInput,
        ) {
          yield* Queue.offer(events, {
            type: "provider_turn.updated",
            driver: session.driver,
            threadId: turn.threadId,
            providerTurn: {
              id: ProviderTurnId.make(`provider-turn:${turn.attemptId}`),
              providerThreadId: turn.providerThread.id,
              nodeId: turn.rootNodeId,
              runAttemptId: turn.attemptId,
              nativeTurnRef: {
                driver: session.driver,
                nativeId: `native:${turn.attemptId}`,
                strength: "strong",
              },
              ordinal: turn.providerTurnOrdinal,
              status: "running",
              startedAt: yield* DateTime.now,
              completedAt: null,
            },
          });
          yield* Queue.offer(turns, { turn, events });
        }),
      };
    }),
  };
  const takeRunningTurn = Effect.gen(function* () {
    const started = yield* Queue.take(turns);
    const sink = yield* EventSink.EventSinkV2;
    yield* sink
      .stream({ threadId: started.turn.threadId, eventType: "provider-turn.updated" })
      .pipe(
        Stream.filter(
          ({ event }) =>
            event.type === "provider-turn.updated" &&
            event.payload.runAttemptId === started.turn.attemptId &&
            event.payload.status === "running",
        ),
        Stream.take(1),
        Stream.runDrain,
      );
    return started;
  });
  return { adapter, takeRunningTurn };
});

// Keep repository detection, branch selection and worktree creation on the real Git path.
export const layerRealGit = GitWorkflow.layer.pipe(
  Layer.provide(GitManager.layer),
  Layer.provide(
    Layer.mergeAll(
      Layer.mock(SourceControlProviderRegistry.SourceControlProviderRegistry)({
        resolveLink: () => Effect.undefined,
        resolve: ({ cwd }) =>
          Effect.fail(
            new SourceControlProviderError({
              provider: SourceControlProviderKind.make("unknown"),
              operation: "resolve",
              cwd,
              detail: "No source control provider in tests",
            }),
          ),
      }),
      Layer.mock(TextGeneration.TextGeneration)({}),
      Layer.mock(ProviderRegistry.ProviderRegistry)({}),
      Layer.mock(ProjectSetupScriptRunner.ProjectSetupScriptRunner)({}),
      Layer.mock(ProjectionStore.ProjectionStoreV2)({}),
      Layer.mock(ProjectStore.ProjectStoreV2)({}),
      Layer.mock(PullRequestService.PullRequestService)({
        pollsChecks: () => false,
      }),
      ServerSettings.layerTest(),
    ),
  ),
  Layer.provide(VcsDriverRegistry.layer.pipe(Layer.provide(VcsProjectConfig.layer))),
  Layer.provideMerge(GitVcsDriver.layer),
  Layer.provide(ServerSettings.layerTest()),
  Layer.provideMerge(VcsProcess.layer),
  Layer.provideMerge(ServerConfig.layerTest(process.cwd(), { prefix: "t3-recreate-" })),
  Layer.provideMerge(Layer.mergeAll(NodeServices.layer, NodeCrypto.layer)),
);
