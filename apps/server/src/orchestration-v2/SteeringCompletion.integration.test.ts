import * as NodeCrypto from "@effect/platform-node/NodeCrypto";
import * as NodeServices from "@effect/platform-node/NodeServices";
import { assert, it } from "@effect/vitest";
import {
  CommandId,
  EventId,
  MessageId,
  type RunId,
  type ThreadId,
} from "@t3tools/contracts/baseSchemas";
import * as DateTime from "effect/DateTime";
import * as Effect from "effect/Effect";
import * as FileSystem from "effect/FileSystem";
import * as Layer from "effect/Layer";
import * as Path from "effect/Path";
import * as SqlClient from "effect/sql/SqlClient";
import * as TestClock from "effect/testing/TestClock";

import * as Sqlite from "../persistence/Sqlite.ts";
import * as EffectWorker from "./EffectWorker.ts";
import * as EventSink from "./EventSink.ts";
import * as Orchestrator from "./Orchestrator.ts";
import * as ProviderAdapterRegistry from "./ProviderAdapterRegistry.ts";
import { dispatchFirstTurn, makeRunningProvider } from "./ProviderTurnStartService.testkit.ts";
import * as ProviderReplayHarness from "../../testkit/ProviderReplayHarness.ts";

const platform = Layer.mergeAll(NodeServices.layer, NodeCrypto.layer);

const steer = Effect.fn("SteeringRestart.steer")(function* (input: {
  threadId: ThreadId;
  runId: RunId;
  id: string;
  text: string;
}) {
  yield* (yield* Orchestrator.OrchestratorV2).dispatch({
    type: "message.dispatch",
    commandId: CommandId.make(input.id),
    threadId: input.threadId,
    messageId: MessageId.make(input.id),
    text: input.text,
    attachments: [],
    dispatchMode: { type: "steer_active", targetRunId: input.runId },
    createdBy: "user",
    creationSource: "web",
  });
  yield* (yield* EffectWorker.OrchestrationEffectWorkerV2).drain();
});

it.effect(
  "recovers saved steering across restarts without replaying legacy or foreign native inputs",
  () =>
    Effect.gen(function* () {
      const fs = yield* FileSystem.FileSystem;
      const path = yield* Path.Path;
      const directory = yield* fs.makeTempDirectoryScoped({ prefix: "t3-steering-restart-" });
      const snapshot = path.join(directory, "restart.sqlite");
      const repeated = path.join(directory, "restart-again.sqlite");
      const { adapter, takeRunningTurn } = yield* makeRunningProvider();
      const runtime = (file?: string) => {
        const databaseLayer =
          file === undefined
            ? Sqlite.layerMemory
            : Sqlite.layerFromPath(file).pipe(Layer.provide(platform));
        return Layer.fresh(
          Layer.merge(
            databaseLayer,
            ProviderReplayHarness.layerWithRegistry(
              { name: "durable-steering" },
              ProviderAdapterRegistry.layerSingle(adapter),
              {
                databaseLayer,
                runEffectWorker: false,
                recoverOnStartup: file !== undefined,
                continueThreadsAfterServerUpdate: true,
              },
            ),
          ),
        );
      };
      const first = yield* Effect.gen(function* () {
        const threadId = yield* dispatchFirstTurn();
        yield* (yield* EffectWorker.OrchestrationEffectWorkerV2).drain();
        const { turn } = yield* takeRunningTurn;
        const target = { threadId, runId: turn.runId };
        yield* steer({ ...target, id: "legacy-input", text: "the same question" });
        yield* steer({ ...target, id: "identified-a", text: "the same question" });
        yield* steer({ ...target, id: "identified-b", text: "the next question" });
        yield* steer({ ...target, id: "foreign-input", text: "another conversation" });
        yield* steer({ ...target, id: "native-command", text: "/custom-command" });
        const orchestrator = yield* Orchestrator.OrchestratorV2;
        const projection = yield* orchestrator.getThreadProjection(threadId);
        const inputs = projection.turnItems.filter((item) => item.type === "user_message");
        const nativeThreadId = turn.providerThread.nativeThreadRef?.nativeId;
        assert.isDefined(nativeThreadId);
        assert.deepEqual(inputs.find((item) => item.messageId === "identified-a")?.inputDelivery, {
          nativeThreadId,
        });
        assert.isUndefined(
          inputs.find((item) => item.messageId === "native-command")?.inputDelivery,
        );
        const sql = yield* SqlClient.SqlClient;
        const delivered = yield* sql<{
          status: string;
        }>`SELECT status FROM orchestration_v2_effect_outbox WHERE command_id = 'identified-a' AND effect_type = 'provider-turn.steer'`;
        assert.equal(delivered[0]?.status, "succeeded");
        const legacy = inputs.find((item) => item.messageId === "legacy-input")!;
        const foreign = inputs.find((item) => item.messageId === "foreign-input")!;
        const occurredAt = yield* DateTime.now;
        // Historical entries can lack tracking or belong to a different native conversation.
        yield* (yield* EventSink.EventSinkV2).write({
          events: [
            {
              ...target,
              id: EventId.make("legacy-delivery-scope"),
              type: "turn-item.updated",
              occurredAt,
              payload: { ...legacy, inputDelivery: undefined },
            },
            {
              ...target,
              id: EventId.make("foreign-delivery-scope"),
              type: "turn-item.updated",
              occurredAt,
              payload: { ...foreign, inputDelivery: { nativeThreadId: "another-native-thread" } },
            },
          ],
        });
        // Capture committed input before scope shutdown can settle the running provider.
        yield* sql`VACUUM INTO ${snapshot}`;
        return target;
      }).pipe(Effect.provide(runtime()));

      yield* TestClock.adjust("1 second");
      const second = yield* Effect.gen(function* () {
        yield* (yield* EffectWorker.OrchestrationEffectWorkerV2).drain();
        const { turn } = yield* takeRunningTurn;
        assert.equal(turn.restartContinuationOfRunId, first.runId);
        assert.deepEqual(
          turn.recoveredMessages?.map((message) => [message.messageId, message.text]),
          [
            ["identified-a", "the same question"],
            ["identified-b", "the next question"],
          ],
        );
        assert.include(turn.message.text, "Continue where you left off.");
        yield* steer({
          threadId: turn.threadId,
          runId: turn.runId,
          id: "identified-c",
          text: "one more question",
        });
        const sql = yield* SqlClient.SqlClient;
        yield* sql`VACUUM INTO ${repeated}`;
        return turn.runId;
      }).pipe(Effect.provide(runtime(snapshot)));

      // Reconciliation command identities include the restart timestamp.
      yield* TestClock.adjust("1 second");
      yield* Effect.gen(function* () {
        yield* (yield* EffectWorker.OrchestrationEffectWorkerV2).drain();
        const { turn } = yield* takeRunningTurn;
        assert.equal(turn.restartContinuationOfRunId, second);
        assert.deepEqual(
          turn.recoveredMessages?.map((message) => message.messageId),
          ["identified-a", "identified-b", "identified-c"],
        );
        const projection = yield* (yield* Orchestrator.OrchestratorV2).getThreadProjection(
          first.threadId,
        );
        assert.lengthOf(
          projection.runs.filter((run) => run.restartContinuationOfRunId !== undefined),
          2,
        );
      }).pipe(Effect.provide(runtime(repeated)));
    }).pipe(Effect.scoped, Effect.provide(platform)),
);
