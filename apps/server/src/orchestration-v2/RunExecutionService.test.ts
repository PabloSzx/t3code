import { assert, it } from "@effect/vitest";
import { EventId } from "@t3tools/contracts/baseSchemas";
import * as ProviderAdapter from "@t3tools/provider-core/server/ProviderAdapter";
import * as DateTime from "effect/DateTime";
import * as Effect from "effect/Effect";
import * as Queue from "effect/Queue";
import * as Stream from "effect/Stream";

import * as EffectWorker from "./EffectWorker.ts";
import * as EventSink from "./EventSink.ts";
import * as Orchestrator from "./Orchestrator.ts";
import * as ProviderAdapterRegistry from "./ProviderAdapterRegistry.ts";
import { dispatchFirstTurn, makeRunningProvider } from "./ProviderTurnStartService.testkit.ts";
import * as ProviderReplayHarness from "../../testkit/ProviderReplayHarness.ts";

it.effect.each([
  { moved: false, attached: false, failure: "exit", status: "failed" },
  { moved: true, attached: true, failure: "exit", status: "failed" },
  { moved: true, attached: false, failure: "exit", status: "interrupted" },
  { moved: true, attached: false, failure: "protocol", status: "failed" },
] as const)(
  "settles a provider $failure as $status when moved=$moved and attached=$attached",
  ({ moved, attached, failure, status }) =>
    Effect.gen(function* () {
      const { adapter, takeRunningTurn } = yield* makeRunningProvider();
      yield* Effect.gen(function* () {
        const orchestrator = yield* Orchestrator.OrchestratorV2;
        const sink = yield* EventSink.EventSinkV2;
        const threadId = yield* dispatchFirstTurn();
        yield* (yield* EffectWorker.OrchestrationEffectWorkerV2).drain();
        const { events } = yield* takeRunningTurn;
        const { thread, providerSessions } = yield* orchestrator.getThreadProjection(threadId);
        const session = providerSessions[0]!;
        const occurredAt = yield* DateTime.now;
        // The old process can exit between committing the move and detaching the session.
        if (moved)
          yield* sink.write({
            events: [
              {
                id: EventId.make("workspace-moved"),
                type: "thread.metadata-updated",
                threadId,
                occurredAt,
                payload: {
                  ...thread,
                  worktreePath: "/story/worktrees/moved",
                  updatedAt: occurredAt,
                },
              },
            ],
          });
        if (!attached)
          yield* sink.write({
            events: [
              {
                id: EventId.make("session-detached"),
                type: "provider-session.detached",
                threadId,
                driver: adapter.driver,
                providerInstanceId: adapter.instanceId,
                occurredAt,
                payload: {
                  providerSessionId: session.id,
                  detachedAt: occurredAt,
                  reason: "Workspace changed.",
                },
              },
            ],
          });
        const afterSequence = yield* sink.latestSequence();
        yield* Queue.fail(
          events,
          failure === "exit"
            ? new ProviderAdapter.ProviderAdapterEventStreamError({
                driver: adapter.driver,
                providerSessionId: session.id,
                cause: "provider process exited",
              })
            : new ProviderAdapter.ProviderAdapterProtocolError({
                driver: adapter.driver,
                detail: "invalid response",
              }),
        );
        yield* sink
          .stream({ threadId, afterSequence, eventType: "run.updated" })
          .pipe(Stream.take(1), Stream.runDrain);
        const { runs, turnItems } = yield* orchestrator.getThreadProjection(threadId);
        assert.equal(runs[0]?.status, status);
        const results = turnItems.filter(
          (item) => item.type === "error" || item.type === "run_interrupt_result",
        );
        assert.deepEqual(
          results.map((item) => item.type),
          status === "failed" ? ["error"] : ["run_interrupt_result"],
        );
        if (failure === "exit" && status === "failed") {
          const error = results.find((item) => item.type === "error");
          assert.include(error?.failure.message ?? "", "provider event stream closed unexpectedly");
        }
      }).pipe(
        Effect.provide(
          ProviderReplayHarness.layerWithRegistry(
            { name: "workspace-stream-termination" },
            ProviderAdapterRegistry.layerSingle(adapter),
            { runEffectWorker: false },
          ),
        ),
      );
    }),
);
