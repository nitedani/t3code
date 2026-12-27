import * as NodeCrypto from "@effect/platform-node/NodeCrypto";
import { assert, it } from "@effect/vitest";
import { EventId, NodeId, ProjectId, ThreadId } from "@t3tools/contracts/baseSchemas";
import { ProviderDriverKind, ProviderInstanceId } from "@t3tools/contracts/providerInstance";
import * as DateTime from "effect/DateTime";
import * as Effect from "effect/Effect";
import * as Layer from "effect/Layer";

import * as SqlitePersistence from "../persistence/Sqlite.ts";
import * as ProjectionStore from "./ProjectionStore.ts";

const layerTest = Layer.mergeAll(
  ProjectionStore.layer.pipe(
    Layer.provide(NodeCrypto.layerDigest),
    Layer.provideMerge(SqlitePersistence.layerMemory),
  ),
  SqlitePersistence.layerMemory,
);
const providerInstanceId = ProviderInstanceId.make("codex");
const modelSelection = { instanceId: providerInstanceId, model: "gpt-5.4" };
const driver = ProviderDriverKind.make("codex");

const delegatingThreadsWaitOnWorkingTasks = Effect.gen(function* () {
  const store = yield* ProjectionStore.ProjectionStoreV2;
  const now = yield* DateTime.now;
  const threadId = ThreadId.make("thread:delegating-owner");
  yield* store.apply({
    id: EventId.make("event:delegating-owner:thread-created"),
    type: "thread.created",
    threadId,
    occurredAt: now,
    payload: {
      createdBy: "user",
      creationSource: "web",
      id: threadId,
      projectId: ProjectId.make("project:delegating-owner"),
      title: "Delegating owner",
      providerInstanceId,
      modelSelection,
      runtimeMode: "full-access",
      interactionMode: "default",
      branch: null,
      worktreePath: null,
      activeProviderThreadId: null,
      lineage: { parentThreadId: null, relationshipToParent: null, rootThreadId: threadId },
      forkedFrom: null,
      createdAt: now,
      updatedAt: now,
      archivedAt: null,
      settledOverride: null,
      settledAt: null,
      lastVisitedAt: null,
      deletedAt: null,
    },
  });
  const id = NodeId.make("node:delegating-owner:task");
  const statuses = [
    "idle",
    "pending",
    "running",
    "waiting",
    "completed",
    "failed",
    "cancelled",
    "interrupted",
  ] as const;
  const task = (
    status: (typeof statuses)[number],
    {
      origin = "app_owned",
      child = true,
    }: { origin?: "app_owned" | "provider_native"; child?: boolean } = {},
  ) =>
    store.apply({
      id: EventId.make(`event:delegating-owner:${origin}:${child}:${status}`),
      type: "subagent.updated",
      threadId,
      nodeId: id,
      driver,
      providerInstanceId,
      occurredAt: now,
      payload: {
        id,
        threadId,
        runId: null,
        parentNodeId: NodeId.make("node:delegating-owner:parent"),
        origin,
        createdBy: "agent",
        driver,
        providerInstanceId,
        providerThreadId: null,
        childThreadId: child ? ThreadId.make("thread:delegating-owner:child") : null,
        nativeTaskRef: null,
        prompt: "Do the work",
        title: "Delegated task",
        model: null,
        status,
        result: null,
        startedAt: now,
        completedAt: null,
        updatedAt: now,
      },
    });
  const listed = store
    .listDelegatingThreadIds()
    .pipe(Effect.map((threadIds) => threadIds.includes(threadId)));
  const delegating: Array<string> = [];
  for (const status of statuses) {
    yield* task(status);
    if (yield* listed) delegating.push(status);
  }
  assert.deepEqual(delegating, ["pending", "running", "waiting"]);
  yield* task("running", { child: false });
  assert.isFalse(yield* listed);
  yield* task("running", { origin: "provider_native" });
  assert.isFalse(yield* listed);
});

it.layer(layerTest)("ProjectionStoreV2 thread retention", (it) => {
  it.effect(
    "SQL lists the threads waiting on an app-owned task whose child is at work",
    () => delegatingThreadsWaitOnWorkingTasks,
  );
});
