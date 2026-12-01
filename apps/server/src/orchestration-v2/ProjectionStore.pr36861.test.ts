import * as NodeCrypto from "@effect/platform-node/NodeCrypto";
import * as NodeServices from "@effect/platform-node/NodeServices";
import { assert, it } from "@effect/vitest";
import {
  EventId,
  MessageId,
  type ModelSelection,
  type OrchestrationV2DomainEvent,
  type OrchestrationV2ProviderThread,
  type OrchestrationV2ProviderTurn,
  type OrchestrationV2Subagent,
  type OrchestrationV2TurnItem,
  NodeId,
  ProjectId,
  ProviderDriverKind,
  ProviderInstanceId,
  ProviderThreadId,
  ProviderTurnId,
  RunAttemptId,
  RunId,
  ThreadId,
  TurnItemId,
} from "@t3tools/contracts";
import * as NodeSqliteClient from "@t3tools/shared/nodeSqliteClient";
import * as DateTime from "effect/DateTime";
import * as Effect from "effect/Effect";
import * as FileSystem from "effect/FileSystem";
import * as Layer from "effect/Layer";
import * as Path from "effect/Path";
import * as Tracer from "effect/Tracer";
import * as SqlClient from "effect/sql/SqlClient";

import * as SqlitePersistence from "../persistence/Sqlite.ts";
import * as ProjectionStore from "./ProjectionStore.ts";
import * as ProjectionUpsert from "./projectionUpsert.ts";

const layerTest = Layer.mergeAll(
  ProjectionStore.layer.pipe(
    Layer.provide(NodeCrypto.layerDigest),
    Layer.provideMerge(SqlitePersistence.layerMemory),
  ),
  SqlitePersistence.layerMemory,
);
const modelSelection = {
  instanceId: ProviderInstanceId.make("codex"),
  model: "gpt-5.4",
} satisfies ModelSelection;
const driver = ProviderDriverKind.make("codex");
const providerInstanceId = modelSelection.instanceId;

const traceSqlStatements = () => {
  const statements: Array<string> = [];
  const tracer = Tracer.make({
    span(options) {
      const span = new Tracer.NativeSpan(options);
      const end = span.end.bind(span);
      span.end = (endTime, exit) => {
        end(endTime, exit);
        const query = span.attributes.get("db.query.text");
        if (typeof query === "string") statements.push(query);
      };
      return span;
    },
  });
  return { statements, tracer };
};

const addRolledBackRecoveryCandidate = Effect.fn("addRolledBackRecoveryCandidate")(function* (
  suffix: string,
) {
  const projectionStore = yield* ProjectionStore.ProjectionStoreV2;
  const now = yield* DateTime.now;
  const threadId = ThreadId.make(`thread:${suffix}:rolled-back`);
  const runId = RunId.make(`run:${suffix}:rolled-back`);
  const rootNodeId = NodeId.make(`node:${suffix}:rolled-back`);
  const run = {
    id: runId,
    threadId,
    ordinal: 1,
    providerInstanceId,
    modelSelection,
    providerThreadId: null,
    userMessageId: MessageId.make(`message:${suffix}:rolled-back`),
    rootNodeId,
    activeAttemptId: null,
    status: "running" as const,
    requestedAt: now,
    startedAt: now,
    completedAt: null,
    checkpointId: null,
    contextHandoffId: null,
  };

  yield* projectionStore.apply({
    id: EventId.make(`event:${suffix}:thread-created`),
    type: "thread.created",
    threadId,
    occurredAt: now,
    payload: {
      createdBy: "user",
      creationSource: "web",
      id: threadId,
      projectId: ProjectId.make(`project:${suffix}`),
      title: "Rolled-back recovery candidate",
      providerInstanceId,
      modelSelection,
      runtimeMode: "full-access",
      interactionMode: "default",
      branch: null,
      worktreePath: null,
      activeProviderThreadId: null,
      lineage: {
        parentThreadId: null,
        relationshipToParent: null,
        rootThreadId: threadId,
      },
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
  yield* projectionStore.apply({
    id: EventId.make(`event:${suffix}:run-created`),
    type: "run.created",
    threadId,
    runId,
    nodeId: rootNodeId,
    driver,
    providerInstanceId,
    occurredAt: now,
    payload: run,
  });
  yield* projectionStore.apply({
    id: EventId.make(`event:${suffix}:item-running`),
    type: "turn-item.updated",
    threadId,
    runId,
    nodeId: rootNodeId,
    driver,
    occurredAt: now,
    payload: {
      id: TurnItemId.make(`item:${suffix}:rolled-back`),
      threadId,
      runId,
      nodeId: rootNodeId,
      providerThreadId: null,
      providerTurnId: null,
      nativeItemRef: null,
      parentItemId: null,
      ordinal: 1,
      status: "running",
      title: "abandoned command",
      startedAt: now,
      completedAt: null,
      updatedAt: now,
      type: "command_execution",
      input: "sleep 60",
    },
  });
  yield* projectionStore.apply({
    id: EventId.make(`event:${suffix}:run-rolled-back`),
    type: "run.updated",
    threadId,
    runId,
    nodeId: rootNodeId,
    driver,
    occurredAt: now,
    payload: { ...run, status: "rolled_back", completedAt: now },
  });

  return threadId;
});

const streamedProjectionCases = Effect.fn("streamedProjectionCases")(function* (suffix: string) {
  const threadId = yield* addRolledBackRecoveryCandidate(suffix);
  const now = yield* DateTime.now;
  const later = DateTime.add(now, { seconds: 1 });
  const runId = RunId.make(`run:${suffix}:rolled-back`);
  const rootNodeId = NodeId.make(`node:${suffix}:rolled-back`);
  const nodeId = NodeId.make(`node:${suffix}:assistant`);
  const providerThreadId = ProviderThreadId.make(`provider-thread:${suffix}`);
  const providerTurnId = ProviderTurnId.make(`provider-turn:${suffix}`);
  type EventOf<Payload> = (
    payload: Payload,
  ) => Pick<OrchestrationV2DomainEvent, "type" | "payload">;
  const event = <Payload>(
    toEvent: EventOf<Payload>,
    step: string,
    occurredAt: DateTime.Utc,
    payload: Payload,
  ) => {
    const { type } = toEvent(payload);
    return {
      ...toEvent(payload),
      id: EventId.make(`event:${suffix}:${type}:${step}`),
      threadId,
      runId,
      nodeId,
      driver,
      occurredAt,
    } as OrchestrationV2DomainEvent;
  };
  // Each projection is created, then updated only in columns no index reads.
  const steps = <Payload>(toEvent: EventOf<Payload>, create: Payload, stable: Payload) => ({
    create: event(toEvent, "create", now, create),
    stable: event(toEvent, "stable", later, stable),
  });

  const item = {
    id: TurnItemId.make(`item:${suffix}`),
    threadId,
    runId,
    nodeId,
    providerThreadId: null,
    providerTurnId,
    nativeItemRef: null,
    parentItemId: null,
    ordinal: 7,
    status: "running",
    title: "Run tests",
    startedAt: now,
    completedAt: null,
    updatedAt: now,
    type: "command_execution",
    input: "vp test",
  } satisfies OrchestrationV2TurnItem;
  const providerTurn = {
    id: providerTurnId,
    providerThreadId,
    nodeId,
    runAttemptId: RunAttemptId.make(`attempt:${suffix}`),
    nativeTurnRef: null,
    ordinal: 1,
    status: "running",
    startedAt: now,
    completedAt: null,
  } satisfies OrchestrationV2ProviderTurn;
  const subagent = {
    id: NodeId.make(`node:${suffix}:subagent`),
    threadId,
    runId,
    parentNodeId: rootNodeId,
    origin: "provider_native",
    createdBy: "agent",
    driver,
    providerInstanceId,
    providerThreadId: null,
    childThreadId: null,
    nativeTaskRef: null,
    prompt: "Do the work",
    title: "Worker",
    model: null,
    status: "running",
    result: null,
    startedAt: now,
    completedAt: null,
    updatedAt: now,
  } satisfies OrchestrationV2Subagent;
  const providerThread = {
    id: providerThreadId,
    appThreadId: threadId,
    driver,
    providerInstanceId,
    providerSessionId: null,
    ownerNodeId: null,
    nativeThreadRef: null,
    nativeConversationHeadRef: null,
    lastRunOrdinal: null,
    handoffIds: [],
    forkedFrom: null,
    status: "active",
    firstRunOrdinal: 1,
    createdAt: now,
    updatedAt: now,
  } satisfies OrchestrationV2ProviderThread;

  const itemStable = {
    ...item,
    providerThreadId,
    parentItemId: TurnItemId.make(`item:${suffix}:parent`),
    output: "1 passed",
    updatedAt: later,
  } satisfies OrchestrationV2TurnItem;
  const providerTurnStable = {
    ...providerTurn,
    status: "completed",
    completedAt: later,
  } satisfies OrchestrationV2ProviderTurn;
  const subagentStable = {
    ...subagent,
    progress: "Reading files",
    completedAt: later,
    updatedAt: later,
  } satisfies OrchestrationV2Subagent;
  const providerThreadStable = { ...providerThread, lastRunOrdinal: 2, updatedAt: later };

  return [
    steps(
      (payload: OrchestrationV2TurnItem) => ({ type: "turn-item.updated", payload }),
      item,
      itemStable,
    ),
    steps(
      (payload: OrchestrationV2Subagent) => ({ type: "subagent.updated", payload }),
      subagent,
      subagentStable,
    ),
    steps(
      (payload: OrchestrationV2ProviderThread) => ({ type: "provider-thread.updated", payload }),
      providerThread,
      providerThreadStable,
    ),
    steps(
      (payload: OrchestrationV2ProviderTurn) => ({ type: "provider-turn.updated", payload }),
      providerTurn,
      providerTurnStable,
    ),
  ];
});

it.effect("a guarded projection upsert leaves the rows the full upsert leaves", () =>
  Effect.gen(function* () {
    let seed = 1;
    const random = (count: number) => {
      seed = (seed * 48271) % 2147483647;
      return seed % count;
    };
    const texts = ["running", "completed", "failed", "waiting", "user", "error", "subagent"];
    const payloads = [
      "{}",
      '{"completionDelivery":{"state":"pending"}}',
      '{"nativeTurnRef":{"driver":"codex","nativeId":"native"}}',
    ];
    const tables = Object.values(ProjectionUpsert.projectionTables);
    // Each step edits a few columns of a key's last row, so updates both keep and move the guarded columns.
    const sequences = tables.map((table) => {
      const last = new Map<number, Record<string, string | number | null>>();
      return Array.from({ length: 300 }, () => {
        const key = random(3);
        const row = { ...last.get(key), [table.key]: `key-${key}` };
        for (const column of table.columns) {
          if (column !== table.key && (!(column in row) || random(table.columns.length) < 2)) {
            row[column] =
              column === "payload_json"
                ? payloads[random(payloads.length)]!
                : random(4) === 0
                  ? random(3)
                  : random(5) === 0
                    ? null
                    : texts[random(texts.length)]!;
          }
        }
        last.set(key, row);
        return row;
      });
    });
    type Table = (typeof tables)[number];
    const replay = (fullUpsertOnly: boolean) =>
      Effect.gen(function* () {
        const sql = yield* SqlClient.SqlClient;
        const write = (table: Table, row: Record<string, string | number | null>) =>
          fullUpsertOnly
            ? sql.unsafe(
                table.fullUpsert,
                table.columns.map((column) => row[column] ?? null),
              )
            : ProjectionUpsert.upsertProjectionRow<string>(sql, table, row);
        const states: Array<unknown> = [];
        for (const [index, table] of tables.entries()) {
          for (const row of sequences[index]!) {
            const written = yield* Effect.exit(write(table, row));
            states.push(
              written._tag,
              yield* sql.unsafe(`SELECT rowid, * FROM ${table.name} ORDER BY ${table.key}`),
            );
          }
        }
        return states;
      }).pipe(Effect.provide(SqlitePersistence.layerMemory));

    const { statements, tracer } = traceSqlStatements();
    const guarded = yield* replay(false).pipe(Effect.withTracer(tracer));
    const full = yield* replay(true);
    assert.deepStrictEqual(guarded, full);
    for (const table of tables) {
      const guardedCount = statements.filter(
        (statement) => statement === table.guardedUpsert,
      ).length;
      const fallbackCount = statements.filter((statement) => statement === table.fullUpsert).length;
      assert.isAbove(guardedCount - fallbackCount, 0, table.name);
      assert.isAbove(fallbackCount, 0, table.name);
    }
  }),
);

it.effect("streamed projection updates write only the pages whose contents change", () =>
  Effect.gen(function* () {
    const fs = yield* FileSystem.FileSystem;
    const path = yield* Path.Path;
    const directory = yield* fs.makeTempDirectoryScoped({ prefix: "t3-projection-pages-" });
    const filename = path.join(directory, "state.sqlite");
    // The persistence layer's checkpoint worker runs a checkpoint once the WAL holds 1000 frames,
    // which a fresh database's migrations reach, and `wal_checkpoint(TRUNCATE)` beside it is busy.
    // So the database is migrated first and measured on a connection without that worker.
    yield* Layer.build(SqlitePersistence.layerFromPath(filename)).pipe(Effect.scoped);
    const persistence = NodeSqliteClient.layer({ filename });
    const pages = yield* Effect.gen(function* () {
      const store = yield* ProjectionStore.ProjectionStoreV2;
      const sql = yield* SqlClient.SqlClient;
      const walPages = Effect.fn("walPages")(function* (event: OrchestrationV2DomainEvent) {
        yield* sql`PRAGMA wal_checkpoint(TRUNCATE)`;
        yield* sql.withTransaction(store.apply(event));
        const [wal] = yield* sql<{ readonly log: number }>`PRAGMA wal_checkpoint(NOOP)`;
        return wal?.log;
      });
      const pages: Record<string, unknown> = {};
      for (const projection of yield* streamedProjectionCases("wal-pages")) {
        yield* store.apply(projection.create);
        pages[projection.stable.type] = yield* walPages(projection.stable);
      }
      return pages;
    }).pipe(
      Effect.provide(
        ProjectionStore.layer.pipe(
          Layer.provide(NodeCrypto.layerDigest),
          Layer.provideMerge(persistence),
        ),
      ),
    );
    // One page for the projection row, and three for the thread's activity time: its row and its
    // entries in two indexes.
    assert.deepStrictEqual(pages, {
      "turn-item.updated": 4,
      "subagent.updated": 4,
      "provider-thread.updated": 4,
      "provider-turn.updated": 4,
    });
  }).pipe(Effect.scoped, Effect.provide(NodeServices.layer)),
);

it.layer(layerTest)("ProjectionStoreV2", (it) => {
  it.effect("projection upserts guard every column an index reads", () =>
    Effect.gen(function* () {
      const sql = yield* SqlClient.SqlClient;
      // Assigned although indexed: almost every write changes them, so their entries move anyway.
      const changingOnEveryWrite = new Set(["updated_at", "payload_json"]);
      for (const table of Object.values(ProjectionUpsert.projectionTables)) {
        const schema = yield* sql<{ readonly type: string; readonly sql: string | null }>`
          SELECT type, sql FROM sqlite_master
          WHERE tbl_name = ${table.name} AND type IN ('index', 'trigger')
        `;
        const read = new Set(
          schema
            .filter((entry) => entry.type === "index")
            .flatMap((index) => (index.sql ?? "").replaceAll(/'[^']*'/g, "").match(/\w+/g) ?? [])
            .filter((word) => (table.columns as ReadonlyArray<string>).includes(word)),
        );
        const expected = table.columns.filter(
          (column) => read.has(column) && column !== table.key && !changingOnEveryWrite.has(column),
        );
        assert.deepStrictEqual([...table.guarded].toSorted(), expected.toSorted(), table.name);
        // The guarded upsert skips a column only while it keeps its value, so an `UPDATE OF` trigger
        // must watch guarded columns and act only when one of them changes.
        for (const trigger of schema.filter((entry) => entry.type === "trigger")) {
          const watched = /UPDATE\s+OF\s+([\w\s,]+?)\s+ON\b/i.exec(trigger.sql ?? "")?.[1];
          for (const column of watched?.split(",").map((name) => name.trim()) ?? []) {
            assert.include(table.guarded as ReadonlyArray<string>, column, table.name);
            assert.include(trigger.sql ?? "", `old.${column} IS NOT new.${column}`, table.name);
          }
        }
      }
    }),
  );
});
