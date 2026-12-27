import * as NodeCrypto from "@effect/platform-node/NodeCrypto";
import * as NodeServices from "@effect/platform-node/NodeServices";
import { assert, it } from "@effect/vitest";
import { AuthOrchestrationOperateScope, AuthOrchestrationReadScope } from "@t3tools/contracts/auth";
import { ThreadId } from "@t3tools/contracts/baseSchemas";
import * as NetService from "@t3tools/shared/Net";
import * as ConfigProvider from "effect/ConfigProvider";
import * as DateTime from "effect/DateTime";
import * as Effect from "effect/Effect";
import * as FileSystem from "effect/FileSystem";
import * as Layer from "effect/Layer";
import * as Option from "effect/Option";
import * as Path from "effect/Path";
import * as Command from "effect/cli/Command";

import * as EnvironmentAuth from "../auth/EnvironmentAuth.ts";
import {
  makePersistedServerRuntimeState,
  persistServerRuntimeState,
} from "../serverRuntimeState.ts";
import { threadCommand, ThreadToolSessionConnector } from "./thread.ts";

const threadId = ThreadId.make("thread-1");

it.effect("list and show sign in read-only, so a killed CLI leaves no write credential", () =>
  Effect.gen(function* () {
    const fs = yield* FileSystem.FileSystem;
    const path = yield* Path.Path;
    const baseDir = yield* fs.makeTempDirectoryScoped({ prefix: "t3-thread-read-access-" });
    yield* persistServerRuntimeState({
      path: path.join(baseDir, "userdata", "server-runtime.json"),
      state: yield* makePersistedServerRuntimeState({
        config: { host: "127.0.0.1", devUrl: undefined },
        port: 3_773,
      }),
    });
    const issued: Array<{ readonly scopes: ReadonlyArray<string>; readonly minutes: number }> = [];
    // The command connects with the session it just issued, so its record is live here.
    const connect = () =>
      Effect.gen(function* () {
        const auth = yield* Effect.serviceOption(EnvironmentAuth.EnvironmentAuth);
        if (Option.isSome(auth)) {
          for (const session of yield* auth.value.listSessions().pipe(Effect.orDie)) {
            if (session.client.label !== "t3 thread cli") continue;
            issued.push({
              scopes: session.scopes,
              minutes:
                (DateTime.toEpochMillis(session.expiresAt) -
                  DateTime.toEpochMillis(session.issuedAt)) /
                60_000,
            });
          }
        }
        return yield* Effect.die("only the issued session matters here");
      });

    for (const args of [["list"], ["show", threadId]]) {
      yield* Command.runWith(threadCommand, { version: "0.0.0" })([
        ...args,
        "--base-dir",
        baseDir,
      ]).pipe(Effect.provideService(ThreadToolSessionConnector, connect), Effect.exit);
    }

    assert.strictEqual(issued.length, 2);
    for (const session of issued) {
      assert.include(session.scopes, AuthOrchestrationReadScope);
      assert.notInclude(session.scopes, AuthOrchestrationOperateScope);
      assert.strictEqual(session.minutes, 10);
    }
  }).pipe(
    Effect.scoped,
    Effect.provide(
      Layer.mergeAll(
        NodeServices.layer,
        NodeCrypto.layer,
        NetService.layer,
        ConfigProvider.layer(ConfigProvider.fromEnv({ env: { T3CODE_PORT: "3773" } })),
      ),
    ),
  ),
);
