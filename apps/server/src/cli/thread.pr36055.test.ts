import * as NodeCrypto from "@effect/platform-node/NodeCrypto";
import * as NodeServices from "@effect/platform-node/NodeServices";
import { assert, it } from "@effect/vitest";
import { AuthSessionId, ThreadId } from "@t3tools/contracts";
import * as NetService from "@t3tools/shared/Net";
import * as ConfigProvider from "effect/ConfigProvider";
import * as DateTime from "effect/DateTime";
import * as Duration from "effect/Duration";
import * as Effect from "effect/Effect";
import * as FileSystem from "effect/FileSystem";
import * as Layer from "effect/Layer";
import * as Path from "effect/Path";
import { Command } from "effect/cli";
import { vi } from "vite-plus/test";

import * as McpBridge from "../mcp/AcpMcpStdioBridge.ts";
import {
  makePersistedServerRuntimeState,
  persistServerRuntimeState,
} from "../serverRuntimeState.ts";
import { threadCommand } from "./thread.ts";

const authMock = vi.hoisted(() => ({
  issuedAccess: [] as Array<string>,
  issuedTtlMinutes: [] as Array<number | undefined>,
}));

vi.mock("../auth/EnvironmentAuth.ts", async (importOriginal) => {
  const actual = await importOriginal<typeof import("../auth/EnvironmentAuth.ts")>();
  return {
    ...actual,
    layerRuntime: Layer.mock(actual.EnvironmentAuth)({
      issueMcpClientSession: (input) => {
        authMock.issuedAccess.push(input.access);
        authMock.issuedTtlMinutes.push(input.ttl && Duration.toMinutes(input.ttl));
        return Effect.map(DateTime.now, (expiresAt) => ({
          sessionId: AuthSessionId.make("test-session"),
          token: "synthetic-token",
          expiresAt,
        }));
      },
      revokeSession: () => Effect.succeed(true),
    }),
  };
});

const threadId = ThreadId.make("thread-1");

it.effect("list and show sign in read-only, so a killed CLI leaves no write credential", () =>
  Effect.gen(function* () {
    authMock.issuedAccess.length = 0;
    authMock.issuedTtlMinutes.length = 0;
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
    using _session = vi
      .spyOn(McpBridge, "mcpToolSession")
      .mockReturnValue(Effect.die("only the issued session matters here"));

    for (const args of [["list"], ["show", threadId]]) {
      yield* Command.runWith(threadCommand, { version: "0.0.0" })([
        ...args,
        "--base-dir",
        baseDir,
      ]).pipe(Effect.exit);
    }

    assert.deepStrictEqual(authMock.issuedAccess, ["read-only", "read-only"]);
    assert.deepStrictEqual(authMock.issuedTtlMinutes, [10, 10]);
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
