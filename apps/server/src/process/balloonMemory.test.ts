// oxlint-disable effecttsgo/node-builtin-import -- fake systemd binaries live in a temp dir.
import * as NodeFS from "node:fs";
import * as NodeOS from "node:os";
import * as NodePath from "node:path";

import * as NodeServices from "@effect/platform-node/NodeServices";
import { describe, expect, it } from "@effect/vitest";
import * as HostProcess from "@t3tools/shared/HostProcess";
import * as Effect from "effect/Effect";
import * as FileSystem from "effect/FileSystem";
import * as Layer from "effect/Layer";
import { ChildProcessSpawner } from "effect/process";

import * as ServerConfig from "../config.ts";
import * as ProcessRunner from "../processRunner.ts";
import { make } from "./agentScope.ts";
import {
  balloonShrinksMemTotal,
  parseAuxvPageSize,
  parseBalloonPages,
  readUnballoonedTotalMemory,
} from "./balloonMemory.ts";
import * as ProviderProcesses from "./providerProcesses.ts";

const GiB = 1024 ** 3;
const PAGE_SIZE = 4096;
const VIRTIO_BALLOON_DIR = "/sys/bus/virtio/drivers/virtio_balloon";

function makeAuxv(entries: ReadonlyArray<readonly [number, number]>): Uint8Array {
  const bytes = new Uint8Array(entries.length * 16);
  const view = new DataView(bytes.buffer);
  for (const [index, [key, value]] of entries.entries()) {
    view.setBigUint64(index * 16, BigInt(key), true);
    view.setBigUint64(index * 16 + 8, BigInt(value), true);
  }
  return bytes;
}

describe("balloonMemory", () => {
  it("parses nr_balloon_pages from /proc/vmstat", () => {
    expect(parseBalloonPages("")).toBe(0);
    expect(parseBalloonPages("nr_free_pages 12345\nnr_balloon_pages 1027840\n")).toBe(1027840);
    expect(parseBalloonPages("nr_balloon_pages 0\n")).toBe(0);
    expect(parseBalloonPages("extra_nr_balloon_pages 99\n")).toBe(0);
  });

  it("parses AT_PAGESZ from /proc/self/auxv and falls back to 4096", () => {
    expect(
      parseAuxvPageSize(
        makeAuxv([
          [6, 4096],
          [0, 0],
        ]),
      ),
    ).toBe(4096);
    expect(
      parseAuxvPageSize(
        makeAuxv([
          [3, 64],
          [6, 16384],
          [0, 0],
        ]),
      ),
    ).toBe(16384);
    expect(parseAuxvPageSize(new Uint8Array(0))).toBe(4096);
  });

  it.effect("skips balloon addition on non-virtio or deflate-on-oom guests", () =>
    Effect.gen(function* () {
      const baseFs = yield* FileSystem.FileSystem;
      let devices: Array<string> = [];
      let features = "";
      const fakeFs: FileSystem.FileSystem = {
        ...baseFs,
        readFileString: (path, encoding) =>
          path === "/proc/vmstat"
            ? Effect.succeed(`nr_balloon_pages ${(4 * GiB) / PAGE_SIZE}\n`)
            : path === `${VIRTIO_BALLOON_DIR}/virtio1/features`
              ? Effect.sync(() => features)
              : baseFs.readFileString(path, encoding),
        readDirectory: (path, options) =>
          path === VIRTIO_BALLOON_DIR
            ? Effect.sync(() => devices)
            : baseFs.readDirectory(path, options),
        readFile: (path) =>
          path === "/proc/self/auxv"
            ? Effect.succeed(
                makeAuxv([
                  [6, PAGE_SIZE],
                  [0, 0],
                ]),
              )
            : baseFs.readFile(path),
      };

      // VMware (vmw_balloon) has no virtio_balloon driver: MemTotal was not reduced.
      expect(yield* readUnballoonedTotalMemory(fakeFs, 16 * GiB)).toBe(16 * GiB);

      // virtio_balloon with VIRTIO_BALLOON_F_DEFLATE_ON_OOM (bit 2 = 1): MemTotal was not reduced.
      devices = ["virtio1"];
      features = "01100100";
      expect(balloonShrinksMemTotal(features)).toBe(false);
      expect(yield* readUnballoonedTotalMemory(fakeFs, 16 * GiB)).toBe(16 * GiB);

      // virtio_balloon without deflate-on-oom (bit 2 = 0): MemTotal shrank, so add balloon back.
      features = "01000100";
      expect(balloonShrinksMemTotal(features)).toBe(true);
      expect(yield* readUnballoonedTotalMemory(fakeFs, 16 * GiB)).toBe(20 * GiB);
    }).pipe(Effect.provide(NodeServices.layer)),
  );

  it.effect("applies unballooned VM RAM to app-t3code-agents.slice in AgentScope", () =>
    Effect.gen(function* () {
      const balloonBytes = 4 * GiB;
      let balloonPages = balloonBytes / PAGE_SIZE;
      const expectedTotal = NodeOS.totalmem() + balloonBytes;
      const expectedHigh = Math.max(expectedTotal - 6 * GiB, Math.floor(expectedTotal / 2));
      const expectedMax = Math.max(expectedTotal - 4 * GiB, Math.floor(expectedTotal * 0.75));

      const bin = NodeFS.mkdtempSync(NodePath.join(NodeOS.tmpdir(), "t3-balloon-scope-"));
      return yield* Effect.gen(function* () {
        for (const name of ["systemd-run", "systemctl", "agent", "sh"]) {
          NodeFS.writeFileSync(NodePath.join(bin, name), "", { mode: 0o755 });
        }
        const calls: Array<ReadonlyArray<string>> = [];
        const runner = ProcessRunner.ProcessRunner.of({
          run: ({ args }) =>
            Effect.sync(() => {
              calls.push(args);
              const [, verb] = args;
              return {
                stdout:
                  verb === "show"
                    ? "LoadState=not-found\nActiveState=inactive\nResult=success\n"
                    : "",
                stderr: "",
                code: ChildProcessSpawner.ExitCode(0),
                timedOut: false,
                stdoutTruncated: false,
                stderrTruncated: false,
                stdoutInvalidUtf8: false,
                stderrInvalidUtf8: false,
              };
            }),
        });
        const fileSystem = yield* FileSystem.FileSystem;
        const scope = yield* make.pipe(
          Effect.provideService(ProviderProcesses.ProviderProcesses, { hasOtherLiveOwner: false }),
          Effect.provideService(ProcessRunner.ProcessRunner, runner),
          Effect.provideService(HostProcess.Platform, "linux"),
          Effect.provideService(HostProcess.Environment, {
            PATH: bin,
            XDG_RUNTIME_DIR: "/run/user/1",
          }),
          Effect.provideService(FileSystem.FileSystem, {
            ...fileSystem,
            readFileString: (path, encoding) =>
              path === "/proc/meminfo"
                ? Effect.succeed("SwapTotal:      8388608 kB\n")
                : path === "/proc/vmstat"
                  ? Effect.sync(() => `nr_balloon_pages ${balloonPages}\n`)
                  : path === `${VIRTIO_BALLOON_DIR}/virtio1/features`
                    ? Effect.succeed("01000100")
                    : fileSystem.readFileString(path, encoding),
            readDirectory: (path, options) =>
              path === VIRTIO_BALLOON_DIR
                ? Effect.succeed(["virtio1"])
                : fileSystem.readDirectory(path, options),
            readFile: (path) =>
              path === "/proc/self/auxv"
                ? Effect.succeed(
                    makeAuxv([
                      [6, PAGE_SIZE],
                      [0, 0],
                    ]),
                  )
                : fileSystem.readFile(path),
          }),
        );

        const memoryLimits = () =>
          calls
            .filter(
              ([, verb, , slice]) => verb === "set-property" && slice === "app-t3code-agents.slice",
            )
            .map((args) => args.slice(4));

        const launch = scope.wrap({ command: "agent", args: [], name: "t", threadId: "a" });
        yield* launch;
        yield* launch;
        expect(memoryLimits()).toEqual([
          [`MemoryHigh=${expectedHigh}`, `MemoryMax=${expectedMax}`],
        ]);

        // Clearing balloon pages lowers the unballooned ceiling and updates the slice once.
        balloonPages = 0;
        const baseTotal = NodeOS.totalmem();
        const baseHigh = Math.max(baseTotal - 6 * GiB, Math.floor(baseTotal / 2));
        const baseMax = Math.max(baseTotal - 4 * GiB, Math.floor(baseTotal * 0.75));
        yield* launch;
        expect(memoryLimits()).toEqual([
          [`MemoryHigh=${expectedHigh}`, `MemoryMax=${expectedMax}`],
          [`MemoryHigh=${baseHigh}`, `MemoryMax=${baseMax}`],
        ]);
      }).pipe(
        Effect.ensuring(Effect.sync(() => NodeFS.rmSync(bin, { recursive: true, force: true }))),
      );
    }).pipe(
      Effect.scoped,
      Effect.provide(
        ServerConfig.layerTest(process.cwd(), { prefix: "t3-balloon-scope-" }).pipe(
          Layer.provideMerge(NodeServices.layer),
        ),
      ),
    ),
  );
});
