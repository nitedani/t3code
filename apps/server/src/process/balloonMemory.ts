import * as Effect from "effect/Effect";
import type * as FileSystem from "effect/FileSystem";

const DEFAULT_PAGE_SIZE = 4096;
const VIRTIO_BALLOON_DIR = "/sys/bus/virtio/drivers/virtio_balloon";

export function parseBalloonPages(vmstat: string): number {
  const match = /^nr_balloon_pages\s+(\d+)$/m.exec(vmstat);
  const pages = match === null ? 0 : Number(match[1]);
  return Number.isSafeInteger(pages) && pages > 0 ? pages : 0;
}

export function parseAuxvPageSize(auxv: Uint8Array): number {
  const view = new DataView(auxv.buffer, auxv.byteOffset, auxv.byteLength);
  for (let offset = 0; offset + 16 <= view.byteLength; offset += 16) {
    const key = Number(view.getBigUint64(offset, true));
    const value = Number(view.getBigUint64(offset + 8, true));
    if (key === 0) break;
    // AT_PAGESZ = 6
    if (key === 6 && value >= DEFAULT_PAGE_SIZE && (value & (value - 1)) === 0) return value;
  }
  return DEFAULT_PAGE_SIZE;
}

// VIRTIO_BALLOON_F_DEFLATE_ON_OOM (bit 2): Linux lowers MemTotal only when this bit is 0.
export function balloonShrinksMemTotal(features: string): boolean {
  return features.length > 2 && features[2] === "0";
}

/** Adds back virtio_balloon pages that Linux subtracted from MemTotal (kernel 6.15+). */
export const readUnballoonedTotalMemory = Effect.fn("balloonMemory.readUnballoonedTotalMemory")(
  function* (fileSystem: FileSystem.FileSystem, totalBytes: number) {
    const pages = parseBalloonPages(
      yield* fileSystem.readFileString("/proc/vmstat").pipe(Effect.orElseSucceed(() => "")),
    );
    if (pages === 0) return totalBytes;
    const entries = yield* fileSystem
      .readDirectory(VIRTIO_BALLOON_DIR)
      .pipe(Effect.orElseSucceed((): Array<string> => []));
    const device = entries.find((entry) => /^virtio\d+$/.test(entry));
    if (device === undefined) return totalBytes;
    const features = yield* fileSystem
      .readFileString(`${VIRTIO_BALLOON_DIR}/${device}/features`)
      .pipe(Effect.orElseSucceed(() => ""));
    if (!balloonShrinksMemTotal(features)) return totalBytes;
    const pageSize = yield* fileSystem.readFile("/proc/self/auxv").pipe(
      Effect.map(parseAuxvPageSize),
      Effect.orElseSucceed(() => DEFAULT_PAGE_SIZE),
    );
    return totalBytes + pages * pageSize;
  },
);
