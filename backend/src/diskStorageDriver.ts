import * as fs from "node:fs/promises";
import * as path from "node:path";
import type { PagedIndexReaderDriver } from "./types.ts";

// Driver for storage and retrieval from local storage.

// A Node Buffer may be a view into a larger pooled ArrayBuffer, so copy the
// file's bytes into an ArrayBuffer of their own before reinterpreting them.
function toArrayBuffer(buffer: Uint8Array): ArrayBuffer {
  return new Uint8Array(buffer).buffer;
}

export class PagedIndexWriterFileDriver {
  private dbPath: string;

  constructor(
    dbPath: string,
  ) {
    this.dbPath = dbPath;
  }

  async writePage(
    indexTypeName: string,
    pageNumber: number,
    buffer: Uint8Array,
  ) {
    const dirPath = path.join(this.dbPath, "index", indexTypeName);
    await fs.mkdir(dirPath, { recursive: true });
    const filePath = path.join(dirPath, `page-${pageNumber}`);
    // console.log("Write ", filePath, "...");

    await fs.writeFile(filePath, buffer);
  }

  async writePageTable(indexTypeName: string, buffer: Uint8Array) {
    const dirPath = path.join(this.dbPath, "index", indexTypeName);
    await fs.mkdir(dirPath, { recursive: true });
    const filePath = path.join(dirPath, "page-table");
    console.log("Write ", filePath, "...");

    await fs.writeFile(filePath, buffer);
  }
}

export class PagedIndexReaderFileDriver implements PagedIndexReaderDriver {
  public totalRequests: number = 0;
  public totalBytes: number = 0;
  private dbPath: string;

  constructor(
    dbPath: string,
  ) {
    this.dbPath = dbPath;
  }

  getRequests() {
    return this.totalRequests;
  }
  getBytes() {
    return this.totalBytes;
  }

  async readPage(
    indexTypeName: string,
    pageNumber: number,
  ): Promise<Uint32Array> {
    const dirPath = path.join(this.dbPath, "index", indexTypeName);
    await fs.mkdir(dirPath, { recursive: true });
    const filePath = path.join(dirPath, `page-${pageNumber}`);

    const result = await fs.readFile(filePath);
    this.totalRequests += 1;

    this.totalBytes += result.length;

    return new Uint32Array(toArrayBuffer(result));
  }

  async readPageTable(indexTypeName: string): Promise<BigUint64Array> {
    const dirPath = path.join(this.dbPath, "index", indexTypeName);
    await fs.mkdir(dirPath, { recursive: true });
    const filePath = path.join(dirPath, "page-table");

    const result = await fs.readFile(filePath);

    this.totalRequests += 1;
    this.totalBytes += result.length;

    return new BigUint64Array(toArrayBuffer(result));
  }
}
