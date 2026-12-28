import * as fs from "node:fs/promises";
import * as path from "node:path";

import { docPathParts, TuneDoc } from "../../shared/src/index.ts";

export function getDocsPath(dbPath: string) {
  return path.join(dbPath, "docs");
}

/// Produce predictable path for the doc ID.
export function pathForId(docsPath: string, docId: string) {
  return path.join(docsPath, ...docPathParts(docId));
}

// Tidy up the Tune Document directory structure into a predictable shape.
// This is important when there's a database of 200,000 files.
export async function tidyDocCollection(docsPath: string) {
  async function scan(currPath: string) {
    for await (const dirEntry of await fs.opendir(currPath)) {
      const fullPath = path.join(currPath, dirEntry.name);

      if (dirEntry.isDirectory()) {
        await scan(fullPath);
      } else if (dirEntry.isFile()) {
        const docIdRe = dirEntry.name.match(/(\d+).json/);
        if (docIdRe == null || docIdRe.length != 2) {
          console.error(
            "Unexpected file format",
            dirEntry.name,
            ", Skipping.",
          );
          return null;
        }

        const docId = docIdRe[1];
        const expectedPath = pathForId(docsPath, docId);

        if (!pathForId) {
          console.error("Couldn't normalize path for", fullPath);
          return null;
        }
        if (expectedPath != fullPath) {
          console.log("Move", fullPath, "to", expectedPath);
          fs.rename(fullPath, expectedPath);
        }
      }
    }
  }

  await scan(docsPath);
}

export async function* iterateDocCollection(
  docsPath: string,
): AsyncGenerator<[string, TuneDoc], void, void> {
  async function* scan(
    basePath: string,
  ): AsyncGenerator<[string, TuneDoc], void, void> {
    for await (const dirEntry of await fs.opendir(basePath)) {
      const fullPath = path.join(basePath, dirEntry.name);
      if (dirEntry.isDirectory()) {
        yield* scan(fullPath);
      } else if (dirEntry.isFile()) {
        try {
          const json = await fs.readFile(fullPath, "utf8");
          const parsed = JSON.parse(json);

          const tuneDbObject: TuneDoc = TuneDoc.fromJsonObject(parsed);

          yield [fullPath, tuneDbObject];
        } catch (exception) {
          console.error("Error reading tune", path, exception);
        }
      }
    }
  }

  yield* scan(docsPath);
}

export async function saveDoc(docsPath: string, tuneDoc: TuneDoc) {
  await fs.writeFile(docsPath, JSON.stringify(tuneDoc.toJsonObject()));
}
