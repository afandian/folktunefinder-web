import * as path from "jsr:@std/path";
import { parseArgs } from "jsr:@std/cli/parse-args";
import { PagedIndexReader } from "../index.ts";

import { createCanvas } from "https://deno.land/x/canvas/mod.ts";
import { PagedIndexReaderFileDriver } from "../diskStorageDriver.ts";

function getConfig() {
  const args = parseArgs(Deno.args);
  if (!args.dbPath) {
    console.error("Supply --dbPath arg");
    Deno.exit(2);
  }

  return args;
}

async function forIndex(dbPath: string, indexTypeName: string) {
  console.log("Viz for index", indexTypeName);

  const searchDriver = new PagedIndexReaderFileDriver(dbPath);
  const searcher = new PagedIndexReader(32768, searchDriver, indexTypeName);

  const PADDING = 10;
  const WIDTH = 1000;
  const HEIGHT = 1000n;
  const canvas = createCanvas(
    WIDTH + PADDING + PADDING,
    Number(HEIGHT) + PADDING + PADDING,
  );
  const ctx = canvas.getContext("2d");

  ctx.fillStyle = "rgb(100, 100, 100)";
  ctx.fillRect(
    0,
    0,
    WIDTH + PADDING + PADDING,
    Number(HEIGHT) + PADDING + PADDING,
  );

  ctx.fillStyle = "white";
  ctx.fillRect(
    PADDING,
    PADDING,
    WIDTH,
    Number(HEIGHT),
  );

  let maxTerm = 0n;
  let maxDocId = 0;
  for await (const [term, entries] of searcher.allEntries()) {
    if (term > maxTerm) {
      maxTerm = term;
    }
    if (!entries) continue;
    for (const [docId, _] of entries) {
      maxDocId = Math.max(maxDocId, docId);
    }
  }
  const scaleTerm = Number(HEIGHT) / Number(maxTerm);
  const scaleDocId = WIDTH / maxDocId;

  console.log("maxterm", maxTerm, "WIDTH", WIDTH, "scaleTerm", scaleTerm);
  console.log("maxDocId", maxDocId, "HEIGHT", HEIGHT, "scaleDocId", scaleDocId);

  const setTermLines = new Set<number>();
  for await (const [term, entries] of searcher.allEntries()) {
    const termY = PADDING + Math.floor(Number(term) * scaleTerm);

    // Only write each term stripe once, or the transparency will add up.
    if (!setTermLines.has(termY)) {
      setTermLines.add(termY);
      ctx.fillStyle = "rgba(0,0,255,0.1)";
      ctx.fillRect(
        PADDING,
        termY,
        WIDTH,
        1,
      );
    }

    ctx.fillStyle = "rgba(100,0,0,0.5)";

    if (!entries) continue;

    if (!term) continue;

    for (const [docId, _] of entries) {
      ctx.fillRect(
        PADDING + Math.floor(docId * scaleDocId),
        termY,
        2,
        2,
      );
    }
  }

  const dirPath = path.join(
    dbPath,
    "index",
    indexTypeName,
    "viz",
  );
  await Deno.mkdir(dirPath, { recursive: true });

  const filePath = path.join(dirPath, "terms.png");
  console.log("Write", filePath);
  await Deno.writeFile(filePath, canvas.toBuffer());
}

async function run() {
  const config = getConfig();

  await forIndex(config.dbPath, "melody");
  await forIndex(config.dbPath, "title");
  await forIndex(config.dbPath, "melodyIncipit");
}

await run();
