import * as fs from "node:fs";
import * as path from "node:path";
import * as readline from "node:readline";
import { parseArgs } from "node:util";

import { MusicInfo, TextInfo, TuneDoc } from "../../../shared/src/index.ts";
import { getDocsPath, pathForId, saveDoc } from "../fileTuneDocDb.ts";
function getConfig() {
  const { values: args } = parseArgs({
    options: {
      dbPath: { type: "string" },
      digestPath: { type: "string" },
    },
  });
  if (!args.dbPath) {
    console.error("Supply --dbPath arg");
    process.exit(2);
  }

  if (!args.digestPath) {
    console.error("Supply --digestPath arg");
    process.exit(2);
  }

  return { dbPath: args.dbPath, digestPath: args.digestPath };
}

async function run() {
  const config = getConfig();
  const docsPath = getDocsPath(config.dbPath);

  // One JSON object per line.
  const lines = readline.createInterface({
    input: fs.createReadStream(config.digestPath, "utf8"),
    crlfDelay: Infinity,
  });

  let count = 0;
  for await (const line of lines) {
    if (!line.trim()) {
      continue;
    }
    const data = JSON.parse(line);

    const docId: number = data.id;
    const abc: string = data.abc;

    const geometry: Array<[number, number]> = data.digest.geometry;
    const melodyPitches = geometry.map(([_, y]) => {
      return y;
    });
    const links: Array<[string, string]> = data.digest.links;
    const titles: Array<string> = data.digest.titles;
    const textIndex: Array<string> = data.digest["text-index"];
    const groupFeatures: Array<[string, string, boolean]> =
      data["group-features"];
    const text: Array<[string, string]> = data.digest.text;

    const tuneDoc = new TuneDoc(docId, links, abc);
    tuneDoc.derivedText = new TextInfo(titles, textIndex, text);
    tuneDoc.derivedMusic = new MusicInfo(melodyPitches, groupFeatures);

    const docPath = pathForId(docsPath, docId.toString());

    fs.mkdirSync(path.dirname(docPath), { recursive: true });

    saveDoc(docPath, tuneDoc);

    count += 1;
    if (count % 1000 == 0) {
      console.log("Written ", count, "...");
    }
  }
}

run();
