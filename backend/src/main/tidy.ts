import {
  getDocsPath,
  iterateDocCollection,
  saveDoc,
  tidyDocCollection,
} from "../fileTuneDocDb.ts";
import { parseArgs } from "node:util";

function getConfig() {
  const { values: args } = parseArgs({
    options: { dbPath: { type: "string" } },
  });
  if (!args.dbPath) {
    console.error("Supply --dbPath arg");
    process.exit(2);
  }

  return { dbPath: args.dbPath };
}

async function run() {
  const config = getConfig();

  const docsPath = getDocsPath(config.dbPath);

  console.log("Tidy...");
  await tidyDocCollection(docsPath);

  console.log("Load...");

  let count = 0;
  for await (const [path, tuneDoc] of iterateDocCollection(docsPath)) {
    await saveDoc(path, tuneDoc);

    count += 1;
    if (count % 1000 == 0) {
      console.log("Done", count, "...");
    }
  }

  console.log("Done!");
}

run();
