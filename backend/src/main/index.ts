import { getDocsPath } from "../fileTuneDocDb.ts";
import { parseArgs } from "node:util";
import { extractTextTerms } from "../textAnalysis.ts";
import { generateTextIndex } from "./textIndex.ts";
import { generateTermDocCountIndex, generateTermDocPositionIndex, PagedIndexWriter } from "../index.ts";
import {
  generateMelodyIncipitDocTermOccurrences,
  generateMelodyIndex,
} from "./musicIndex.ts";
import v8 from "node:v8";
import { PagedIndexWriterFileDriver } from "../diskStorageDriver.ts";
  import { generateClustersByAnalysis, generateClustersByIndex } from "../cluster.ts";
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

// Temporary limit for debugging.
const LIMIT = 10000;

async function run() {
  const config = getConfig();
  const docsPath = getDocsPath(config.dbPath);

  const driver = new PagedIndexWriterFileDriver(config.dbPath);

  console.log("Generate melody analysis...")
  const melodyAnalysis = await generateMelodyIndex(docsPath, LIMIT);
  console.log("TOTAL", melodyAnalysis.docTermOccurrence.size)

  const fullMelodyCountIndex = generateTermDocCountIndex(
    melodyAnalysis,
  );

  console.log("Generate clusters...")

  const clusters = generateClustersByIndex(fullMelodyCountIndex, melodyAnalysis);


  // Count groups.
  // Number of clusters.
  let numClusters = 0;
  // Total number of docs
  let numDocs = 0;
  for (let i = 0; i < clusters.entries.length; i++) {
    if (clusters.entries[i] != -1) {
      numDocs ++;
    }
    if (clusters.entries[i] === i) {
      numClusters++;
    }
  }
  console.log("clusters.entries.length", clusters.entries)
  const corpusSize = melodyAnalysis.docTermOccurrence.size;
  console.log("Cluster has ", numDocs, " clustered docs from ", corpusSize, "tunes, ratio of ", numDocs / corpusSize);
  console.log("Cluster has ", numClusters, " clusters from ", corpusSize, "tunes, ratio of ", numClusters / corpusSize);

  console.log("Consolidate Analysis by clusters...")
  const consolidatedAnalysis = generateClustersByAnalysis(melodyAnalysis, clusters);

  console.log("Generate melody index...")
  const consolidatedMelodyIndex = generateTermDocPositionIndex(
    consolidatedAnalysis,
  );

  console.log("Output consolidated melodyIndex pages...");
  const melodyWriter = new PagedIndexWriter(32768, driver, "melody");
  await melodyWriter.write(consolidatedMelodyIndex);


  if (false) {
    console.log("Load and generate text index...");
    const textDocTermOccurrences = await generateTextIndex(docsPath);
    console.log("Generate inverted index...");
    const textIndex = generateTermDocPositionIndex(
      textDocTermOccurrences,
    );
    console.log("Output textIndex pages...");
    const textWriter = new PagedIndexWriter(32768, driver, "title");
    await textWriter.write(textIndex);
  }

  if (false) {
    console.log("Load and generate melody incipit index...");
    const melodyIncipitDocTermOccurrences =
      await generateMelodyIncipitDocTermOccurrences(docsPath);
    const melodyIncipitIndex = generateTermDocPositionIndex(
      melodyIncipitDocTermOccurrences,
    );
    console.log("Output melodyIndex pages...");
    const melodyIncipitWriter = new PagedIndexWriter(
      32768,
      driver,
      "melodyIncipit",
    );
    await melodyIncipitWriter.write(melodyIncipitIndex);
  }

  console.log("Done!");
}

await run();
