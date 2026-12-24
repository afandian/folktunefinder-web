import { getDocsPath } from "../fileTuneDocDb.ts";
import { parseArgs } from "jsr:@std/cli/parse-args";
import { extractTextTerms, generateTextIndex } from "../textAnalysis.ts";
import { generateTermDocIndex, PagedIndexWriter } from "../index.ts";
import {
  generateMelodyIncipitDocTermOccurrences,
  generateMelodyIndex,
} from "./musicIndex.ts";
import v8 from "node:v8";
import { PagedIndexWriterFileDriver } from "../diskStorageDriver.ts";
import { consolidateAnalysis, generateClusters } from "../cluster.ts";
function getConfig() {
  const args = parseArgs(Deno.args);
  if (!args.dbPath) {
    console.error("Supply --dbPath arg");
    Deno.exit(2);
  }
  return args;
}

// Temporary limit for debugging.
const LIMIT = 10000;

async function run() {
  const config = getConfig();
  const docsPath = getDocsPath(config.dbPath);

  const driver = new PagedIndexWriterFileDriver(config.dbPath);

  console.log("Generate melody analysis...")
  const melodyAnalysis = await generateMelodyIndex(docsPath, LIMIT);

  console.log("Generate clusters...")
  const clusters = generateClusters(melodyAnalysis);

  // Count groups.
  // Number of clusters.
  let numClusters = 0;
  // Total number of docs
  let numDocs = 0;
  console.log("CLUSTERS", clusters.entries)
  for (let i = 0; i <= clusters.entries.length; i++) {
    if (clusters.entries[i] != 0) {
      numDocs ++;
    }
    if (clusters.entries[i] === i) {
      numClusters++;
    }
  }
  const corpusSize = melodyAnalysis.docTermOccurrence.size;
  console.log("Cluster has ", numDocs, " docs from ", corpusSize, "tunes, ratio of ", numDocs / corpusSize);
  console.log("Cluster has ", numClusters, " clusters from ", corpusSize, "tunes, ratio of ", numClusters / corpusSize);

  console.log("Consolidate Analysis by clusters...")
  const consolidatedAnalysis = consolidateAnalysis(melodyAnalysis, clusters);

  console.log("Generate melody index...")
  const consolidatedMelodyIndex = generateTermDocIndex(
    consolidatedAnalysis,
  );

  console.log("Output consolidated melodyIndex pages...");
  const melodyWriter = new PagedIndexWriter(32768, driver, "melody");
  await melodyWriter.write(consolidatedMelodyIndex);


  if (false) {
    console.log("Load and generate text index...");
    const textDocTermOccurrences = await generateTextIndex(docsPath);
    console.log("Generate inverted index...");
    const textIndex = generateTermDocIndex(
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
    const melodyIncipitIndex = generateTermDocIndex(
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
