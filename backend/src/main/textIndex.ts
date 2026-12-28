import { iterateDocCollection } from "../fileTuneDocDb.ts";
import { DocAnalysis } from "../types.ts";
import { extractTextTerms } from "../textAnalysis.ts";

export async function generateTextIndex(docsPath: string) {
  const docOccurrences = new Map<number, Array<[bigint, number]>>();

  let count = 0;
  for await (const [_, tuneDoc] of iterateDocCollection(docsPath)) {
    if (tuneDoc.derivedText?.titles) {
      const textTerms = extractTextTerms(tuneDoc.derivedText?.titles);
      docOccurrences.set(tuneDoc.id, textTerms);
    }

    count += 1;
    if (count % 1000 == 0) {
      console.log("Generated text index from", count, "docs ...");
    }
  }

  console.log("Read total", count, "docs.");

  return new DocAnalysis("titleText", docOccurrences);
}
