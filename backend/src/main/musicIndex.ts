import { iterateDocCollection } from "../fileTuneDocDb.ts";
import { DocAnalysis, type DocTermOccurrences } from "../types.ts";
import { extractMelodyTerms } from "../melodyAnalysis.ts";

export async function generateMelodyIndex(docsPath: string, limit: number | null): Promise<DocAnalysis> {
  const docOccurrences = new Map<number, Array<[bigint, number]>>();

  let count = 0;
  for await (const [_, tuneDoc] of iterateDocCollection(docsPath)) {
    if (limit && count > limit) {
      break;
    }
    if (tuneDoc.derivedMusic?.melodyPitches) {
      docOccurrences.set(
        tuneDoc.id,
        extractMelodyTerms(tuneDoc.derivedMusic?.melodyPitches),
      );
    }
    count += 1;
    if (count % 10000 == 0) {
      console.log("Read", count, "...");
    }
  }

  console.log("Read total", count, "docs.");

  return new DocAnalysis("melodyIndex", docOccurrences);
}

export async function generateMelodyIncipitDocTermOccurrences(
  docsPath: string,
) {
  const docOccurrences: DocTermOccurrences = new Map<
    number,
    Array<[bigint, number]>
  >();

  let count = 0;
  for await (const [_, tuneDoc] of iterateDocCollection(docsPath)) {
    if (tuneDoc.derivedMusic?.melodyPitches) {
      const incipitPitches = tuneDoc.derivedMusic?.melodyPitches.slice(0, 12);

      docOccurrences.set(
        tuneDoc.id,
        extractMelodyTerms(incipitPitches),
      );
    }

    count += 1;
    if (count % 10000 == 0) {
      console.log("Read", count, "...");
    }
  }

  console.log("Read total", count, "docs.");

  return new DocAnalysis("melodyIncipitIndex", docOccurrences);
}
