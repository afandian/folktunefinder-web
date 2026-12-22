import { DocAnalysis, DocId, TermDocOccurrences, Term , Position} from "./types.ts";

export type DocCluster = Map<[DocId, DocId], number>;


export function triangularIndex(a: DocId, b: DocId) {
  const min = Math.min(a, b);
  const max = Math.max(a, b);

  return Math.floor((max * (max + 1)) / 2) + min;
}

/// Represent tune similarity of pairs of tunes within the corpus.
export class CorpusTuneSimilarity {
  maxId: DocId;
  entries: Float16Array;

  constructor(
    maxId: DocId
  ) {
    this.maxId=maxId;
    const maxIndex = triangularIndex(maxId+1, maxId+1);
    console.log(`TuneSimilarity: maxId=${maxId}, maxIndex=${maxIndex}`)
    this.entries = new Float16Array(maxIndex);
  }

  increment(a: DocId, b: DocId, weight: number) {
    const index = triangularIndex(a, b);
    this.entries[index] += weight;
  }

  get(a: DocId, b: DocId): number {
    const index = triangularIndex(a, b);
    return this.entries[index];
  }

}


export class CorpusClusters {
  maxId: number;

  // Mapping of doc ID to the primary for its group.
  entries : Map<DocId, DocId>;

  constructor(
     maxId: DocId) {
       this.maxId= maxId;
       // Mapping of DocId to its group.
       // Group defined as the docId of the lowest in its group.

       // TODO followup
       this.entries = new  Map<DocId, DocId>();
     }

  /// A and B are in the same group.
    add (a: DocId, b: DocId) {
      if (a === b) {
        return;
      }

      const lower = Math.min(a, b);
      const higher = Math.max(a, b);

      const existingLower = this.entries.get(lower);
      const existingHigher = this.entries.get(higher);

      // Neither doc has been seen before: start a new group.
      if (existingLower === undefined && existingHigher === undefined) {
        this.entries.set(lower, lower);
        this.entries.set(higher, lower);
        return;
      }

      // Only "higher" already belongs to a group.
      if (existingLower === undefined) {
        const higherRep = existingHigher as DocId;
        if (higherRep < lower) {
          // The existing group's representative is already smaller than
          // `lower`, so just attach `lower` to it.
          this.entries.set(lower, higherRep);
        } else {
          // `lower` is smaller than the group's current representative, so
          // it becomes the new representative for the whole group.
          this.mergeGroups(higherRep, lower);
        }
        return;
      }

      // Only "lower" already belongs to a group.
      if (existingHigher === undefined) {
        // The representative of lower's group is always <= lower <= higher,
        // so it remains the representative after attaching `higher`.
        this.entries.set(higher, existingLower);
        return;
      }

      // Both already belong to (possibly different) groups.
      if (existingLower === existingHigher) {
        // Already in the same group.
        return;
      }

      const newRep = Math.min(existingLower, existingHigher);
      const oldRep = Math.max(existingLower, existingHigher);
      this.mergeGroups(oldRep, newRep);
    }

    private mergeGroups(oldDocId: DocId, newdocId: DocId) {
      for (const [doc, rep] of this.entries) {
        if (rep === oldDocId) {
          this.entries.set(doc, newdocId);
        }
      }
      this.entries.set(newdocId, newdocId);
    }
}

export function getMaxId(analysis: DocAnalysis): DocId {
  let maxId = 0;
  for (const [docId, _] of analysis.docTermOccurrence.entries()) {
      maxId = Math.max(maxId, docId);
  }
  return maxId;
}

// Using the terms in the DocAnalysis, produce a clustering of document ids
// based on term occurrence similarity.
export function generateClusters(
  docAnalysis: DocAnalysis,
): CorpusClusters {

  console.log("Extract similarities")

  const maxId = getMaxId(docAnalysis);

  console.log("Extract similarities")

  // For each doc ID, map to term and count.
  // We don't compare position, but count is used for weighting similarity.
  const docTerms = new Map<DocId, Map<Term, number>>();
  for (const [docId, occurrences] of docAnalysis.docTermOccurrence) {
    const docMap = new Map<Term, number>();
    for (const [term, _] of occurrences) {
      docMap.set(term, (docMap.get(term) || 0) + 1);
    }
    docTerms.set(docId, docMap);
  }

  const threshold = 0.75

  console.log("Generate similarities, maxId", maxId)

  const clusters = new CorpusClusters(maxId);

  // Prepopulate counts as thye're frequently used.
  const counts = new Uint16Array(maxId);
  for (const [docId, aTerms] of docTerms) {
      let count = 0;
      for (const [_, termCount] of aTerms) {
        count += termCount;
      }
      counts[docId] = count;
  }

  for (let docAId = 0 ; docAId <= maxId; docAId++) {
    if (docAId % 1000 == 0) {
      console.log("Cluster doc id", docAId, "...")
    }
    const aTerms = docTerms.get(docAId);
    if (!aTerms) {
      continue
    };

    // Catch divide by zero, but also filter out low quality tunes.
    if (counts[docAId] < 5) {
      continue;
    }

    for (let docBId = docAId+1 ; docBId <= maxId; docBId++) {
      const bTerms = docTerms.get(docBId);
      if (!bTerms) {
        continue
      };

      // Catch divide by zero, but also filter out low quality tunes.
      if (counts[docBId] < 5) {
        continue;
      }

      // Jaccard similarity
      let intersectionCount = 0.0;
      for (const [term, aCount] of aTerms) {
        intersectionCount += Math.min(aCount, bTerms.get(term) || 0);
      }
      const similarity = intersectionCount / ((counts[docAId] + counts[docBId]) / 2);

      if (similarity >= threshold) {
        // console.log(`Similarity between ${docAId} and ${docBId}: ${similarity}`);
        clusters.add(docAId, docBId);
      }
    }
  }

  return clusters;
}

/// Consolidates the analysis by merging clusters into a single DocAnalysis.
/// This leaves only entries for the primary doc Ids.
export function consolidateAnalysis(docAnalysis: DocAnalysis, clusters: CorpusClusters) {

  const docOccurrences = new Map<DocId, Set<[Term, Position]>>();
  for (const [docId, primaryDocId] of clusters.entries) {
    let occurrences = docOccurrences.get(primaryDocId);
    if (occurrences == null) {
      occurrences = new Set<[Term, Position]>();
      docOccurrences.set(primaryDocId, occurrences);
    }

    for (const [term, position] of docAnalysis.docTermOccurrence.get(docId) || []) {
      occurrences.add([term, position]);
    }
  }

  const consolidatedDocAnalysis = new DocAnalysis(docAnalysis.indexTypeName, new Map<DocId, Array<[Term, Position]>>())
  for (const [primaryDocId, occurrences] of docOccurrences) {
    consolidatedDocAnalysis.docTermOccurrence.set(primaryDocId, Array.from(occurrences));
  }

  return consolidatedDocAnalysis;
}
