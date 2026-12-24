import { DocAnalysis, DocId, TermDocPositionOccurrences, Term , Position, TermDocCountOccurrences} from "./types.ts";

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
  // The range of values is dense, but if an ID is unused, a default of
  // 0 records its absence.
  entries: Uint32Array;

  constructor(
     maxId: DocId) {
       this.maxId= maxId;
       // Mapping of DocId to its group.
       // Group primary id is the docId of the lowest in its group.
       this.entries = new Uint32Array(maxId);
     }

     // Initialize a document in the cluster.
     // Mark that it exists.
     init(docId: DocId) {
       this.entries[docId] = docId;
     }

    /// A and B are in the same group.
    add (a: DocId, b: DocId) {
      if (a === b) {
        return;
      }

      const lower = Math.min(a, b);
      const higher = Math.max(a, b);

      const existingLower = this.entries[lower];
      const existingHigher = this.entries[higher];

      // Neither doc has been seen before: start a new group.
      if (existingLower === 0 && existingHigher === 0) {
        this.entries[lower] = lower;
        this.entries[higher] = lower;
        return;
      }

      // Only "higher" already belongs to a group.
      if (existingLower === 0) {
        const higherRep = existingHigher as DocId;
        if (higherRep < lower) {
          // The existing group's representative is already smaller than
          // `lower`, so just attach `lower` to it.
          this.entries[lower] = higherRep;
        } else {
          // `lower` is smaller than the group's current representative, so
          // it becomes the new representative for the whole group.
          this.mergeGroups(higherRep, lower);
        }
        return;
      }

      // Only "lower" already belongs to a group.
      if (existingHigher === 0) {
        // The representative of lower's group is always <= lower <= higher,
        // so it remains the representative after attaching `higher`.
        this.entries[higher] = existingLower;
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

    private mergeGroups(oldDocId: DocId, newDocId: DocId) {
      for (let doc = 0; doc<= this.maxId; doc++) {
        const rep = this.entries[doc];

        if (rep === oldDocId) {
          this.entries[doc] = newDocId;
        }
      }
      this.entries[newDocId] = newDocId;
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
  const docTerms = new Array<Map<Term, number>>(maxId+1);

  for (const [docId, occurrences] of docAnalysis.docTermOccurrence) {
    const docMap = new Map<Term, number>();
    for (const [term, _] of occurrences) {
      docMap.set(term, (docMap.get(term) || 0) + 1);
    }
    docTerms[docId] = docMap;
  }

  const threshold = 0.75

  console.log("Generate similarities, maxId", maxId)

  const clusters = new CorpusClusters(maxId);

  // Prepopulate counts as they're frequently used.
  const counts = documentTermCounts(docAnalysis, maxId);



  for (let docAId = 0 ; docAId <= maxId; docAId++) {
    if (docAId % 1000 == 0) {
      console.log("Cluster doc id", docAId, "...")
    }
    const aTerms = docTerms[docAId];
    if (!aTerms) {
      continue
    };

    // Catch divide by zero, but also filter out low quality tunes.
    if (counts[docAId] < 5) {
      continue;
    }

    // Mark that this docId exists the first time it's seen by putting
    // it in its own cluster as a singleton.
    // It might be reassigned to another cluster later on.
    clusters.init(docAId);

    for (let docBId = docAId+1 ; docBId <= maxId; docBId++) {
      const bTerms = docTerms[docBId];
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

        // stop at the first match
        break;
      }
    }
  }

  return clusters;
}

// Generate count of terms per document.
function documentTermCounts(docAnalysis: DocAnalysis, maxId: number): Uint16Array {
const counts = new Uint16Array(maxId+1);
for (let docId = 0; docId <= maxId; docId++) {
  const aTerms = docAnalysis.docTermOccurrence.get(docId);
   if (!aTerms) {
    continue;
  }
  let count = 0;
  for (const [_term, _position] of aTerms) {
    count ++;
  }
  counts[docId] = count;
}
return counts;
}



// Using the terms in the DocAnalysis, produce a clustering of document ids
// based on term occurrence similarity.
export function generateClustersByIndex(
  index: TermDocCountOccurrences,
  docAnalysis: DocAnalysis,
): CorpusClusters {


  console.log("Extract similarities")

  const maxId = getMaxId(docAnalysis);

  const threshold = 0.75

  console.log("Generate similarities, maxId", maxId)

  const clusters = new CorpusClusters(maxId);

  // Prepopulate count of term per document, as they're frequently used.
  const counts = documentTermCounts(docAnalysis, maxId);

  // Reusable results for the current tune's common term count.
  const results = new Uint16Array(maxId+1);

  // Reusable count of each distinct term in the current tune.
  const aTermCounts = new Map<Term, number>();

  // For each extant doc ID, initialise it in its own group.
  for (const docId of docAnalysis.docTermOccurrence.keys()) {
    clusters.init(docId);
  }

  for (let docAId = 0 ; docAId <= maxId; docAId++) {

    if (docAId % 1000 == 0) {
      console.log("Cluster doc id", docAId, "...")
    }
    const aTerms = docAnalysis.docTermOccurrence.get(docAId);
    if (!aTerms) {
      continue
    };

    // Catch divide by zero, but also filter out low quality tunes.
    if (counts[docAId] < 5) {
      continue;
    }

    // Counts per term for this document.
    aTermCounts.clear();
    for (const [term, _position] of aTerms) {
      aTermCounts.set(term, (aTermCounts.get(term) || 0) + 1);
    }

    // Count the intersections.
    results.fill(0);
    for (const [term, aCount] of aTermCounts) {

      // Only record the one occurrence.
      for (const [otherDocId, bCount] of index.get(term) || []) {
        results[otherDocId] +=  Math.min(aCount, bCount);
      }
    }

    for (let docBId = 0 ; docBId <= maxId; docBId++) {
      if (counts[docBId] > 0) {
        const similarity = results[docBId] / ((counts[docAId] + counts[docBId]) / 2);
        if (similarity > threshold) {
          clusters.add(docAId, docBId);
          //console.log("Similarity between", docAId, "and", docBId, ":", similarity)
        }
      }
    }
  }

  return clusters;
}



/// Consolidates the analysis by merging clusters into a single DocAnalysis.
/// Clustered docs are folded into their group's primary doc ID.
/// Unclustered docs are kept under their own ID.
export function generateClustersByAnalysis(docAnalysis: DocAnalysis, clusters: CorpusClusters) {

  const docOccurrences = new Map<DocId, Set<[Term, Position]>>();
  for (const [docId, termPositions] of docAnalysis.docTermOccurrence) {
    // 0 means "not in any group", and the highest doc ID is past the end of
    // the array (undefined). Either way the doc is its own primary.
    const primaryDocId = clusters.entries[docId] || docId;

    let occurrences = docOccurrences.get(primaryDocId);
    if (occurrences == null) {
      occurrences = new Set<[Term, Position]>();
      docOccurrences.set(primaryDocId, occurrences);
    }

    for (const [term, position] of termPositions) {
      occurrences.add([term, position]);
    }
  }

  const consolidatedDocAnalysis = new DocAnalysis(docAnalysis.indexTypeName, new Map<DocId, Array<[Term, Position]>>())
  for (const [primaryDocId, occurrences] of docOccurrences) {
    consolidatedDocAnalysis.docTermOccurrence.set(primaryDocId, Array.from(occurrences));
  }

  return consolidatedDocAnalysis;
}
