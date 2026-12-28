import { PagedIndexReaderFileDriver } from "../diskStorageDriver.ts";
import { parseArgs } from "node:util";
import { extractTextTerms } from "../textAnalysis.ts";
import { extractMelodyTerms } from "../melodyAnalysis.ts";
import { IndexSearchQuery, SearchService } from "../search.ts";

function getConfig() {
  const { values: args } = parseArgs({
    options: {
      dbPath: { type: "string" },
      titleSearch: { type: "string" },
      melodySearch: { type: "string" },
    },
  });
  if (!args.dbPath) {
    console.error("Supply --dbPath arg");
    process.exit(2);
  }

  return { ...args, dbPath: args.dbPath };
}

async function run() {
  const config = getConfig();

  const searchDriver = new PagedIndexReaderFileDriver(config.dbPath);

  const search = new SearchService(
    searchDriver,
    ["melody", "title", "melodyIncipit"],
    32768,
  );

  const searchQueries = Array<IndexSearchQuery>();

  if (config.titleSearch) {
    const text = config.titleSearch;

    const terms = extractTextTerms([text]);
    searchQueries.push(new IndexSearchQuery("title", terms));
  }

  if (config.melodySearch) {
    const text = config.melodySearch;
    if (typeof text == "string") {
      const numbers = text.split(",").map((x) => {
        return parseInt(x);
      });

      const terms = extractMelodyTerms(numbers);
      searchQueries.push(new IndexSearchQuery("melodyIncipit", terms));
    }
  }

  const result = await search.search(searchQueries);
  console.log(searchQueries);
  console.log(result);
}

run();
