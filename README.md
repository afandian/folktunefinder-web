# Folk Tune Finder Browser edition

Experimental. Written in TypeScript. Mostly a proof-of-concept to see if FTF can run without a back-end API, using only static files. Also an exercise to learn TypeScript.

Back-end runs in Node.js to produce static database files. Node runs the TypeScript sources directly (type stripping), so there is no build step. Needs Node 24.12 or later.

The only dependencies are dev tools: `esbuild` to bundle the front-end and `@types/node` for the editor. Install them once with `npm install`.

Run the commands below from the repository root.

Front-end runs in the browser, consuming the static database files over HTTP. Shares some code with back-end.

## Operation

Database is a structure of files. See 'data structures'.

Load from Folk Tune Finder digest dump

Take a database dump from the Clojure folktunefinder. Import into the database.

```
node backend/src/main/loadFromDigests.ts --dbPath=/home/joe/sc/ftfdb --digestPath=../db/digests2
```

Tidy tune database files

Put TuneDoc files in deterministic places. `loadFromDigests` will already do this, but running this ensures nothing gets confused.

```
node backend/src/main/tidy.ts --dbPath=/home/joe/sc/ftfdb
```

Build indexes

Read and analyze all TuneDocs and produce index files.

```
node --max-old-space-size=8000 backend/src/main/index.ts --dbPath=/home/joe/sc/ftfdb
```

Search at command line

title
```
node backend/src/main/search.ts --dbPath=/home/joe/sc/ftfdb --titleSearch="butterfly"
```

melody
```
node backend/src/main/search.ts --dbPath=/home/joe/sc/ftfdb --melodySearch="67,60,60,67,60,60,62,63,63,62,63,65"
```

```
node backend/src/main/search.ts --dbPath=/home/joe/sc/ftfdb --melodySearch="67,60,63,60,62,67,60,63,60,62,60,58"
```


Run tests

```
npm test
```

Build frontend
```
cd frontend
./build.sh
```

This will build the front-end and then copy it to the db directory. The bundle step on its own is:

```
npx esbuild --bundle --format=esm src/main.ts > /home/joe/sc/ftfdb/ftf.js
```

To browse:

```
cd ../ftfdb
./serve.py
```

Visit http://127.0.0.1:8000/

## Data structures

All index terms are expressed as uint64. Text tokens are squeezed into these terms. So are melody interval terms. 

Tune IDs are uint32s.

### Tunes

Files stored at `<TUNE_DB>/docs/`. JSON files containing ABC, and other derived information. The filename is an integer which denotes the ID of the tune. This structure kept correct by the `tidy.ts` command.

### Index

An index is stored at `<TUNE_DB>/indexes/<INDEX_TYPE>/`. It consists of an inverted index, which maps terms to occurrence in documents. There may be multiple types of indexes. Idex types currently include only `title`.

The index is built fresh each time, so there's no need for expandable tree data types. Everything is stored in fixed-size structures.

Occurrences are stored in pages. These are of a fixed size, with a constant found in the code. Currently 64 KB. The index pages are filled in order of term popularity, with more popular terms occurring in earlier pages. Pages are packed for maximum fill-factor, and experimentally, most of them achieve over 0.99 fill factor. 

There are some terms (fewer than 10) which have entry lists exceeding the size of the page. These pages are allowed to exist as exceptions. Otherwise we'd have to increase page size to an inconvenient size, which isn't worth it for a handful of exceptions. There's also no point handling multi-page indexes given that we'd have to retrieve the same data in any case.

Manifest file is called `manifest`. It is a mapping of 64-bit term to index page and offset. The file is sorted for quick finding of terms.

Index pages are called `page-<NUMBER>` and contain entries of tune doc occurrences as u32s. It is indexed into by the manifest.

The manifest is sorted by term.


## Use of AI

I originally wanted to do this without using any LLM coding tools. In the interests of getting the project done I have used Claude Fable for autocomplete and the rewrite from Deno to Node.js.
