export function getConfig() {
  const args = process.argv.slice(2);
  const dbPath = args[0];

  if (!dbPath) {
    console.error("Didn't provide dbPath in argumnts", args);
    process.exit(2);
  }

  return { "dbPath": dbPath };
}
