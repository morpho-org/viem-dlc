import { runNpm } from "./workflow.ts";

/**
 * How long a pack or publish may run: longer than a registry read, shorter than the publish job's
 * 15 minutes.
 */
const TIMEOUT_MS = 10 * 60_000;

// Runs npm with this script's arguments through runNpm, single-threaded with stdin closed, and
// exits with npm's status.
if (import.meta.main) {
  const args = process.argv.slice(2);
  const npm = runNpm(args, { timeout: TIMEOUT_MS });
  process.stdout.write(npm.stdout ?? "");
  process.stderr.write(npm.stderr ?? "");
  if (npm.status === null) {
    console.log(`::error::npm ${args[0] ?? ""} didn't finish within ${TIMEOUT_MS / 60_000} minutes and was stopped`);
  }
  process.exitCode = npm.status ?? 1;
}
