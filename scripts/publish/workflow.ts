import { type SpawnSyncReturns, spawnSync } from "node:child_process";
import { appendFileSync, realpathSync, statSync } from "node:fs";
import { delimiter, join } from "node:path";

/** Runs git with the given arguments and returns its trimmed stdout, or `undefined` when it fails. */
export type Git = (args: readonly string[]) => string | undefined;

/** {@link Git} against the repository in the working directory. */
export const git: Git = (args) => {
  const result = spawnSync("git", args, { encoding: "utf8", stdio: ["ignore", "pipe", "ignore"] });
  return result.status === 0 ? result.stdout.trim() : undefined;
};

/** How long one npm command may run before {@link runNpm} kills it. */
export const NPM_TIMEOUT_MS = 120_000;

/**
 * Says how to start the npm on a PATH. An npm installed with Node is a JavaScript file, so it runs
 * under this Node with `--single-threaded`: npm ends every command with `process.exit()`, which on
 * Node 24 and 26 can deadlock with a V8 background compile that waits for a garbage collection only
 * the exiting main thread could run (nodejs/node#64274). With V8's background tasks off, nothing
 * waits. Any other npm starts by its path.
 *
 * @param path - The PATH to search.
 * @returns The command to run and the arguments that go before npm's own.
 */
export function npmCommand(path: string): { readonly command: string; readonly prefix: readonly string[] } {
  for (const dir of path.split(delimiter)) {
    if (dir === "") continue;
    const candidate = join(dir, "npm");
    if (!statSync(candidate, { throwIfNoEntry: false })?.isFile()) continue;
    const real = realpathSync(candidate);
    return /\.[cm]?js$/.test(real)
      ? { command: process.execPath, prefix: ["--single-threaded", real] }
      : { command: candidate, prefix: [] };
  }
  return { command: "npm", prefix: [] };
}

/**
 * Runs the npm on PATH, as {@link npmCommand} starts it, with stdin closed. A command still running
 * after the timeout is killed with SIGKILL, which a process stuck in its exit handler can't
 * ignore, so the caller sees a failure instead of waiting until the job's own timeout.
 *
 * @param args - npm's arguments.
 * @param options - The working directory and environment, and a timeout other than {@link NPM_TIMEOUT_MS}.
 * @returns How npm ended; `status` is `null` when it was killed.
 */
export function runNpm(
  args: readonly string[],
  options: { readonly cwd?: string; readonly env?: NodeJS.ProcessEnv; readonly timeout?: number } = {},
): SpawnSyncReturns<string> {
  const { command, prefix } = npmCommand((options.env ?? process.env).PATH ?? "");
  return spawnSync(command, [...prefix, ...args], {
    cwd: options.cwd,
    env: options.env,
    encoding: "utf8",
    stdio: ["ignore", "pipe", "pipe"],
    timeout: options.timeout ?? NPM_TIMEOUT_MS,
    killSignal: "SIGKILL",
  });
}

/**
 * Reads a required environment variable.
 *
 * @throws If it is unset.
 */
export function requireEnv(name: string): string {
  const value = process.env[name];
  if (value === undefined) throw new Error(`${name} is not set`);
  return value;
}

/**
 * Appends `key=value` lines to a step's output file.
 *
 * @throws If a value spans lines, which would let it set other outputs.
 */
export function setOutputs(file: string, outputs: Readonly<Record<string, string>>): void {
  const lines = Object.entries(outputs).map(([key, value]) => {
    if (/[\r\n]/.test(value)) throw new Error(`output ${key} spans lines`);
    return `${key}=${value}\n`;
  });
  appendFileSync(file, lines.join(""));
}

/**
 * Runs a step, reporting a thrown error or a rejection as a workflow error annotation and a failed
 * exit code. A synchronous step is reported before this returns.
 */
export async function runStep(step: () => void | Promise<void>): Promise<void> {
  try {
    await step();
  } catch (error) {
    console.log(`::error::${error instanceof Error ? error.message : String(error)}`);
    process.exitCode = 1;
  }
}
