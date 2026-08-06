/**
 * The logger seam.
 *
 * A library must not install a global logger or write to the console by default,
 * but xstreamq genuinely has things worth reporting — a reclaim that hit a poison
 * entry, a registry write that failed, a background loop that died. So the
 * interface is small, the default is silent, and the user plugs in whatever they
 * already run (pino, winston, console).
 */

export type LogFields = Record<string, unknown>;

export interface Logger {
  debug(message: string, fields?: LogFields): void;
  info(message: string, fields?: LogFields): void;
  warn(message: string, fields?: LogFields): void;
  error(message: string, fields?: LogFields): void;
}

/** The default: say nothing. A library that logs uninvited is a library people patch out. */
export const silentLogger: Logger = {
  debug: () => {},
  info: () => {},
  warn: () => {},
  error: () => {},
};

/** A ready-made console logger, for when you just want to see what is happening. */
export const consoleLogger: Logger = {
  debug: (message, fields) => console.debug(`[xstreamq] ${message}`, fields ?? ''),
  info: (message, fields) => console.info(`[xstreamq] ${message}`, fields ?? ''),
  warn: (message, fields) => console.warn(`[xstreamq] ${message}`, fields ?? ''),
  error: (message, fields) => console.error(`[xstreamq] ${message}`, fields ?? ''),
};
