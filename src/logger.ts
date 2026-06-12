export type LogLevel = "info" | "warn" | "error" | "debug";

export interface Logger {
  info(msg: string): void;
  warn(msg: string): void;
  error(msg: string): void;
  debug(msg: string): void;
}

export const defaultLogger: Logger = {
  info: (msg) => console.log(`[etlkit] INFO  ${msg}`),
  warn: (msg) => console.warn(`[etlkit] WARN  ${msg}`),
  error: (msg) => console.error(`[etlkit] ERROR ${msg}`),
  debug: (msg) => console.debug(`[etlkit] DEBUG ${msg}`),
};

export const silentLogger: Logger = {
  info: () => {},
  warn: () => {},
  error: () => {},
  debug: () => {},
};
