import { describe, expect, it, vi } from 'vitest';

import { DEFAULT_KEEPALIVE_MS, defaultOptions } from '../../src/connection.js';
import { consoleLogger, silentLogger, type Logger } from '../../src/logger.js';

// The structural guarantee is that one factory builds every client, so it is
// impossible to spawn a connection without these defaults. These assert the
// defaults themselves, without opening a socket.
describe('defaultOptions', () => {
  it.each(['redis://localhost:6379', 'rediss://cache.example.com:6380'])('turns on TCP keepalive for %s', (url) => {
    expect(defaultOptions(url).keepAlive).toBe(DEFAULT_KEEPALIVE_MS);
  });

  // Without keepalive, a silently dropped socket leaves a blocking XREADGROUP
  // hung indefinitely — no FIN, no RST — so the loop's own reconnect never runs.
  it('probes well inside the ~2h OS default', () => {
    expect(DEFAULT_KEEPALIVE_MS).toBeLessThanOrEqual(60_000);
  });

  // A unix socket has no TCP connection to probe and cannot silently half-die
  // the way a routed one can.
  it('leaves keepalive off for a unix socket', () => {
    expect(defaultOptions('unix:///var/run/redis.sock')).not.toHaveProperty('keepAlive');
  });

  it('does not set a command timeout', () => {
    expect(defaultOptions('redis://localhost:6379')).not.toHaveProperty('commandTimeout');
  });
});

describe('logger seam', () => {
  it('is silent by default — a library that logs uninvited gets patched out', () => {
    const spy = vi.spyOn(console, 'warn').mockImplementation(() => {});

    silentLogger.warn('nothing to see');

    expect(spy).not.toHaveBeenCalled();
    spy.mockRestore();
  });

  it('offers a console logger for when you do want output', () => {
    const spy = vi.spyOn(console, 'warn').mockImplementation(() => {});

    consoleLogger.warn('something', { key: 1 });

    expect(spy).toHaveBeenCalledWith('[xstreamq] something', { key: 1 });
    spy.mockRestore();
  });

  it('accepts any object with the four levels', () => {
    const calls: string[] = [];
    const logger: Logger = {
      debug: (m) => calls.push(`debug:${m}`),
      info: (m) => calls.push(`info:${m}`),
      warn: (m) => calls.push(`warn:${m}`),
      error: (m) => calls.push(`error:${m}`),
    };

    logger.debug('a');
    logger.error('b');

    expect(calls).toEqual(['debug:a', 'error:b']);
  });
});
