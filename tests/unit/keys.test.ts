import { describe, expect, it } from 'vitest';

import {
  dedupeKey,
  dedupePrefix,
  dlqKey,
  parseRegistryMember,
  REGISTRY_KEY,
  registryMember,
  retryGroup,
  retryKey,
  streamKey,
} from '../../src/keys.js';

describe('streamKey', () => {
  it('wraps a plain name in a hash tag', () => {
    expect(streamKey('orders')).toBe('{orders}');
  });

  it('passes an already-tagged name through, so a caller can pin a slot', () => {
    expect(streamKey('{orders}')).toBe('{orders}');
    expect(streamKey('app:{tenant-1}:orders')).toBe('app:{tenant-1}:orders');
  });

  it('is idempotent', () => {
    expect(streamKey(streamKey('orders'))).toBe('{orders}');
  });
});

describe('derived keys', () => {
  it('names the retry and dlq streams per (stream, group)', () => {
    expect(retryKey('orders', 'svc')).toBe('{orders}.svc.retry');
    expect(dlqKey('orders', 'svc')).toBe('{orders}.svc.dlq');
  });

  it('gives each group its own retry stream and DLQ on one stream', () => {
    expect(dlqKey('orders', 'billing')).not.toBe(dlqKey('orders', 'shipping'));
  });

  // The atomic reclaim script writes the retry/DLQ key while acking the source,
  // and a script may only touch keys in one hash slot.
  it('shares one hash tag across every key a subscription touches', () => {
    const tag = (key: string) => key.slice(key.indexOf('{'), key.indexOf('}') + 1);
    const keys = [
      streamKey('orders'),
      retryKey('orders', 'svc'),
      dlqKey('orders', 'svc'),
      dedupeKey('orders', 'svc', '1-0'),
    ];

    expect(new Set(keys.map(tag))).toEqual(new Set(['{orders}']));
  });

  it('keeps the hash tag when the stream name is explicitly tagged', () => {
    expect(retryKey('app:{tenant-1}:orders', 'svc')).toBe('app:{tenant-1}:orders.svc.retry');
  });
});

describe('dedupe keys', () => {
  it('builds a marker key under the prefix', () => {
    expect(dedupePrefix('orders', 'svc')).toBe('{orders}.svc.dedupe.');
    expect(dedupeKey('orders', 'svc', '1699-0')).toBe('{orders}.svc.dedupe.1699-0');
  });

  // A message that succeeds on the main stream must dedupe a later copy arriving
  // via the retry stream, so markers key on the base group, not <group>-retry.
  it('keys markers on the base group so main and retry share them', () => {
    expect(dedupeKey('orders', 'svc', 'x')).not.toContain(retryGroup('svc'));
    expect(retryGroup('svc')).toBe('svc-retry');
  });
});

describe('registry', () => {
  it('is a fixed key so ops can enumerate without SCAN', () => {
    expect(REGISTRY_KEY).toBe('xstreamq:registry');
  });

  it('round-trips a (stream, group) pair', () => {
    const entry = { stream: 'orders', group: 'svc' };
    expect(parseRegistryMember(registryMember(entry))).toEqual(entry);
  });

  // Set membership is exact-string: the same pair encoded twice must produce the
  // same member, or every restart would add a duplicate row to the registry.
  it('encodes one pair to exactly one member', () => {
    expect(registryMember({ stream: 'orders', group: 'svc' })).toBe(registryMember({ stream: 'orders', group: 'svc' }));
  });

  // A delimiter-joined encoding cannot tell these two apart. Both halves are
  // user-chosen strings, so the encoding has to survive dots in either.
  it('distinguishes pairs a delimiter would collide', () => {
    const a = registryMember({ stream: 'a', group: 'b.c' });
    const b = registryMember({ stream: 'a.b', group: 'c' });

    expect(a).not.toBe(b);
    expect(parseRegistryMember(a)).toEqual({ stream: 'a', group: 'b.c' });
    expect(parseRegistryMember(b)).toEqual({ stream: 'a.b', group: 'c' });
  });

  // The set is shared and long-lived; one row written by a future version must
  // not make the whole listing unreadable.
  it('skips members it does not recognise instead of throwing', () => {
    expect(parseRegistryMember('not json')).toBeUndefined();
    expect(parseRegistryMember('{"stream":"orders"}')).toBeUndefined();
    expect(parseRegistryMember('{"stream":1,"group":2}')).toBeUndefined();
    expect(parseRegistryMember('null')).toBeUndefined();
    expect(parseRegistryMember('[]')).toBeUndefined();
  });
});
