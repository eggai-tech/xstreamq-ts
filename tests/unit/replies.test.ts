import { describe, expect, it } from 'vitest';

import { compareIds, fieldsToObject, idSortKey, pairsToObject, toEntries } from '../../src/replies.js';

describe('pairsToObject', () => {
  it('folds a flat k,v reply into an object', () => {
    expect(pairsToObject(['name', 'svc', 'pending', 3])).toEqual({ name: 'svc', pending: 3 });
  });

  it('is empty for an empty reply', () => {
    expect(pairsToObject([])).toEqual({});
  });

  // XINFO GROUPS reports lag as null on Redis < 7 and after a trim past the
  // group's position; that must survive as null, not vanish.
  it('keeps a null value rather than dropping the key', () => {
    expect(pairsToObject(['lag', null])).toEqual({ lag: null });
  });

  it('drops a dangling trailing key rather than pairing it with undefined', () => {
    expect(pairsToObject(['a', 1, 'b'])).toEqual({ a: 1 });
  });
});

describe('fieldsToObject', () => {
  it('folds an entry field list into the string map the codec expects', () => {
    expect(fieldsToObject(['b', '{"id":1}', 'rc', '0'])).toEqual({ b: '{"id":1}', rc: '0' });
  });

  it('handles an entry with no fields', () => {
    expect(fieldsToObject([])).toEqual({});
  });
});

describe('toEntries', () => {
  it('maps XRANGE-shaped replies to id + fields', () => {
    expect(toEntries([['1-0', ['b', '{}']]])).toEqual([{ id: '1-0', fields: { b: '{}' } }]);
  });

  // XREADGROUP returns null on block timeout, where an empty list would be the
  // easy assumption — checking length on null throws.
  it('treats a null reply as no entries', () => {
    expect(toEntries(null)).toEqual([]);
  });
});

// Ids must be compared as (ms, seq) number pairs: lexicographically
// "100-0" < "99-0", which picks the wrong floor in compact() as soon as a stream
// crosses a power-of-ten boundary.
describe('stream id ordering', () => {
  it('splits an id into its numeric parts', () => {
    expect(idSortKey('1699000000000-5')).toEqual([1699000000000, 5]);
  });

  it('defaults a missing sequence to 0', () => {
    expect(idSortKey('17')).toEqual([17, 0]);
  });

  it('orders numerically, not lexicographically', () => {
    expect(compareIds('99-0', '100-0')).toBeLessThan(0);
    expect('99-0' < '100-0').toBe(false);
  });

  it('breaks ties on the sequence number', () => {
    expect(compareIds('5-1', '5-2')).toBeLessThan(0);
    expect(compareIds('5-2', '5-1')).toBeGreaterThan(0);
    expect(compareIds('5-2', '5-2')).toBe(0);
  });

  it('sorts a realistic set into published order', () => {
    const ids = ['100-0', '9-0', '99-3', '99-0', '1000-1'];

    expect([...ids].sort(compareIds)).toEqual(['9-0', '99-0', '99-3', '100-0', '1000-1']);
  });
});
