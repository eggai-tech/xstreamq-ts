import { readdir, readFile } from 'node:fs/promises';
import { fileURLToPath } from 'node:url';
import path from 'node:path';
import { describe, expect, it } from 'vitest';

import * as generated from '../../src/lua.generated.js';

// The .lua files are the source of truth and lua.generated.ts is committed so a
// fresh clone typechecks without a build (DECISIONS #8). That only holds if the
// two cannot drift — CI runs `lua:check`, and this asserts the same thing from
// the runtime side: what ships to Redis is byte-for-byte what is in src/lua/.
const luaDir = path.resolve(path.dirname(fileURLToPath(import.meta.url)), '../../src/lua');

const constantName = (file: string) => `${path.basename(file, '.lua').toUpperCase()}_LUA`;

const luaFiles = (await readdir(luaDir)).filter((f) => f.endsWith('.lua')).sort();

describe('lua.generated', () => {
  it('has a constant for every .lua script', () => {
    expect(luaFiles.length).toBeGreaterThan(0);
    expect(Object.keys(generated).sort()).toEqual(luaFiles.map(constantName));
  });

  it.each(luaFiles)('%s matches its generated constant byte for byte', async (file) => {
    const source = await readFile(path.join(luaDir, file), 'utf8');
    expect((generated as Record<string, string>)[constantName(file)]).toBe(source);
  });
});
