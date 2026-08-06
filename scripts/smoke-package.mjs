#!/usr/bin/env node
/**
 * Smoke-test the tarball npm would actually publish.
 *
 * The suite runs against `src/`. Everything between there and a user's
 * `node_modules` — the bundler, the `exports` map, the `bin` entry, the dual
 * ESM/CJS emit, the `files` list — is untested by it, and that is exactly the
 * layer that breaks quietly. A missing `.d.cts`, a `bin` pointing at a path the
 * tarball does not contain, or a CJS build that throws on `require` all pass
 * `bun run check` and fail on someone else's machine.
 *
 * So: pack, extract, and use the result the three ways a consumer can — import
 * it, require it, and run its executable.
 *
 * Zero dependencies and plain JS, like `gen-lua.mjs`: this has to run in the
 * `prepublishOnly` hook, where the only thing guaranteed to exist is node.
 */

import { execFileSync } from 'node:child_process';
import { existsSync, mkdtempSync, readdirSync, readFileSync, rmSync, symlinkSync } from 'node:fs';
import { tmpdir } from 'node:os';
import { join, dirname } from 'node:path';
import { fileURLToPath } from 'node:url';

const root = join(dirname(fileURLToPath(import.meta.url)), '..');
const pkg = JSON.parse(readFileSync(join(root, 'package.json'), 'utf8'));

const run = (command, args, options = {}) =>
  execFileSync(command, args, { encoding: 'utf8', stdio: 'pipe', ...options }).trim();

const failures = [];
const check = (label, fn) => {
  try {
    fn();
    console.log(`  ok   ${label}`);
  } catch (error) {
    failures.push(label);
    console.log(`  FAIL ${label}\n       ${error.message.split('\n')[0]}`);
  }
};

/** Every file path the manifest promises a consumer, from every field. */
const promisedPaths = () => {
  const paths = new Set();
  const walk = (value) => {
    if (typeof value === 'string') {
      if (value.startsWith('./')) paths.add(value.slice(2));
    } else if (value && typeof value === 'object') {
      for (const nested of Object.values(value)) walk(nested);
    }
  };

  walk(pkg.exports);
  walk(pkg.bin);
  for (const field of ['main', 'module', 'types']) walk(pkg[field]);
  return [...paths];
};

const workspace = mkdtempSync(join(tmpdir(), 'xstreamq-smoke-'));
try {
  console.log(`packing ${pkg.name}@${pkg.version}`);
  const tarball = run('npm', ['pack', '--pack-destination', workspace, '--silent'], { cwd: root }).split('\n').pop();

  run('tar', ['-xzf', join(workspace, tarball), '-C', workspace]);
  const installed = join(workspace, 'package');

  // ioredis is a peer dependency, so the tarball does not carry it. Borrowing the
  // repo's node_modules is what makes the extracted package resolvable at all.
  symlinkSync(join(root, 'node_modules'), join(installed, 'node_modules'), 'dir');

  console.log('\nthe manifest matches the tarball');
  for (const promised of promisedPaths()) {
    check(promised, () => {
      if (!existsSync(join(installed, promised))) throw new Error('not in the tarball');
    });
  }
  for (const file of ['README.md', 'LICENSE']) {
    check(file, () => {
      if (!existsSync(join(installed, file))) throw new Error('not in the tarball');
    });
  }

  console.log('\nthe package works the three ways it can be used');

  check('import (ESM)', () => {
    const script = `import('${installed}/dist/index.js').then((m) => {
      if (typeof m.XStreamQ !== 'function') throw new Error('XStreamQ is not exported');
      if (m.version !== ${JSON.stringify(pkg.version)}) throw new Error('version mismatch: ' + m.version);
      process.stdout.write('ok');
    })`;
    const out = run(process.execPath, ['-e', script], { cwd: installed });
    if (out !== 'ok') throw new Error(out);
  });

  check('require (CJS)', () => {
    const script = `const m = require('${installed}/dist/index.cjs');
      if (typeof m.XStreamQ !== 'function') throw new Error('XStreamQ is not exported');
      if (m.version !== ${JSON.stringify(pkg.version)}) throw new Error('version mismatch: ' + m.version);
      process.stdout.write('ok');`;
    const out = run(process.execPath, ['-e', script], { cwd: installed });
    if (out !== 'ok') throw new Error(out);
  });

  check('the bin runs and reports its version', () => {
    const binPath = join(installed, pkg.bin[pkg.name].replace('./', ''));
    const out = run(process.execPath, [binPath, '--version'], { cwd: installed });
    if (out !== pkg.version) throw new Error(`printed ${out}, expected ${pkg.version}`);
  });

  check('the bin has a shebang', () => {
    const binPath = join(installed, pkg.bin[pkg.name].replace('./', ''));
    if (!readFileSync(binPath, 'utf8').startsWith('#!')) throw new Error('no shebang; npx would not run it');
  });

  // The peer dependency must stay external: bundling a second ioredis would give
  // a consumer two clients sharing neither connections nor types.
  //
  // Scanned across every emitted file rather than the entry points, because code
  // splitting means the entry may be a re-export shim and the real import lives
  // in a shared chunk.
  check('ioredis stays external and is not bundled', () => {
    const artifacts = readdirSync(join(installed, 'dist')).filter((file) => /\.(js|cjs)$/.test(file));
    const sources = artifacts.map((file) => readFileSync(join(installed, 'dist', file), 'utf8'));

    if (!sources.some((source) => /(from|require\()\s*["']ioredis["']/.test(source))) {
      throw new Error('nothing imports ioredis; it may have been inlined');
    }
    // A telltale from ioredis's own source, which should never be in our output.
    const bundled = artifacts.filter((_, i) => sources[i].includes('Redis.prototype.sendCommand'));
    if (bundled.length > 0) throw new Error(`ioredis looks bundled into ${bundled.join(', ')}`);
  });

  // Code splitting emits chunks nothing in the manifest names, so `files` has to
  // carry the whole directory. Shipping an entry without its chunk is an import
  // that fails on the consumer's first require.
  check('every chunk an entry imports is in the tarball', () => {
    const dist = join(installed, 'dist');
    for (const file of readdirSync(dist).filter((name) => /\.(js|cjs)$/.test(name))) {
      const source = readFileSync(join(dist, file), 'utf8');
      for (const [, specifier] of source.matchAll(/(?:from|require\()\s*["'](\.\/[^"']+)["']/g)) {
        if (!existsSync(join(dist, specifier))) throw new Error(`${file} imports ${specifier}, which is missing`);
      }
    }
  });
} finally {
  rmSync(workspace, { recursive: true, force: true });
}

if (failures.length > 0) {
  console.error(`\n${failures.length} smoke check(s) failed; this tarball is not publishable`);
  process.exit(1);
}
console.log('\nthe tarball is publishable');
