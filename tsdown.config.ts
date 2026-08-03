import { defineConfig } from 'tsdown';

// ESM + CJS dual publish (DECISIONS #13): a queue library gets embedded in
// whatever the user already has, which still includes plenty of CJS.
export default defineConfig([
  {
    entry: ['src/index.ts'],
    format: ['esm', 'cjs'],
    dts: true,
    clean: true,
    target: 'node20',
    // ioredis is a peer dependency (DECISIONS #3) — never bundle it.
    external: ['ioredis'],
  },
  // The CLI is ESM-only and has no types: it is an executable, not an import.
  // Building it separately keeps the dual-publish config above about the library.
  {
    entry: ['src/bin.ts'],
    format: ['esm'],
    dts: false,
    clean: false,
    target: 'node20',
    external: ['ioredis'],
  },
]);
