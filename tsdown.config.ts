import { defineConfig } from 'tsdown';

// ESM + CJS dual publish (DECISIONS #13): a queue library gets embedded in
// whatever the user already has, which still includes plenty of CJS.
export default defineConfig({
  entry: ['src/index.ts'],
  format: ['esm', 'cjs'],
  dts: true,
  clean: true,
  target: 'node20',
  // ioredis is a peer dependency (DECISIONS #3) — never bundle it.
  external: ['ioredis'],
});
