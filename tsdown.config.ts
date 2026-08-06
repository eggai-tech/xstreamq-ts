import { defineConfig } from 'tsdown';

// ESM + CJS dual publish (DECISIONS #13): a queue library gets embedded in
// whatever the user already has, which still includes plenty of CJS.
export default defineConfig([
  // The ESM build carries both entries so rolldown can code-split what they
  // share. The CLI imports the library, so building it separately emitted the
  // whole library twice — ~90kB of the tarball was a second copy of itself.
  {
    entry: ['src/index.ts', 'src/bin.ts'],
    format: ['esm'],
    dts: true,
    clean: true,
    target: 'node20',
    // ioredis is a peer dependency (DECISIONS #3) — never bundle it.
    external: ['ioredis'],
    // Name the shared chunk after the package. It is what a user sees in a
    // stack trace, and the default names it after whichever module led.
    outputOptions: { chunkFileNames: 'xstreamq-[hash].js' },
  },
  // CJS is library-only: the `bin` is ESM, and nothing `require`s a CLI.
  // `dts` here is what emits the `.d.cts` the `require` branch of `exports`
  // points at — without it, a CJS consumer resolves types to nothing.
  {
    entry: ['src/index.ts'],
    format: ['cjs'],
    dts: true,
    clean: false,
    target: 'node20',
    external: ['ioredis'],
  },
]);
