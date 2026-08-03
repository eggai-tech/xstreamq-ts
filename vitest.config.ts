import { defineConfig } from 'vitest/config';

// Node, not Bun — this library lives exactly where the two runtimes differ
// (socket teardown, timers, shutdown ordering) and it ships to Node users.
// See DECISIONS #10.
export default defineConfig({
  test: {
    globals: true,
    environment: 'node',
    include: ['tests/**/*.test.ts'],
    exclude: ['node_modules', 'dist'],
    // Integration tests talk to one real Redis and share key space; running the
    // files in parallel would have them stepping on each other's streams.
    fileParallelism: false,
    // The registry is a fixed key with no TTL, so it is the one thing that
    // survives a run. Cleared once at the end rather than per file.
    globalSetup: ['tests/helpers/teardown.ts'],
    coverage: {
      provider: 'v8',
      reporter: ['text', 'lcov'],
      include: ['src/**/*.ts'],
      exclude: ['src/lua.generated.ts'],
    },
  },
});
