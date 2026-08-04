import js from '@eslint/js';
import globals from 'globals';
import tseslint from 'typescript-eslint';
import { defineConfig, globalIgnores } from 'eslint/config';

export default defineConfig([
  // loadtest/ is a separate JVM project with a small TS harness beside it. It is
  // not part of the published package and is not in tsconfig's include, so the
  // type-aware rules here have nothing to work with.
  globalIgnores(['dist/**', 'coverage/**', 'src/lua.generated.ts', 'loadtest/**']),
  { files: ['**/*.{js,mjs,cjs,ts}'], plugins: { js }, extends: ['js/recommended'] },
  { files: ['**/*.{js,mjs,cjs,ts}'], languageOptions: { globals: globals.node } },
  tseslint.configs.recommended,
  {
    files: ['**/*.ts'],
    rules: {
      // A queue library swallows errors on purpose in places (registry writes,
      // on_dlq callbacks, teardown). Empty catches still have to say why.
      'no-empty': ['error', { allowEmptyCatch: false }],
      '@typescript-eslint/no-unused-vars': ['error', { argsIgnorePattern: '^_' }],
      // `declare namespace` emits nothing at runtime, and it is the shape the
      // vendored Standard Schema spec uses for its sub-types. Value namespaces
      // stay banned.
      '@typescript-eslint/no-namespace': ['error', { allowDeclarations: true }],
    },
  },
]);
