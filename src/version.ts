/**
 * The package version, in one place.
 *
 * Its own module so the CLI can print it without importing the whole public
 * surface, and so there is exactly one string to bump. Keep it in step with
 * `package.json`; `tests/unit/version.test.ts` fails if it drifts.
 */
export const version = '0.1.0';
