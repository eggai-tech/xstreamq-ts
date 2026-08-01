/**
 * Timing helpers that cooperate with shutdown.
 *
 * A bare `setTimeout` promise cannot be interrupted, so a background loop that
 * sleeps between retries would keep a `stop()` waiting for the full delay. Every
 * sleep here takes a signal.
 */

/** Sleep, waking early (and cleanly) if the signal aborts. */
export const sleep = (ms: number, signal?: AbortSignal): Promise<void> =>
  new Promise((resolve) => {
    if (signal?.aborted === true) {
      resolve();
      return;
    }

    const done = (): void => {
      clearTimeout(timer);
      signal?.removeEventListener('abort', done);
      resolve();
    };

    const timer = setTimeout(done, ms);
    // Never hold the process open for a sleep — a pending retry backoff must not
    // be the reason `node index.js` refuses to exit.
    timer.unref?.();
    signal?.addEventListener('abort', done, { once: true });
  });

/**
 * Wait for `promise`, giving up after `ms`.
 *
 * Returns whether it finished in time. It does **not** cancel the promise —
 * nothing in JavaScript can — so the caller decides what to do with work that
 * overran. A rejection counts as finishing: the caller is asking "is it still
 * running?", not "did it succeed?".
 */
export const finishesWithin = async (promise: Promise<unknown>, ms: number): Promise<boolean> => {
  let timer: ReturnType<typeof setTimeout> | undefined;
  const timeout = new Promise<false>((resolve) => {
    timer = setTimeout(() => resolve(false), ms);
    timer.unref?.();
  });

  try {
    return await Promise.race([
      promise.then(
        () => true,
        () => true,
      ),
      timeout,
    ]);
  } finally {
    clearTimeout(timer);
  }
};
