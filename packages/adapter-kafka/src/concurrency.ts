export type ConcurrencyLimiter = <T>(fn: () => Promise<T> | T) => Promise<T>;

/**
 * Zero-dependency bounded-concurrency task runner (equivalent to `p-limit`).
 * Ensures at most `concurrency` async tasks execute simultaneously in FIFO order.
 */
export function createConcurrencyLimiter(concurrency: number): ConcurrencyLimiter {
  if (!Number.isFinite(concurrency) || concurrency < 1) {
    throw new RangeError(`Concurrency must be a finite number >= 1, received ${concurrency}`);
  }

  const maxActive = Math.floor(concurrency);
  let activeCount = 0;
  const queue: Array<() => void> = [];

  const next = (): void => {
    if (activeCount >= maxActive) {
      return;
    }
    const runNext = queue.shift();
    if (runNext) {
      runNext();
    }
  };

  return <T>(fn: () => Promise<T> | T): Promise<T> => {
    return new Promise<T>((resolve, reject) => {
      const execute = (): void => {
        activeCount += 1;
        Promise.resolve()
          .then(fn)
          .then(resolve, reject)
          .finally(() => {
            activeCount -= 1;
            next();
          });
      };

      if (activeCount < maxActive) {
        execute();
      } else {
        queue.push(execute);
      }
    });
  };
}
