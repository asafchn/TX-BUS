import { randomUUID } from 'node:crypto';

export type MemoryTxStatus = 'ACTIVE' | 'COMMITTING' | 'COMMITTED' | 'ROLLED_BACK';
export type MemoryTxHook = () => Promise<void> | void;

/**
 * In-memory transaction handle supporting atomic commit and rollback hooks
 * across outbox inserts, dead-letter transitions, and application state.
 */
export class MemoryTransaction {
  readonly id: string;
  private _status: MemoryTxStatus = 'ACTIVE';
  private readonly commitHooks: MemoryTxHook[] = [];
  private readonly rollbackHooks: MemoryTxHook[] = [];

  constructor(id: string = randomUUID()) {
    this.id = id;
  }

  get status(): MemoryTxStatus {
    return this._status;
  }

  isActive(): boolean {
    return this._status === 'ACTIVE';
  }

  assertActive(): void {
    if (this._status !== 'ACTIVE') {
      throw new Error(`MemoryTransaction "${this.id}" is ${this._status} and cannot accept operations`);
    }
  }

  onCommit(hook: MemoryTxHook): void {
    this.assertActive();
    this.commitHooks.push(hook);
  }

  onRollback(hook: MemoryTxHook): void {
    this.assertActive();
    this.rollbackHooks.push(hook);
  }

  /**
   * @internal Invoked by `MemoryDatabase.runInTx`.
   */
  async commit(): Promise<void> {
    this.assertActive();
    this._status = 'COMMITTING';
    for (const hook of this.commitHooks) {
      await hook();
    }
    this._status = 'COMMITTED';
  }

  /**
   * @internal Invoked by `MemoryDatabase.runInTx`.
   */
  async rollback(): Promise<void> {
    if (this._status === 'COMMITTED') {
      throw new Error(`MemoryTransaction "${this.id}" is already COMMITTED and cannot roll back`);
    }
    if (this._status === 'ROLLED_BACK') {
      return;
    }
    this._status = 'ROLLED_BACK';

    let firstError: unknown;
    let hasError = false;
    for (let i = this.rollbackHooks.length - 1; i >= 0; i -= 1) {
      const hook = this.rollbackHooks[i];
      if (!hook) {
        continue;
      }
      try {
        await hook();
      } catch (err) {
        if (!hasError) {
          hasError = true;
          firstError = err;
        }
      }
    }
    if (hasError) {
      throw firstError;
    }
  }
}

/**
 * Minimal in-memory transactional coordinator that mirrors SQL `BEGIN / COMMIT / ROLLBACK`
 * semantics for `MemoryOutboxStore`, `MemoryDeadLetterStore`, and user-registered tables.
 */
export class MemoryDatabase {
  async runInTx<TResult>(fn: (tx: MemoryTransaction) => Promise<TResult>): Promise<TResult> {
    const tx = new MemoryTransaction();
    try {
      const result = await fn(tx);
      await tx.commit();
      return result;
    } catch (err) {
      try {
        await tx.rollback();
      } catch {
        // Preserve the original failure that triggered rollback.
      }
      throw err;
    }
  }
}
