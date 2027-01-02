/// <reference lib="esnext.disposable" preserve="true" />
import { ConnectDataError } from './data.js';
import type { ConnectRecord } from './record.js';
import type { RecordPredicate } from './predicates.js';

export interface Transformation<R extends ConnectRecord<R>> {
  configure(config: Readonly<Record<string, unknown>>): void;
  apply(record: R): R | null;
  applyAsync?(record: R): Promise<R | null>;
  close(): void | Promise<void>;
}

export class PredicateTransformation<R extends ConnectRecord<R>> implements Transformation<R> {
  constructor(
    private readonly transformation: Transformation<R>,
    private readonly predicate: RecordPredicate<R>,
    private readonly negate: boolean,
  ) {}

  configure(_config: Readonly<Record<string, unknown>>): void {}

  apply(record: R): R | null {
    const matches = this.predicate.test(record);
    if (typeof matches !== 'boolean') throw new ConnectDataError('Record predicates must return a boolean');
    return (this.negate ? !matches : matches) ? this.transformation.apply(record) : record;
  }

  async applyAsync(record: R): Promise<R | null> {
    const matches = this.predicate.test(record);
    if (typeof matches !== 'boolean') throw new ConnectDataError('Record predicates must return a boolean');
    if (!(this.negate ? !matches : matches)) return record;
    return this.transformation.applyAsync === undefined
      ? this.transformation.apply(record)
      : this.transformation.applyAsync(record);
  }

  async close(): Promise<void> {
    const errors: unknown[] = [];
    for (const close of [
      () => this.transformation.close(),
      () => this.predicate.close(),
    ]) {
      await Promise.resolve().then(close).catch((error: unknown) => errors.push(error));
    }
    if (errors.length > 0) throw new AggregateError(errors, 'Could not close predicate transformation stage');
  }

  [Symbol.asyncDispose](): Promise<void> {
    return this.close();
  }
}

export class TransformationChain<R extends ConnectRecord<R>> {
  readonly transformations: readonly Transformation<R>[];
  private closed = false;
  private closeOperation: Promise<void> | null = null;

  constructor(transformations: readonly Transformation<R>[]) {
    if (!Array.isArray(transformations)) throw new ConnectDataError('Transformation chain requires an array');
    this.transformations = Object.freeze([...transformations]);
  }

  apply(record: R): R | null {
    if (this.closed) throw new ConnectDataError('Transformation chain is closed');
    let current: R | null = record;
    for (const transformation of this.transformations) {
      if (current === null) return null;
      current = transformation.apply(current);
    }
    return current;
  }

  async applyAsync(record: R): Promise<R | null> {
    if (this.closed) throw new ConnectDataError('Transformation chain is closed');
    let current: R | null = record;
    for (const transformation of this.transformations) {
      if (current === null) return null;
      current = transformation.applyAsync === undefined
        ? transformation.apply(current)
        : await transformation.applyAsync(current);
    }
    return current;
  }

  close(): Promise<void> {
    if (this.closeOperation !== null) return this.closeOperation;
    this.closed = true;
    this.closeOperation = this.closeOnce();
    return this.closeOperation;
  }

  [Symbol.asyncDispose](): Promise<void> {
    return this.close();
  }

  private async closeOnce(): Promise<void> {
    const errors: unknown[] = [];
    for (const transformation of [...this.transformations].reverse()) {
      await Promise.resolve().then(() => transformation.close()).catch((error: unknown) => errors.push(error));
    }
    if (errors.length > 0) throw new AggregateError(errors, 'Could not close the transformation chain');
  }
}
