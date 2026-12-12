import type { ConnectRecord } from '../connect/record.js';
import type { Transformation } from '../connect/transforms.js';

/** Drops records selected by a predicate condition in the transformation chain. */
export class Filter<R extends ConnectRecord<R>> implements Transformation<R> {
  constructor(config: Readonly<Record<string, unknown>> = {}) {
    this.configure(config);
  }

  configure(_config: Readonly<Record<string, unknown>>): void {}

  apply(_record: R): null {
    return null;
  }

  close(): void {}
}
