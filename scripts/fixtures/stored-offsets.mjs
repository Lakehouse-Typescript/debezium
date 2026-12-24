import { JsonConverter, MemorySourceOffsetStore } from '../../dist/index.js';

const converter = new JsonConverter({ schemasEnable: false });

/** Returns an offset as the Kafka, Redis, and file stores do after a restart, which read every integer as a bigint. */
export function storedOffset(offset) {
  return offset === null ? null : converter.toConnectData('', converter.fromConnectData('', null, offset)).value;
}

export class StoredOffsetStore extends MemorySourceOffsetStore {
  async getOffset(partition) {
    return storedOffset(await super.getOffset(partition));
  }
}
