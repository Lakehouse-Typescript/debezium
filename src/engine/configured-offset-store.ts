import type { ConnectorConfig, SourceOffset, SourcePartition } from '../connect/connector.js';
import { ConnectDataError } from '../connect/data.js';
import { MemorySourceOffsetStore, type SourceOffsetEntry, type SourceOffsetStore } from '../connect/offset-store.js';
import { createKafkaConnectSourceOffsetStoreFactory } from '../connect/offset-store-provider.js';

/** Returns the store that the `offset.storage` properties select, or one in memory when there are none. */
export function offsetStoreFromConfig(config: ConnectorConfig): SourceOffsetStore {
  const storage = config['offset.storage'] ?? (config['offset.storage.file.filename'] === undefined ? undefined : 'file');
  if (storage === undefined) return new MemorySourceOffsetStore();
  const { name } = config;
  if (typeof name !== 'string' || name.trim().length === 0) {
    throw new ConnectDataError('Set name to use offset.storage; the offsets are stored under this name');
  }
  return new LazyOffsetStore(() => createKafkaConnectSourceOffsetStoreFactory({ ...config, 'offset.storage': storage })(name, config));
}

/** Opens a store when it is first used, because an engine is built synchronously. */
class LazyOffsetStore implements SourceOffsetStore {
  private opening: Promise<SourceOffsetStore> | null = null;

  constructor(private readonly open: () => Promise<SourceOffsetStore>) {}

  async getOffset(partition: SourcePartition): Promise<SourceOffset | null> {
    return (await this.store()).getOffset(partition);
  }

  async getOffsets(): Promise<readonly SourceOffsetEntry[]> {
    return (await this.store()).getOffsets();
  }

  async commit(partition: SourcePartition, offset: SourceOffset): Promise<void> {
    await (await this.store()).commit(partition, offset);
  }

  async commitBatch(entries: readonly SourceOffsetEntry[]): Promise<void> {
    await (await this.store()).commitBatch(entries);
  }

  async replaceOffsets(entries: readonly SourceOffsetEntry[]): Promise<void> {
    await (await this.store()).replaceOffsets(entries);
  }

  async close(): Promise<void> {
    // A store that could not be opened has already failed the run.
    const store = await this.opening?.catch(() => null);
    await store?.close();
  }

  private store(): Promise<SourceOffsetStore> {
    this.opening ??= this.open();
    return this.opening;
  }
}
