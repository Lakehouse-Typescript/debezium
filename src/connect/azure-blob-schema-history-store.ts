/// <reference lib="esnext.disposable" preserve="true" />
import { optionalDependency } from '../core/optional-dependency.js';

import type { BlobServiceClient } from '@azure/storage-blob';
import type { ConnectorConfig } from './connector.js';
import { ConnectDataError } from './data.js';
import {
  parseSchemaHistoryRecordValue,
  type SchemaHistoryRecord,
  type SchemaHistoryStore,
} from './schema-history.js';

const optionalAzureIdentity = optionalDependency<typeof import('@azure/identity')>('@azure/identity');
const optionalAzureStorageBlob = optionalDependency<typeof import('@azure/storage-blob')>('@azure/storage-blob');

export interface AzureBlobSchemaHistoryClient {
  ensureContainer(container: string): Promise<void>;
  downloadBlob(container: string, blobName: string): Promise<string | null>;
  uploadBlob(container: string, blobName: string, content: string): Promise<void>;
}

export interface AzureBlobSchemaHistoryStoreOptions {
  readonly container: string;
  readonly blobName: string;
  readonly connectionString?: string;
  readonly accountName?: string;
  readonly endpoint?: string;
  readonly client?: AzureBlobSchemaHistoryClient;
}

const CONFIG_PREFIX = 'schema.history.internal.azure.storage.';

/** Persists Java-compatible Debezium schema history records in one Azure Blob. */
export class AzureBlobSchemaHistoryStore implements SchemaHistoryStore {
  readonly container: string;
  readonly blobName: string;
  private readonly client: AzureBlobSchemaHistoryClient;
  private records: SchemaHistoryRecord[] | null = null;
  private loadOperation: Promise<readonly SchemaHistoryRecord[]> | null = null;
  private writes: Promise<void> = Promise.resolve();
  private closeOperation: Promise<void> | null = null;
  private closed = false;

  constructor(options: AzureBlobSchemaHistoryStoreOptions) {
    if (typeof options !== 'object' || options === null || Array.isArray(options)) {
      throw new ConnectDataError('Azure Blob schema history options must be an object');
    }
    this.container = requiredOption(options.container, 'container');
    this.blobName = requiredOption(options.blobName, 'blobName');

    if (options.client !== undefined) {
      this.client = options.client;
      return;
    }

    const connectionString = nonEmptyValue(options.connectionString);
    const accountName = nonEmptyValue(options.accountName);
    const endpoint = nonEmptyValue(options.endpoint);
    if (connectionString === undefined && accountName !== undefined && endpoint !== undefined) {
      throw new ConnectDataError('Configure either an Azure account name or blob endpoint when using Azure credentials');
    }
    if (connectionString === undefined && accountName === undefined && endpoint === undefined) {
      throw new ConnectDataError('Azure Blob schema history requires a connection string, account name, or endpoint');
    }

    const service = connectionString !== undefined
      ? optionalAzureStorageBlob.BlobServiceClient.fromConnectionString(connectionString)
      : new optionalAzureStorageBlob.BlobServiceClient(
        validateEndpoint(endpoint ?? `https://${accountName}.blob.core.windows.net`),
        new optionalAzureIdentity.DefaultAzureCredential(),
      );
    this.client = new AzureSdkBlobSchemaHistoryClient(service);
  }

  static fromConfig(config: ConnectorConfig): AzureBlobSchemaHistoryStore {
    return new AzureBlobSchemaHistoryStore({
      container: config[CONFIG_PREFIX + 'account.container.name'] ?? '',
      blobName: config['schema.history.internal.azure.storage.blob.name'] ?? '',
      ...(config[CONFIG_PREFIX + 'account.connectionstring'] === undefined ? {} : {
        connectionString: config[CONFIG_PREFIX + 'account.connectionstring'],
      }),
      ...(config[CONFIG_PREFIX + 'account.name'] === undefined ? {} : {
        accountName: config[CONFIG_PREFIX + 'account.name'],
      }),
      ...(config[CONFIG_PREFIX + 'account.blob.endpoint'] === undefined ? {} : {
        endpoint: config[CONFIG_PREFIX + 'account.blob.endpoint'],
      }),
    });
  }

  load(): Promise<readonly SchemaHistoryRecord[]> {
    this.assertOpen();
    if (this.records !== null) return Promise.resolve(Object.freeze([...this.records]));
    if (this.loadOperation !== null) return this.loadOperation;
    this.loadOperation = this.initialize();
    return this.loadOperation;
  }

  async append(record: SchemaHistoryRecord): Promise<void> {
    await this.load();
    this.assertOpen();
    const operation = this.writes.then(async () => {
      const line = JSON.stringify(record);
      if (line === undefined) throw new ConnectDataError('Schema history record cannot be serialized as JSON');
      const nextRecords = [...this.records!, record];
      const content = nextRecords.map((entry) => JSON.stringify(entry)).join('\n') + '\n';
      await this.client.uploadBlob(this.container, this.blobName, content);
      this.records = nextRecords;
    });
    this.writes = operation.then(() => undefined, () => undefined);
    await operation;
  }

  close(): Promise<void> {
    if (this.closeOperation !== null) return this.closeOperation;
    this.closed = true;
    this.closeOperation = (async () => {
      await this.loadOperation?.then(() => undefined, () => undefined);
      await this.writes;
    })();
    return this.closeOperation;
  }

  [Symbol.asyncDispose](): Promise<void> {
    return this.close();
  }

  private async initialize(): Promise<readonly SchemaHistoryRecord[]> {
    try {
      await this.client.ensureContainer(this.container);
      const content = await this.client.downloadBlob(this.container, this.blobName);
      const records = content === null ? [] : parseHistoryLines(content);
      this.records = records;
      return Object.freeze([...records]);
    } catch (error) {
      throw new ConnectDataError('Could not load schema history from Azure Blob Storage', { cause: error });
    }
  }

  private assertOpen(): void {
    if (this.closed) throw new ConnectDataError('Azure Blob schema history store is closed');
  }
}

class AzureSdkBlobSchemaHistoryClient implements AzureBlobSchemaHistoryClient {
  constructor(private readonly service: BlobServiceClient) {}

  async ensureContainer(container: string): Promise<void> {
    await this.service.getContainerClient(container).createIfNotExists();
  }

  async downloadBlob(container: string, blobName: string): Promise<string | null> {
    const blob = this.service.getContainerClient(container).getBlobClient(blobName);
    if (!await blob.exists()) return null;
    return (await blob.downloadToBuffer()).toString('utf8');
  }

  async uploadBlob(container: string, blobName: string, content: string): Promise<void> {
    const blob = this.service.getContainerClient(container).getBlockBlobClient(blobName);
    await blob.uploadData(Buffer.from(content, 'utf8'), {
      blobHTTPHeaders: { blobContentType: 'text/plain' },
    });
  }
}

function parseHistoryLines(content: string): SchemaHistoryRecord[] {
  const records: SchemaHistoryRecord[] = [];
  for (const [index, line] of content.split(/\r?\n/).entries()) {
    if (line.length === 0) continue;
    let value: unknown;
    try {
      value = JSON.parse(line);
    } catch (error) {
      throw new ConnectDataError(`Azure Blob schema history contains invalid JSON on line ${index + 1}`, { cause: error });
    }
    records.push(parseSchemaHistoryRecordValue(value, `Azure Blob history line ${index + 1}`));
  }
  return records;
}

function requiredOption(value: string, name: string): string {
  if (typeof value !== 'string' || value.trim().length === 0) {
    throw new ConnectDataError(`Azure Blob schema history ${name} must be a non-empty string`);
  }
  return value.trim();
}

function nonEmptyValue(value: string | undefined): string | undefined {
  return value === undefined || value.trim().length === 0 ? undefined : value;
}

function validateEndpoint(value: string): string {
  let endpoint: URL;
  try {
    endpoint = new URL(value);
  } catch (error) {
    throw new ConnectDataError('Azure Blob endpoint must be an absolute HTTP or HTTPS URL', { cause: error });
  }
  if (!['http:', 'https:'].includes(endpoint.protocol)) {
    throw new ConnectDataError('Azure Blob endpoint must use HTTP or HTTPS');
  }
  return endpoint.toString();
}
