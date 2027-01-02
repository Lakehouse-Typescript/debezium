/// <reference lib="esnext.disposable" preserve="true" />
import { optionalDependency } from '../core/optional-dependency.js';
import type { BucketLocationConstraint, S3Client, S3ClientConfig } from '@aws-sdk/client-s3';
import type { ConnectorConfig } from './connector.js';
import { ConnectDataError } from './data.js';
import {
  parseSchemaHistoryRecordValue,
  type SchemaHistoryRecord,
  type SchemaHistoryStore,
} from './schema-history.js';

const optionalAwsSdkClientS3 = optionalDependency<typeof import('@aws-sdk/client-s3')>('@aws-sdk/client-s3');

export interface S3SchemaHistoryClient {
  headBucket(bucket: string): Promise<void>;
  createBucket(bucket: string, region: string): Promise<void>;
  getObject(bucket: string, key: string): Promise<string | null>;
  putObject(bucket: string, key: string, body: string): Promise<void>;
  close(): void;
}

export interface S3SchemaHistoryStoreOptions {
  readonly region: string;
  readonly bucket: string;
  readonly objectName: string;
  readonly accessKeyId?: string;
  readonly secretAccessKey?: string;
  readonly endpoint?: string;
  readonly forcePathStyle?: boolean;
  readonly client?: S3SchemaHistoryClient;
}

const CONFIG_PREFIX = 'schema.history.internal.s3.';

/** Persists Java-compatible Debezium schema history records in one S3 object. */
export class S3SchemaHistoryStore implements SchemaHistoryStore {
  readonly bucket: string;
  readonly objectName: string;
  private readonly region: string;
  private readonly client: S3SchemaHistoryClient;
  private records: SchemaHistoryRecord[] | null = null;
  private loadOperation: Promise<readonly SchemaHistoryRecord[]> | null = null;
  private writes: Promise<void> = Promise.resolve();
  private closeOperation: Promise<void> | null = null;
  private closed = false;

  constructor(options: S3SchemaHistoryStoreOptions) {
    if (typeof options !== 'object' || options === null || Array.isArray(options)) {
      throw new ConnectDataError('S3 schema history options must be an object');
    }
    this.region = requiredOption(options.region, 'region');
    this.bucket = requiredOption(options.bucket, 'bucket');
    this.objectName = requiredOption(options.objectName, 'objectName');
    if ((options.accessKeyId === undefined) !== (options.secretAccessKey === undefined)) {
      throw new ConnectDataError('S3 schema history requires both accessKeyId and secretAccessKey');
    }
    if (options.accessKeyId !== undefined) requiredOption(options.accessKeyId, 'accessKeyId');
    if (options.secretAccessKey !== undefined) requiredOption(options.secretAccessKey, 'secretAccessKey');
    if (options.forcePathStyle !== undefined && typeof options.forcePathStyle !== 'boolean') {
      throw new ConnectDataError('S3 schema history forcePathStyle must be a boolean');
    }
    const endpoint = options.endpoint === undefined ? undefined : validateEndpoint(options.endpoint);
    const clientOptions: S3ClientConfig = {
      region: this.region,
      ...(endpoint === undefined ? {} : { endpoint }),
      forcePathStyle: options.forcePathStyle ?? false,
      ...(options.accessKeyId === undefined ? {} : {
        credentials: { accessKeyId: options.accessKeyId, secretAccessKey: options.secretAccessKey! },
      }),
    };
    this.client = options.client ?? new AwsS3SchemaHistoryClient(clientOptions);
  }

  static fromConfig(config: ConnectorConfig): S3SchemaHistoryStore {
    const region = config[CONFIG_PREFIX + 'region.name'];
    const bucket = config[CONFIG_PREFIX + 'bucket.name'];
    const objectName = config[CONFIG_PREFIX + 'object.name'];
    const accessKeyId = nonEmptyValue(config[CONFIG_PREFIX + 'access.key.id']);
    const secretAccessKey = nonEmptyValue(config[CONFIG_PREFIX + 'secret.access.key']);
    const endpoint = nonEmptyValue(config[CONFIG_PREFIX + 'endpoint']);
    const forcePathStyleValue = nonEmptyValue(config[CONFIG_PREFIX + 'forcePathStyle']);
    let forcePathStyle: boolean | undefined;
    if (forcePathStyleValue !== undefined) {
      if (forcePathStyleValue !== 'true' && forcePathStyleValue !== 'false') {
        throw new ConnectDataError(`${CONFIG_PREFIX}forcePathStyle must be true or false`);
      }
      forcePathStyle = forcePathStyleValue === 'true';
    }
    return new S3SchemaHistoryStore({
      region: region ?? '',
      bucket: bucket ?? '',
      objectName: objectName ?? '',
      ...(accessKeyId === undefined ? {} : { accessKeyId }),
      ...(secretAccessKey === undefined ? {} : { secretAccessKey }),
      ...(endpoint === undefined ? {} : { endpoint }),
      ...(forcePathStyle === undefined ? {} : { forcePathStyle }),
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
      const body = nextRecords.map((entry) => JSON.stringify(entry)).join('\n') + '\n';
      await this.client.putObject(this.bucket, this.objectName, body);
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
      this.client.close();
    })();
    return this.closeOperation;
  }

  [Symbol.asyncDispose](): Promise<void> {
    return this.close();
  }

  private async initialize(): Promise<readonly SchemaHistoryRecord[]> {
    try {
      try {
        await this.client.headBucket(this.bucket);
      } catch (error) {
        if (!isMissingBucket(error)) throw error;
        await this.client.createBucket(this.bucket, this.region);
      }

      const content = await this.client.getObject(this.bucket, this.objectName);
      const records = content === null ? [] : parseHistoryLines(content);
      this.records = records;
      return Object.freeze([...records]);
    } catch (error) {
      throw new ConnectDataError('Could not load schema history from S3', { cause: error });
    }
  }

  private assertOpen(): void {
    if (this.closed) throw new ConnectDataError('S3 schema history store is closed');
  }
}

class AwsS3SchemaHistoryClient implements S3SchemaHistoryClient {
  private readonly client: S3Client;

  constructor(options: S3ClientConfig) {
    this.client = new optionalAwsSdkClientS3.S3Client(options);
  }

  async headBucket(bucket: string): Promise<void> {
    await this.client.send(new optionalAwsSdkClientS3.HeadBucketCommand({ Bucket: bucket }));
  }

  async createBucket(bucket: string, region: string): Promise<void> {
    try {
      await this.client.send(new optionalAwsSdkClientS3.CreateBucketCommand({
        Bucket: bucket,
        ...(region === 'us-east-1' ? {} : {
          CreateBucketConfiguration: { LocationConstraint: region as BucketLocationConstraint },
        }),
      }));
    } catch (error) {
      if (errorName(error) !== 'BucketAlreadyOwnedByYou') throw error;
    }
  }

  async getObject(bucket: string, key: string): Promise<string | null> {
    try {
      const result = await this.client.send(new optionalAwsSdkClientS3.GetObjectCommand({ Bucket: bucket, Key: key }));
      return result.Body === undefined ? null : await result.Body.transformToString();
    } catch (error) {
      if (error instanceof optionalAwsSdkClientS3.NoSuchKey || (errorName(error) === 'NotFound' && httpStatus(error) === 404)) return null;
      throw error;
    }
  }

  async putObject(bucket: string, key: string, body: string): Promise<void> {
    await this.client.send(new optionalAwsSdkClientS3.PutObjectCommand({
      Bucket: bucket,
      Key: key,
      Body: body,
      ContentType: 'text/plain',
    }));
  }

  close(): void {
    this.client.destroy();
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
      throw new ConnectDataError(`S3 schema history contains invalid JSON on line ${index + 1}`, { cause: error });
    }
    records.push(parseSchemaHistoryRecordValue(value, `S3 history line ${index + 1}`));
  }
  return records;
}

function requiredOption(value: string, name: string): string {
  if (typeof value !== 'string' || value.trim().length === 0) {
    throw new ConnectDataError(`S3 schema history ${name} must be a non-empty string`);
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
    throw new ConnectDataError('S3 schema history endpoint must be an absolute HTTP or HTTPS URL', { cause: error });
  }
  if (!['http:', 'https:'].includes(endpoint.protocol)) {
    throw new ConnectDataError('S3 schema history endpoint must use HTTP or HTTPS');
  }
  return endpoint.toString();
}

function isMissingBucket(error: unknown): boolean {
  const name = errorName(error);
  return name === 'NoSuchBucket' || name === 'NotFound' || httpStatus(error) === 404;
}

function errorName(error: unknown): string | undefined {
  return typeof error === 'object' && error !== null && 'name' in error && typeof error.name === 'string'
    ? error.name
    : undefined;
}

function httpStatus(error: unknown): number | undefined {
  if (typeof error !== 'object' || error === null || !('$metadata' in error)) return undefined;
  const metadata = error.$metadata;
  return typeof metadata === 'object' && metadata !== null && 'httpStatusCode' in metadata &&
    typeof metadata.httpStatusCode === 'number'
    ? metadata.httpStatusCode
    : undefined;
}
