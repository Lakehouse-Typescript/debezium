/// <reference lib="esnext.disposable" preserve="true" />
import { optionalDependency } from '../core/optional-dependency.js';
import type { S3Client, S3ClientConfig } from '@aws-sdk/client-s3';
import { ConnectDataError } from '../connect/data.js';
import type {
  OversizedRecord,
  OversizedRecordReference,
} from './enforce-record-size.js';

const optionalAwsSdkClientS3 = optionalDependency<typeof import('@aws-sdk/client-s3')>('@aws-sdk/client-s3');

/** Stores complete claim-check payloads in Amazon S3. */
export class S3OversizedRecordStorage {
  private readonly bucket: string;
  private readonly prefix: string;
  private readonly client: S3Client;
  private closed = false;

  constructor(config: Readonly<Record<string, string>>) {
    const basePath = required(config['base.path'], 'base.path');
    const region = required(config.region, 'region');
    const { bucket, prefix } = parseBasePath(basePath);
    const endpoint = optional(config.endpoint);
    if (endpoint !== undefined) validateEndpoint(endpoint);
    const accessKeyId = optional(config['access.key.id']);
    const secretAccessKey = optional(config['secret.access.key']);
    const forcePathStyle = parseBoolean(config['force.path.style'], false, 'force.path.style');
    const clientOptions: S3ClientConfig = {
      region,
      ...(endpoint === undefined ? {} : { endpoint, forcePathStyle: true }),
      ...(endpoint === undefined ? { forcePathStyle } : {}),
      ...(accessKeyId === undefined || secretAccessKey === undefined ? {} : {
        credentials: { accessKeyId, secretAccessKey },
      }),
    };
    this.bucket = bucket;
    this.prefix = prefix;
    this.client = new optionalAwsSdkClientS3.S3Client(clientOptions);
  }

  write(_record: OversizedRecord): OversizedRecordReference {
    throw new ConnectDataError('S3 claim-check storage requires TransformationChain.applyAsync');
  }

  async writeAsync(record: OversizedRecord): Promise<OversizedRecordReference> {
    if (this.closed) throw new ConnectDataError('S3 claim-check storage is closed');
    const objectKey = this.prefix + record.key;
    const uri = s3ObjectUri(this.bucket, objectKey);
    try {
      await this.client.send(new optionalAwsSdkClientS3.PutObjectCommand({
        Bucket: this.bucket,
        Key: objectKey,
        Body: record.payload,
        ContentLength: record.payload.byteLength,
        ContentType: record.contentType,
      }));
    } catch (error) {
      throw new ConnectDataError(`Failed to store oversized record at ${uri}`, { cause: error });
    }
    return Object.freeze({ storage: 's3', uri, sizeBytes: record.payload.byteLength });
  }

  close(): void {
    if (this.closed) return;
    this.closed = true;
    this.client.destroy();
  }

  [Symbol.dispose](): void {
    this.close();
  }
}

function parseBasePath(value: string): Readonly<{ bucket: string; prefix: string }> {
  let basePath: URL;
  try {
    basePath = new URL(value);
  } catch (error) {
    throw new ConnectDataError("base.path must be an S3 URI in the form s3://bucket/optional-prefix", { cause: error });
  }
  if (basePath.protocol !== 's3:' || basePath.hostname.length === 0 || basePath.username.length > 0 ||
    basePath.password.length > 0 || basePath.port.length > 0 || basePath.search.length > 0 || basePath.hash.length > 0) {
    throw new ConnectDataError('base.path must be an S3 URI in the form s3://bucket/optional-prefix');
  }
  const path = decodePath(basePath.pathname);
  const prefix = path === '' || path === '/' ? '' : `${path.replace(/^\/+/, '').replace(/\/+$/, '')}/`;
  return { bucket: basePath.hostname, prefix };
}

function decodePath(value: string): string {
  try {
    return decodeURIComponent(value);
  } catch (error) {
    throw new ConnectDataError('base.path contains an invalid percent-encoded path', { cause: error });
  }
}

function s3ObjectUri(bucket: string, objectKey: string): URL {
  const encodedKey = objectKey.split('/').map((part) => encodeURIComponent(part)).join('/');
  return new URL(`s3://${bucket}/${encodedKey}`);
}

function required(value: string | undefined, name: string): string {
  const result = optional(value);
  if (result === undefined) throw new ConnectDataError(`Configuration '${name}' is required for S3 claim-check storage`);
  return result;
}

function optional(value: string | undefined): string | undefined {
  return value === undefined || value.trim().length === 0 ? undefined : value.trim();
}

function validateEndpoint(value: string): void {
  let endpoint: URL;
  try {
    endpoint = new URL(value);
  } catch (error) {
    throw new ConnectDataError('endpoint must be an absolute HTTP or HTTPS URL', { cause: error });
  }
  if (!['http:', 'https:'].includes(endpoint.protocol)) {
    throw new ConnectDataError('endpoint must use HTTP or HTTPS');
  }
}

function parseBoolean(value: string | undefined, defaultValue: boolean, name: string): boolean {
  if (value === undefined) return defaultValue;
  const normalized = value.trim().toLowerCase();
  if (normalized === 'true') return true;
  if (normalized === 'false') return false;
  throw new ConnectDataError(`${name} must be true or false`);
}
