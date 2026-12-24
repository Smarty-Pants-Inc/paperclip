import { createHash, randomUUID } from 'node:crypto';
import { createServer } from 'node:http';

/** Adapted from the real-SDK loopback fixture in managed-cloud-prerequisites.test.ts.
 * Small owned objects only; no provider credentials/IAM/durability qualification. */
export function createMaintenanceS3Boundary(options?: { workspaceSnapshots?: boolean; beforeGet?: (key: string) => Promise<void>;
  beforeHead?: (key: string) => Promise<void>;
  /** With workspaceSnapshots: keep every version of a key, as a bucket with versioning does. Oldest first. */
  versioned?: boolean;
  /** The store has done the delete and has not answered yet. */
  afterDelete?: (key: string) => Promise<void>;
  /** Answers a deletion with this status instead of doing it. */ refuseDelete?: () => 403 | 503 | undefined }) {
  type StoredObject = { bytes: Buffer; etag: string; contentType: string; versionId?: string };
  const objects = new Map<string, StoredObject>();
  const versions = new Map<string, Array<{ versionId: string; object: StoredObject | null }>>();
  const addVersion = (key: string, object: StoredObject | null) => {
    const versionId = `v${randomUUID()}`;
    versions.set(key, [...versions.get(key) ?? [], { versionId, object: object && Object.assign(object, { versionId }) }]);
  };
  /** The newest version is what the key shows. A delete marker shows nothing. */
  const showNewest = (key: string) => {
    const newest = versions.get(key)?.at(-1)?.object;
    if (newest) objects.set(key, newest); else objects.delete(key);
  };
  const requests: Array<{ method: string; path: string; status: number }> = [];
  const errors: string[] = [];
  const xml = (text: string) => text.replaceAll('&', '&amp;').replaceAll('<', '&lt;').replaceAll('>', '&gt;');
  const server = createServer(async (req, res) => {
    const url = new URL(req.url!, 'http://fixture.invalid');
    const operation = { method: req.method!, path: url.pathname + url.search, status: 0 }; requests.push(operation);
    const reply = (status: number, body?: string | Buffer) => { operation.status = status; res.statusCode = status; res.end(body); };
    try {
      if (!url.pathname.startsWith('/maintenance-test/') && url.pathname !== '/maintenance-test') throw new Error('Unknown S3 fixture bucket');
      const key = decodeURIComponent(url.pathname.slice('/maintenance-test/'.length));
      if (req.method === 'GET' && ['/maintenance-test', '/maintenance-test/'].includes(url.pathname) && url.searchParams.get('list-type') === '2'
        && [...url.searchParams.keys()].every(key => ['list-type', 'prefix', 'max-keys', 'x-id'].includes(key))) {
        const keys = [...objects.keys()].filter(key => key.startsWith(url.searchParams.get('prefix') ?? '')).sort();
        if (keys.length > Math.min(1000, Number(url.searchParams.get('max-keys') ?? 1000))) throw new Error('Listing exceeds bounded single-page fixture');
        res.setHeader('content-type', 'application/xml');
        reply(200, `<ListBucketResult xmlns="http://s3.amazonaws.com/doc/2006-03-01/"><IsTruncated>false</IsTruncated>${keys.map(key => `<Contents><Key>${xml(key)}</Key><Size>${objects.get(key)!.bytes.length}</Size></Contents>`).join('')}</ListBucketResult>`); return;
      }
      // Retention lists unfinished uploads and deletes every version. This small-object bucket
      // has no multipart uploads and only the null version of each live key.
      if (options?.workspaceSnapshots && !key && req.method === 'GET' && url.searchParams.has('uploads')
        && [...url.searchParams.keys()].every(name => ['uploads', 'prefix', 'max-uploads', 'x-id'].includes(name))) {
        res.setHeader('content-type', 'application/xml');
        reply(200, '<ListMultipartUploadsResult><IsTruncated>false</IsTruncated></ListMultipartUploadsResult>'); return;
      }
      if (options?.workspaceSnapshots && !key && req.method === 'GET' && url.searchParams.has('versions')
        && [...url.searchParams.keys()].every(name => ['versions', 'prefix', 'max-keys', 'x-id'].includes(name))) {
        const keys = [...objects.keys()].filter(key => key.startsWith(url.searchParams.get('prefix') ?? '')).sort();
        if (keys.length > Math.min(1000, Number(url.searchParams.get('max-keys') ?? 1000))) throw new Error('Listing exceeds bounded single-page fixture');
        res.setHeader('content-type', 'application/xml');
        if (options.versioned) {
          reply(200, `<ListVersionsResult><IsTruncated>false</IsTruncated>${[...versions].filter(([key]) => key.startsWith(url.searchParams.get('prefix') ?? ''))
            .flatMap(([key, all]) => all.toReversed().map(({ versionId, object }) => { const tag = object ? 'Version' : 'DeleteMarker';
              return `<${tag}><Key>${xml(key)}</Key><VersionId>${versionId}</VersionId></${tag}>`; })).join('')}</ListVersionsResult>`); return;
        }
        reply(200, `<ListVersionsResult><IsTruncated>false</IsTruncated>${keys.map(key => `<Version><Key>${xml(key)}</Key><VersionId>null</VersionId></Version>`).join('')}</ListVersionsResult>`); return;
      }
      const versionId = url.searchParams.get('versionId');
      const deletesVersion = options?.workspaceSnapshots && req.method === 'DELETE' && (versionId === 'null' || options.versioned);
      if (!key || [...url.searchParams.keys()].some(name => name !== 'x-id' && !(deletesVersion && name === 'versionId'))) throw new Error('Unknown S3 fixture operation/query');
      if (req.method === 'PUT') {
        const chunks: Buffer[] = []; let length = 0;
        for await (const chunk of req) { length += chunk.length; if (length > 17 * 1024 * 1024) throw new Error('S3 fixture object too large'); chunks.push(Buffer.from(chunk)); }
        let bytes = Buffer.concat(chunks);
        if (req.headers['content-encoding'] === 'aws-chunked') bytes = decodeMaintenanceAwsChunks(bytes);
        else if (req.headers['content-encoding']) throw new Error('Unknown S3 fixture content framing');
        const decodedLength = req.headers['x-amz-decoded-content-length'];
        if (decodedLength !== undefined && Number(decodedLength) !== bytes.length) throw new Error('S3 decoded length mismatch');
        const previous = objects.get(key);
        if ((req.headers['if-none-match'] !== undefined && req.headers['if-none-match'] !== '*')
          || (req.headers['if-match'] !== undefined && typeof req.headers['if-match'] !== 'string')) throw new Error('Unknown conditional S3 request');
        if ((req.headers['if-none-match'] === '*' && previous) || (req.headers['if-match'] && previous?.etag !== req.headers['if-match'])) {
          res.setHeader('content-type', 'application/xml'); reply(412, '<Error><Code>PreconditionFailed</Code></Error>'); return;
        }
        const total = [...objects.values()].reduce((sum, object) => sum + object.bytes.length, 0) - (previous?.bytes.length ?? 0) + bytes.length;
        if (bytes.length > 16 * 1024 * 1024 || total > 256 * 1024 * 1024 || objects.size >= 2048) throw new Error('S3 fixture storage bound exceeded');
        const object: StoredObject = { bytes, etag: `"${createHash('md5').update(bytes).digest('hex')}"`, contentType: String(req.headers['content-type'] ?? 'application/octet-stream') };
        if (options?.versioned) { addVersion(key, object); res.setHeader('x-amz-version-id', object.versionId!); }
        objects.set(key, object); res.setHeader('ETag', object.etag); reply(200); return;
      }
      if (req.method === 'DELETE') {
        const refused = options?.refuseDelete?.();
        if (refused) { res.setHeader('content-type', 'application/xml'); reply(refused, `<Error><Code>${refused === 403 ? 'AccessDenied' : 'ServiceUnavailable'}</Code></Error>`); return; }
        if (options?.versioned) {
          if (versionId === null) addVersion(key, null);
          else versions.set(key, (versions.get(key) ?? []).filter(entry => entry.versionId !== versionId));
          showNewest(key);
        } else objects.delete(key);
        await options?.afterDelete?.(key);
        reply(204); return;
      }
      if (req.method !== 'GET' && req.method !== 'HEAD') throw new Error('Unknown S3 fixture method');
      await (req.method === 'GET' ? options?.beforeGet : options?.beforeHead)?.(key);
      const object = objects.get(key);
      if (!object) { res.setHeader('content-type', 'application/xml'); reply(404, req.method === 'GET' ? '<Error><Code>NoSuchKey</Code></Error>' : undefined); return; }
      if (req.headers.range && !options?.workspaceSnapshots) throw new Error('Range is outside this small-object fixture contract');
      res.setHeader('ETag', object.etag); res.setHeader('content-type', object.contentType);
      if (object.versionId) res.setHeader('x-amz-version-id', object.versionId);
      if (req.headers.range) {
        const range = /^bytes=(\d+)-(\d+)$/.exec(req.headers.range);
        if (!range || req.method !== 'GET') throw new Error('Unknown S3 fixture range');
        const start = Number(range[1]), end = Math.min(Number(range[2]), object.bytes.length - 1);
        if (start > end) { reply(416); return; }
        res.setHeader('content-range', `bytes ${start}-${end}/${object.bytes.length}`);
        res.setHeader('content-length', end - start + 1);
        reply(206, object.bytes.subarray(start, end + 1)); return;
      }
      res.setHeader('content-length', object.bytes.length);
      reply(200, req.method === 'GET' ? object.bytes : undefined);
    } catch (error) {
      errors.push(`${req.method} ${url.pathname + url.search}: ${error instanceof Error ? error.message : String(error)}`);
      if (!res.headersSent) { res.setHeader('content-type', 'application/xml'); reply(501, '<Error><Code>NotImplemented</Code></Error>'); } else res.destroy();
    }
  });
  return { server, snapshot: () => ({ boundary: 'Actual AWS SDK HTTP; bounded in-memory S3 protocol fixture, no IAM/SigV4/provider durability proof', requests: requests.map(request => ({ ...request })), errors: [...errors],
    versions: [...versions].flatMap(([key, all]) => all.map(({ versionId, object }) => ({ key, versionId, marker: !object }))),
    objects: [...objects].map(([key, object]) => ({ key, bytes: object.bytes.length, sha256: createHash('sha256').update(object.bytes).digest('hex') })) }) };
}

/** Decode SDK checksum framing without pretending to validate provider signatures. */
export function decodeMaintenanceAwsChunks(wire: Buffer) {
  const chunks: Buffer[] = []; let offset = 0;
  while (offset < wire.length) {
    const end = wire.indexOf('\r\n', offset); if (end < 0) throw new Error('Malformed AWS chunk header');
    const header = wire.subarray(offset, end).toString('ascii');
    if (!/^[0-9a-f]+$/i.test(header)) throw new Error('Unknown AWS chunk extension');
    const length = Number.parseInt(header, 16); offset = end + 2;
    if (!Number.isSafeInteger(length) || length < 0 || offset + length + 2 > wire.length) throw new Error('Truncated AWS chunk');
    if (length === 0) {
      const trailers = wire.subarray(offset).toString('ascii');
      if (!/^(?:x-amz-checksum-[a-z0-9]+:[A-Za-z0-9+/=]+\r\n)*\r\n$/.test(trailers)) throw new Error('Unknown AWS checksum trailer');
      return Buffer.concat(chunks);
    }
    chunks.push(wire.subarray(offset, offset + length)); offset += length;
    if (wire.subarray(offset, offset + 2).toString('ascii') !== '\r\n') throw new Error('Malformed AWS chunk terminator'); offset += 2;
  }
  throw new Error('Missing AWS final chunk');
}
