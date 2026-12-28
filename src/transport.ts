import { fileURLToPath } from 'node:url';
import { timingSafeEqual } from 'node:crypto';
import { loadSync } from '@grpc/proto-loader';
import { Metadata, status, type ServiceError, type ServiceDefinition } from '@grpc/grpc-js';
import { invalid, ZerobusError, failure, statuses, type ZerobusErrorCode } from './errors.js';

export interface WireBatch {
  target: string;
  idempotencyKey: string;
  rowsJson: Buffer;
}
export const service = loadSync(fileURLToPath(new URL('../proto/zerobus.proto', import.meta.url)), {
  defaults: true,
})['zerobus.v1.Ingest'] as ServiceDefinition;

export function tokenHeader(token: string) {
  if (typeof token !== 'string' || !/^[!-~]{1,4096}$/.test(token))
    invalid('Supply a bearer token containing printable ASCII characters.');
  return 'Bearer ' + token;
}
export function authenticate(expected: string, received: unknown) {
  if (typeof received === 'string') {
    const a = Buffer.from(received);
    const b = Buffer.from(expected);
    if (a.length === b.length && timingSafeEqual(a, b)) return;
  }
  throw new ZerobusError('UNAUTHENTICATED', 'Supply a valid bearer token.');
}
const codes: Record<ZerobusErrorCode, status> = {
  INVALID_ARGUMENT: status.INVALID_ARGUMENT,
  UNAUTHENTICATED: status.UNAUTHENTICATED,
  UNKNOWN_TARGET: status.NOT_FOUND,
  KEY_CONFLICT: status.ALREADY_EXISTS,
  CHECKPOINT_BUSY: status.FAILED_PRECONDITION,
  TARGET_CHANGED: status.FAILED_PRECONDITION,
  TOO_LARGE: status.RESOURCE_EXHAUSTED,
  OVERLOADED: status.RESOURCE_EXHAUSTED,
  UNAVAILABLE: status.UNAVAILABLE,
  CLOSED: status.UNAVAILABLE,
};
export function rpcFailure(error: unknown): ServiceError {
  const { code, message } = failure(error);
  const metadata = new Metadata();
  metadata.set('zerobus-code', code);
  return Object.assign(new Error(message), { code: codes[code], details: message, metadata });
}

export function remoteFailure(code: unknown, message: unknown, cause?: unknown) {
  if (typeof code === 'string' && Object.hasOwn(statuses, code) && typeof message === 'string')
    return new ZerobusError(code as ZerobusErrorCode, message, { cause });
  return new ZerobusError('UNAVAILABLE', 'Ingestion interrupted. Retry with the same key.', { cause });
}
export function serviceFailure(error: ServiceError) {
  const code = error.metadata?.get('zerobus-code')[0];
  return remoteFailure(
    code ?? (error.code === status.RESOURCE_EXHAUSTED ? 'TOO_LARGE' : undefined),
    error.details,
    error,
  );
}
