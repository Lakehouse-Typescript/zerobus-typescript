export const statuses = {
  INVALID_ARGUMENT: 400,
  UNAUTHENTICATED: 401,
  UNKNOWN_TARGET: 404,
  KEY_CONFLICT: 409,
  CHECKPOINT_BUSY: 409,
  TARGET_CHANGED: 409,
  TOO_LARGE: 413,
  OVERLOADED: 429,
  UNAVAILABLE: 503,
  CLOSED: 503,
} as const;

export type ZerobusErrorCode = keyof typeof statuses;

export class ZerobusError extends Error {
  constructor(
    readonly code: ZerobusErrorCode,
    message: string,
    options?: ErrorOptions,
  ) {
    super(message, options);
    this.name = 'ZerobusError';
  }
  get status(): number {
    return statuses[this.code];
  }
  get retryable(): boolean {
    return this.code === 'OVERLOADED' || this.code === 'UNAVAILABLE';
  }
}

export function isZerobusError(error: unknown): error is ZerobusError {
  return (
    error instanceof Error &&
    error.name === 'ZerobusError' &&
    'code' in error &&
    typeof error.code === 'string' &&
    Object.hasOwn(statuses, error.code)
  );
}

export function invalid(message: string): never {
  throw new ZerobusError('INVALID_ARGUMENT', message);
}

export function bounded(value: number, name: string, min = 1, max = 2 ** 31 - 1) {
  if (!Number.isSafeInteger(value) || value < min || value > max)
    invalid(name + ' must be an integer from ' + min + ' through ' + max);
  return value;
}

export function failure(error: unknown) {
  return isZerobusError(error)
    ? error
    : new ZerobusError('UNAVAILABLE', 'Ingestion interrupted. Retry with the same key.', { cause: error });
}
