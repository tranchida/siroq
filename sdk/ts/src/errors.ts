/**
 * Base error class for all Siroq SDK errors.
 */
export class SiroqError extends Error {
  constructor(message: string, options?: ErrorOptions) {
    super(message, options);
    this.name = "SiroqError";
  }
}

/**
 * Raised when client-side canonical envelope validation or Zod schema validation fails
 * before any network I/O is attempted (or when decoding/validating a typed response).
 */
export class ValidationError extends SiroqError {
  constructor(message: string, options?: ErrorOptions) {
    super(message, options);
    this.name = "ValidationError";
  }
}

/**
 * Thrown by a Subscribe handler to indicate a non-retryable processing failure.
 * The SDK sends NackMessage{ term: true } so the Siroq Gateway routes the message
 * directly to SIROQ_DLQ and terminates redelivery.
 */
export class PermanentError extends SiroqError {
  constructor(message: string, options?: ErrorOptions) {
    super(message, options);
    this.name = "PermanentError";
  }
}
