/**
 * TypeScript / JSDoc definitions for Siroq embedded JavaScript processors (goja).
 * Place `/// <reference path="./siroq.d.ts" />` at the top of your script for IDE autocompletion.
 */
interface SiroqExchange {
  /** Current W3C / Siroq correlation ID (X-Siroq-Correlation-Id). */
  readonly correlationId: string;

  /** Returns the current message body as a UTF-8 string. */
  body(): string;

  /** Parses the current message body as JSON and returns the resulting value. */
  json<T = any>(): T;

  /** Sets the message body (objects are JSON-serialized automatically). */
  setBody(value: string | Record<string, any> | any[]): void;

  /** Serializes value as JSON into the body and sets Content-Type: application/json if absent. */
  setJson(value: any): void;

  /** Reads a message header by name, or null if absent. */
  header(name: string): string | null;

  /** Returns a shallow copy of all message headers. */
  headers(): Record<string, any>;

  /** Sets a message header. */
  setHeader(name: string, value: any): void;

  /** Removes a message header. */
  removeHeader(name: string): void;

  /** Reads an exchange-scoped property. */
  property(name: string): any;

  /** Sets an exchange-scoped property. */
  setProperty(name: string, value: any): void;

  /** Resolves a non-secret Siroq configuration property (mediation scope then global). */
  prop(key: string): string | null;

  /** Resolves a Siroq secret explicitly declared in mediation.yaml spec.requiredSecrets. */
  secret(key: string): string | null;

  /** Cleanly halts further route processing without raising an error. */
  stop(): void;

  /** Emits a structured log message attached to the mediation and script. */
  log(...args: any[]): void;
}
