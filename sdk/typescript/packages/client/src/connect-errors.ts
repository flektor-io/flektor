import { Code, ConnectError } from '@connectrpc/connect';
import { FlektorError } from '@flektor-io/core';
import { Buffer } from 'node:buffer';
import { RpcClientError } from './transport.js';

function semanticEnvelope(metadata: Headers): FlektorError | undefined {
  const encoded = metadata.get('flektor-error-bin');
  if (encoded === null) return undefined;
  try {
    const bytes = Uint8Array.from(atob(encoded), (character) =>
      character.charCodeAt(0),
    );
    const body = JSON.parse(new TextDecoder().decode(bytes)) as unknown;
    return FlektorError.fromEnvelope(body);
  } catch {
    return undefined;
  }
}

export function connectError(
  error: unknown,
  request?: unknown,
  responseMaxBytes = 8 * 1024 * 1024,
  streaming = false,
): RpcClientError {
  if (error instanceof ConnectError) {
    const envelope = semanticEnvelope(error.metadata);
    const responseStatus = Number(
      error.metadata.get('x-flektor-response-status'),
    );
    const transportStatus =
      Number.isInteger(responseStatus) && responseStatus > 0
        ? responseStatus
        : Number(error.code);
    if (envelope !== undefined)
      return withRequestIdentity(
        new RpcClientError(
          envelope.code,
          envelope.message,
          envelope.details,
          error.metadata,
          envelope.deliveryState,
          {
            scope: envelope.scope,
            contractVersion: envelope.contractVersion,
            ...(envelope.phase !== undefined ? { phase: envelope.phase } : {}),
            ...(envelope.node !== undefined ? { node: envelope.node } : {}),
            ...(envelope.correlationId !== undefined
              ? { correlationId: envelope.correlationId }
              : {}),
            ...(envelope.origin !== undefined
              ? { origin: envelope.origin }
              : {}),
            transportStatus,
            cause: error,
          },
        ),
        request,
      );
    const truncated = error.metadata.get('x-flektor-response-truncated');
    if (truncated === '1') {
      const diagnostic = error.metadata.get('x-flektor-response-diagnostic');
      const status = Number(error.metadata.get('x-flektor-response-status'));
      const message =
        diagnostic === null
          ? '[truncated] remote error response exceeded the configured diagnostic limit'
          : `[truncated] ${Buffer.from(diagnostic, 'base64').toString('utf8')}`;
      return withRequestIdentity(
        new RpcClientError(
          'TRANSPORT_ERROR',
          message,
          { truncated: true },
          error.metadata,
          'outcome_unknown',
          {
            ...(Number.isInteger(status) && status > 0
              ? { transportStatus: status }
              : {}),
            cause: error,
          },
        ),
        request,
      );
    }
    if (error.code === Code.ResourceExhausted) {
      return withRequestIdentity(
        new RpcClientError(
          streaming ? 'ENGINE_INVALID_RESPONSE' : 'RESPONSE_TOO_LARGE',
          streaming
            ? 'event stream message exceeded the configured size limit'
            : 'remote response exceeded the configured size limit',
          streaming ? undefined : { limitBytes: responseMaxBytes },
          error.metadata,
          'outcome_unknown',
          { cause: error },
        ),
        request,
      );
    }
    return withRequestIdentity(
      new RpcClientError(
        String(error.code),
        error.code === Code.Unauthenticated
          ? 'the server rejected the credentials of this connection'
          : 'RPC transport failed; delivery outcome is unknown',
        undefined,
        error.metadata,
        'outcome_unknown',
        { transportStatus: Number(error.code), cause: error },
      ),
      request,
    );
  }
  if (error instanceof RpcClientError) {
    return error.deliveryState === undefined
      ? withRequestIdentity(
          new RpcClientError(
            error.code,
            'RPC transport failed; delivery outcome is unknown',
            undefined,
            error.metadata,
            'outcome_unknown',
            { cause: error },
          ),
          request,
        )
      : withRequestIdentity(error, request);
  }
  return withRequestIdentity(
    new RpcClientError(
      'UNKNOWN',
      'RPC transport failed; delivery outcome is unknown',
      undefined,
      undefined,
      'outcome_unknown',
      { cause: error },
    ),
    request,
  );
}

export function notSentError(
  error: unknown,
  request?: unknown,
): RpcClientError {
  if (error instanceof RpcClientError)
    return withRequestIdentity(
      new RpcClientError(
        error.code,
        'RPC request could not be sent',
        undefined,
        undefined,
        'not_sent',
        { cause: error },
      ),
      request,
    );
  return withRequestIdentity(
    new RpcClientError(
      'UNKNOWN',
      'RPC request could not be sent',
      undefined,
      undefined,
      'not_sent',
      { cause: error },
    ),
    request,
  );
}

function withRequestIdentity(
  error: RpcClientError,
  request: unknown,
): RpcClientError {
  if (typeof request !== 'object' || request === null || Array.isArray(request))
    return error;
  const values = request as Record<string, unknown>;
  const details: Record<string, unknown> = { ...(error.details ?? {}) };
  let changed = false;
  const identityFields: ReadonlyArray<readonly [snake: string, camel: string]> =
    [
      ['request_id', 'requestId'],
      ['idempotency_key', 'idempotencyKey'],
      ['command_id', 'commandId'],
      ['event_id', 'eventId'],
    ];
  for (const [snake, camel] of identityFields) {
    const value = values[camel] ?? values[snake];
    if (
      typeof value === 'string' &&
      value.trim().length > 0 &&
      details[camel] === undefined
    ) {
      details[camel] = value;
      changed = true;
    }
  }
  if (!changed) return error;
  return new RpcClientError(
    error.code,
    error.message,
    details,
    error.metadata,
    error.deliveryState,
    {
      scope: error.scope,
      contractVersion: error.contractVersion,
      ...(error.phase !== undefined ? { phase: error.phase } : {}),
      ...(error.node !== undefined ? { node: error.node } : {}),
      ...(error.correlationId !== undefined
        ? { correlationId: error.correlationId }
        : {}),
      ...(error.origin !== undefined ? { origin: error.origin } : {}),
      ...(error.transportStatus !== undefined
        ? { transportStatus: error.transportStatus }
        : {}),
      cause: error.cause !== undefined ? error.cause : error,
    },
  );
}

export function isUnauthorized(error: RpcClientError): boolean {
  return error.code === '16' || error.code.toUpperCase() === 'UNAUTHENTICATED';
}
