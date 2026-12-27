import type {
  JsonValue,
  PortCallContext,
  PortReadiness,
  PortWireError,
  PortWireReply,
  PortWireRequest,
  PortWireStreamEvent,
} from '@flektor-io/contracts';
import { FlektorPortError, normalizePortError } from '@flektor-io/contracts';
import type {
  PortReply,
  PortRequest,
  PortStreamEvent,
} from '@flektor-io/runtime/bridge';
import { Inject, Injectable } from '@nestjs/common';
import {
  BlobTransferStore,
  type PortBridgeServerHandler,
} from '@flektor-io/client';
import { FlektorPortManager } from './port-manager.js';
import type { FlektorModuleOptions } from './ports.js';
import { FLEKTOR_OPTIONS } from './tokens.js';
import type {
  BlobTransferAbort,
  BlobTransferAck,
  BlobTransferChunk,
  BlobTransferChunkRequest,
  BlobTransferCommand,
  BlobTransferComplete,
  BlobTransferEvent,
  BlobTransferResult,
  BlobTransferSession,
  BlobTransferStart,
} from '@flektor-io/client';

@Injectable()
export class FlektorPortBridgeHandler implements PortBridgeServerHandler {
  private readonly ports: FlektorPortManager;
  private readonly options: FlektorModuleOptions;
  readonly blobTransfer = new BlobTransferStore();

  constructor(
    @Inject(FlektorPortManager)
    ports: FlektorPortManager,
    @Inject(FLEKTOR_OPTIONS)
    options: FlektorModuleOptions,
  ) {
    this.ports = ports;
    this.options = options;
  }

  async authorize(
    token: string | undefined,
    context: PortCallContext,
  ): Promise<void> {
    const security = this.options.security;
    if (!security?.verifier && security?.mode !== 'authenticated') return;
    if (!security?.verifier || !token)
      throw new FlektorPortError({
        code: 'PORT_UNAUTHENTICATED',
        message: 'Port bridge identity is not valid',
        kind: 'terminal',
        terminal: true,
      });
    const value = token.replace(/^Bearer\s+/i, '');
    if (!value || !(await security.verifier(value, context)))
      throw new FlektorPortError({
        code: 'PORT_UNAUTHENTICATED',
        message: 'Port bridge identity is not valid',
        kind: 'terminal',
        terminal: true,
      });
  }

  sign(context: PortCallContext): Promise<string | undefined> {
    return Promise.resolve(this.options.security?.signer?.(context));
  }

  async invoke(request: PortWireRequest): Promise<PortWireReply> {
    try {
      const reply = await this.ports
        .bridge()
        .invoke(this.toLocalRequest(request));
      return this.toWireReply(reply);
    } catch (error) {
      return {
        ok: false,
        error: this.toWireError(normalizePortError(error)),
      };
    }
  }

  openStream(request: PortWireRequest): AsyncIterable<PortWireStreamEvent> {
    return this.stream(this.toLocalRequest(request));
  }

  readiness(): PortReadiness {
    return this.ports.readiness();
  }

  capabilities(): readonly string[] {
    return this.ports.capabilities();
  }

  durableCapabilities(): readonly string[] {
    return this.options.lifecycle?.requiredCapabilities ?? [];
  }

  health(): {
    ok: boolean;
    status: PortReadiness['phase'];
    reason: string | undefined;
  } {
    const readiness = this.ports.readiness();
    return {
      ok: readiness.ready,
      status: readiness.phase,
      reason: readiness.errors[0],
    };
  }

  beginBlobTransfer(start: BlobTransferStart): BlobTransferSession {
    return this.blobTransfer.begin(start);
  }

  uploadBlobChunk(chunk: BlobTransferChunk): BlobTransferAck {
    return this.blobTransfer.upload(chunk);
  }

  downloadBlobChunk(request: BlobTransferChunkRequest): BlobTransferChunk {
    return this.blobTransfer.download(request);
  }

  completeBlobTransfer(request: BlobTransferComplete): BlobTransferResult {
    return this.blobTransfer.complete(request);
  }

  abortBlobTransfer(request: BlobTransferAbort): void {
    this.blobTransfer.abort(request);
  }

  transferBlob(
    commands: AsyncIterable<BlobTransferCommand>,
    signal: AbortSignal,
  ): AsyncIterable<BlobTransferEvent> {
    return this.blobTransfer.transfer(commands, signal);
  }

  private async *stream(
    request: PortRequest,
  ): AsyncIterable<PortWireStreamEvent> {
    for await (const event of this.ports.bridge().openStream(request))
      yield this.toWireStreamEvent(event);
  }

  private toLocalRequest(request: PortWireRequest): PortRequest {
    const context: PortCallContext = {
      ...request.context,
      signal: request.signal ?? new AbortController().signal,
    };
    return { ...request, context };
  }

  private toWireReply(reply: PortReply): PortWireReply {
    return reply.ok
      ? reply
      : { ok: false, error: this.toWireError(reply.error) };
  }

  private toWireStreamEvent(event: PortStreamEvent): PortWireStreamEvent {
    if (event.type === 'error')
      return { type: 'error', error: this.toWireError(event.error) };
    return event;
  }

  private toWireError(
    error: ReturnType<typeof normalizePortError>,
  ): PortWireError {
    return {
      code: error.code,
      message: error.message,
      kind: error.kind,
      retryable: error.retryable,
      terminal: error.terminal,
      ...(error.details === undefined
        ? {}
        : { details: error.details as JsonValue }),
      ...(error.correlationId === undefined
        ? {}
        : { correlationId: error.correlationId }),
    };
  }
}
