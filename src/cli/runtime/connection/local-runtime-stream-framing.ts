import { Buffer } from 'node:buffer'
import { randomUUID } from 'node:crypto'
import type { Socket } from 'node:net'
import {
  findTransport,
  type RuntimeMetadata
} from '../../../shared/remote-runtime/bootstrap/runtime-bootstrap'
import {
  isKeepaliveFrame,
  RuntimeRpcEnvelopeSchema,
  type ExpectedRuntimeSource,
  type RuntimeRpcResponse
} from '../../../shared/remote-runtime/rpc/runtime-rpc-envelope'
import { MAX_LOCAL_RUNTIME_RPC_MESSAGE_BYTES } from '../../../shared/remote-runtime/rpc/local-runtime-rpc-limits'
import { daemonSocketDirIsTrusted } from '../../../main/daemon/endpoint/publication/daemon-socket-endpoint-path'
import { RuntimeClientError } from './types'

// Allow large serialized scrollback frames while keeping line memory bounded.
export const MAX_LOCAL_STREAM_INBOUND_LINE_BYTES = 16 * 1024 * 1024
const DEFAULT_STREAM_REQUEST_TIMEOUT_MS = 15_000

export type PendingLocalStreamRequest = {
  resolve: (response: RuntimeRpcResponse<unknown>) => void
  reject: (error: Error) => void
  timer: ReturnType<typeof setTimeout>
}

export type ParsedLocalStreamLine =
  | { kind: 'keepalive' }
  | { kind: 'response'; response: RuntimeRpcResponse<unknown> }
  | { kind: 'error'; error: RuntimeClientError }

export function resolveLocalStreamEndpoint(metadata: RuntimeMetadata): string {
  const transport = findTransport(metadata, 'unix', 'named-pipe')
  if (!transport) {
    throw new RuntimeClientError(
      'runtime_unavailable',
      'No compatible transport found in Orca runtime metadata.'
    )
  }
  // A relocated socket lives in shared /tmp; never send the auth token to a planted listener.
  if (transport.kind === 'unix' && !daemonSocketDirIsTrusted(transport.endpoint)) {
    throw new RuntimeClientError(
      'runtime_unavailable',
      'Orca runtime socket directory is not private to this user.'
    )
  }
  return transport.endpoint
}

export function serializeLocalStreamPayload(payload: Record<string, unknown>): string {
  const serialized = `${JSON.stringify(payload)}\n`
  if (Buffer.byteLength(serialized, 'utf8') > MAX_LOCAL_RUNTIME_RPC_MESSAGE_BYTES) {
    throw new RuntimeClientError(
      'invalid_argument',
      `The serialized runtime request exceeds the ${MAX_LOCAL_RUNTIME_RPC_MESSAGE_BYTES}-byte local transport limit.`
    )
  }
  return serialized
}

export function parseLocalStreamLine(
  line: string,
  expectedRuntimeId: string
): ParsedLocalStreamLine {
  let raw: unknown
  try {
    raw = JSON.parse(line)
  } catch {
    return {
      kind: 'error',
      error: new RuntimeClientError(
        'invalid_runtime_response',
        'The Orca runtime returned an invalid response frame.'
      )
    }
  }
  if (isKeepaliveFrame(raw)) {
    return { kind: 'keepalive' }
  }
  const parsed = RuntimeRpcEnvelopeSchema.safeParse(raw)
  if (!parsed.success) {
    return {
      kind: 'error',
      error: new RuntimeClientError(
        'invalid_runtime_response',
        'The Orca runtime returned an invalid response frame.'
      )
    }
  }
  const frame = parsed.data
  if ('_keepalive' in frame) {
    return { kind: 'keepalive' }
  }
  if (frame._meta?.runtimeId && frame._meta.runtimeId !== expectedRuntimeId) {
    return {
      kind: 'error',
      error: new RuntimeClientError(
        'runtime_unavailable',
        'The Orca runtime changed while the stream was active.'
      )
    }
  }
  return { kind: 'response', response: frame }
}

export function createLocalStreamRequestSender(args: {
  socket: Socket
  metadata: RuntimeMetadata
  expectedRuntimeSource?: ExpectedRuntimeSource
  pending: Map<string, PendingLocalStreamRequest>
  isClosed: () => boolean
}) {
  const { socket, metadata, expectedRuntimeSource, pending, isClosed } = args
  return (
    reqMethod: string,
    reqParams: unknown,
    reqTimeoutMs = DEFAULT_STREAM_REQUEST_TIMEOUT_MS
  ): Promise<RuntimeRpcResponse<unknown>> => {
    if (isClosed() || socket.destroyed || !socket.writable) {
      return Promise.reject(
        new RuntimeClientError('runtime_unavailable', 'Local runtime stream is closed.')
      )
    }
    const id = randomUUID()
    let serialized: string
    try {
      serialized = serializeLocalStreamPayload({
        id,
        authToken: metadata.authToken,
        method: reqMethod,
        params: reqParams,
        expectedRuntimeSource
      })
    } catch (error) {
      return Promise.reject(error instanceof Error ? error : new Error(String(error)))
    }
    return new Promise((resolve, reject) => {
      const timer = setTimeout(() => {
        pending.delete(id)
        reject(
          new RuntimeClientError(
            'runtime_timeout',
            `Timed out waiting for Orca runtime response to ${reqMethod}.`
          )
        )
      }, reqTimeoutMs)
      pending.set(id, { resolve, reject, timer })
      try {
        socket.write(serialized)
      } catch (error) {
        clearTimeout(timer)
        pending.delete(id)
        reject(error instanceof Error ? error : new Error(String(error)))
      }
    })
  }
}
