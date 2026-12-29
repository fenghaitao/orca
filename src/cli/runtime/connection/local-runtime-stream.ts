import { Buffer } from 'node:buffer'
import { randomUUID } from 'node:crypto'
import { createConnection } from 'node:net'
import type { RuntimeMetadata } from '../../../shared/remote-runtime/bootstrap/runtime-bootstrap'
import type {
  ExpectedRuntimeSource,
  RuntimeRpcResponse
} from '../../../shared/remote-runtime/rpc/runtime-rpc-envelope'
import { isConnectFailureCode } from './runtime-restart-wait'
import { runtimeAccessDeniedError } from './runtime-access-denied'
import { isProcessRunning } from './runtime-pid-liveness'
import { runtimeNotRunningError } from './runtime-restarting-error'
import { RuntimeClientError } from './types'
import {
  createLocalStreamRequestSender,
  MAX_LOCAL_STREAM_INBOUND_LINE_BYTES,
  parseLocalStreamLine,
  resolveLocalStreamEndpoint,
  serializeLocalStreamPayload,
  type PendingLocalStreamRequest
} from './local-runtime-stream-framing'

export type RuntimeStreamHandle = {
  requestId: string
  close: () => void
  sendRequest: (
    method: string,
    params: unknown,
    timeoutMs?: number
  ) => Promise<RuntimeRpcResponse<unknown>>
}

export type RuntimeStreamCallbacks<TResult = unknown> = {
  onEvent: (response: RuntimeRpcResponse<TResult>) => void
  onError: (error: Error) => void
  onClose?: () => void
}

export async function openLocalRuntimeStream(
  args: {
    metadata: RuntimeMetadata
    method: string
    params: unknown
    timeoutMs: number
    expectedRuntimeSource?: ExpectedRuntimeSource
    signal?: AbortSignal
  },
  callbacks: RuntimeStreamCallbacks<unknown>
): Promise<RuntimeStreamHandle> {
  const { metadata, method, params, timeoutMs, expectedRuntimeSource, signal } = args
  if (signal?.aborted) {
    throw new RuntimeClientError('runtime_unavailable', 'Stream aborted before connecting.')
  }
  const endpoint = resolveLocalStreamEndpoint(metadata)
  const requestId = randomUUID()
  const subscribeSerialized = serializeLocalStreamPayload({
    id: requestId,
    authToken: metadata.authToken,
    method,
    stream: true,
    params,
    expectedRuntimeSource
  })

  return await new Promise((resolve, reject) => {
    let connected = false
    let closed = false
    let lineSegments: string[] = []
    let retainedBytes = 0
    const pending = new Map<string, PendingLocalStreamRequest>()
    const socket = createConnection(endpoint)

    const finishClosed = (error: Error): void => {
      closed = true
      clearTimeout(connectTimer)
      signal?.removeEventListener('abort', onAbort)
      lineSegments = []
      retainedBytes = 0
      for (const entry of pending.values()) {
        clearTimeout(entry.timer)
        entry.reject(error)
      }
      pending.clear()
    }

    const close = (): void => {
      if (closed) {
        return
      }
      finishClosed(
        new RuntimeClientError(
          'runtime_unavailable',
          'Local runtime stream closed before the request completed.'
        )
      )
      socket.destroy()
    }

    const fail = (error: Error): void => {
      if (closed) {
        return
      }
      const wasConnected = connected
      finishClosed(error)
      socket.destroy()
      if (!wasConnected) {
        reject(error)
      } else {
        callbacks.onError(error)
      }
    }

    const onAbort = (): void => {
      if (!connected) {
        fail(new RuntimeClientError('runtime_unavailable', 'Stream aborted before connecting.'))
        return
      }
      close()
    }

    const sendRequest = createLocalStreamRequestSender({
      socket,
      metadata,
      expectedRuntimeSource,
      pending,
      isClosed: () => closed
    })

    const routeLine = (line: string): void => {
      const outcome = parseLocalStreamLine(line, metadata.runtimeId)
      if (outcome.kind === 'keepalive') {
        return
      }
      if (outcome.kind === 'error') {
        fail(outcome.error)
        return
      }
      const { response } = outcome
      if (response.id === requestId) {
        callbacks.onEvent(response)
        return
      }
      const inflight = pending.get(response.id)
      if (inflight) {
        pending.delete(response.id)
        clearTimeout(inflight.timer)
        inflight.resolve(response)
        return
      }
      fail(
        new RuntimeClientError(
          'invalid_runtime_response',
          'The Orca runtime returned a mismatched response id.'
        )
      )
    }

    const connectTimer = setTimeout(() => {
      fail(
        new RuntimeClientError('runtime_timeout', 'Timed out connecting to the local Orca runtime.')
      )
    }, timeoutMs)

    signal?.addEventListener('abort', onAbort, { once: true })
    socket.setEncoding('utf8')
    socket.setNoDelay(true)
    socket.once('error', (error: NodeJS.ErrnoException) => {
      if (!connected && isConnectFailureCode(error.code) && !isProcessRunning(metadata.pid)) {
        fail(runtimeNotRunningError())
        return
      }
      fail(
        runtimeAccessDeniedError(error) ??
          new RuntimeClientError('runtime_unavailable', 'This terminal could not connect to Orca.')
      )
    })
    socket.once('close', () => {
      if (closed) {
        return
      }
      const wasConnected = connected
      finishClosed(
        new RuntimeClientError('runtime_unavailable', 'Orca closed the connection unexpectedly.')
      )
      if (!wasConnected) {
        reject(
          new RuntimeClientError('runtime_unavailable', 'Orca closed the connection before ready.')
        )
      } else {
        callbacks.onClose?.()
      }
    })
    socket.on('data', (chunk: string) => {
      let cursor = 0
      while (cursor < chunk.length && !closed) {
        const newlineIndex = chunk.indexOf('\n', cursor)
        if (newlineIndex === -1) {
          const tail = chunk.slice(cursor)
          retainedBytes += Buffer.byteLength(tail, 'utf8')
          if (retainedBytes > MAX_LOCAL_STREAM_INBOUND_LINE_BYTES) {
            fail(
              new RuntimeClientError(
                'invalid_runtime_response',
                'The Orca runtime sent a stream frame exceeding the local limit.'
              )
            )
            return
          }
          lineSegments.push(tail)
          return
        }
        const segment = chunk.slice(cursor, newlineIndex)
        if (
          retainedBytes + Buffer.byteLength(segment, 'utf8') >
          MAX_LOCAL_STREAM_INBOUND_LINE_BYTES
        ) {
          fail(
            new RuntimeClientError(
              'invalid_runtime_response',
              'The Orca runtime sent a stream frame exceeding the local limit.'
            )
          )
          return
        }
        const line = lineSegments.length > 0 ? `${lineSegments.join('')}${segment}` : segment
        lineSegments = []
        retainedBytes = 0
        cursor = newlineIndex + 1
        if (line.trim().length > 0) {
          routeLine(line)
        }
      }
    })
    socket.once('connect', () => {
      if (closed) {
        return
      }
      connected = true
      clearTimeout(connectTimer)
      try {
        socket.write(subscribeSerialized)
      } catch (error) {
        fail(error instanceof Error ? error : new Error(String(error)))
        return
      }
      resolve({ requestId, close, sendRequest })
    })
  })
}
