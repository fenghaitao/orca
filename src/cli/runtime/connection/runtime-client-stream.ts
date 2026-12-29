import type { PairedRuntimeConnection } from '../../../shared/remote-runtime/pairing/paired-runtime-connection'
import { readMetadata } from '../profile/metadata'
import { loadWebSocketTransport } from '../client-lazy-loaders'
import {
  openLocalRuntimeStream,
  type RuntimeStreamCallbacks,
  type RuntimeStreamHandle
} from './local-runtime-stream'
import type { RelayedWslRoute } from './relayed-wsl-route-id'
import type { RemoteRuntimeCompatGate } from './remote-runtime-compat-gate'
import type { RuntimeSourceFence } from './runtime-source-fence'
import { RuntimeClientError } from './types'

export async function openRuntimeClientStream(
  args: {
    remoteSelected: boolean
    relayed: RelayedWslRoute | null
    userDataPath: string
    runtimeSourceFence: RuntimeSourceFence
    resolveRemoteConnection: () => Promise<PairedRuntimeConnection | null>
    getRemoteCompat: () => Promise<RemoteRuntimeCompatGate>
    method: string
    params: unknown
    timeoutMs: number
    signal?: AbortSignal
  },
  callbacks: RuntimeStreamCallbacks<unknown>
): Promise<RuntimeStreamHandle> {
  if (args.relayed) {
    throw new RuntimeClientError(
      'invalid_argument',
      'Interactive terminal attach is not supported for relayed WSL hosts. Attach directly on the WSL host or use a directly paired server.'
    )
  }
  if (args.remoteSelected) {
    const [transport, remoteCompat] = await Promise.all([
      loadWebSocketTransport(),
      args.getRemoteCompat()
    ])
    const baseConnection = await args.resolveRemoteConnection()
    if (!baseConnection) {
      throw new RuntimeClientError(
        'runtime_unavailable',
        'No paired remote Orca connection is available for streaming.'
      )
    }
    const connection = remoteCompat.activeConnection(baseConnection)
    const subscription = await transport.subscribeWebSocket<unknown>(
      connection,
      args.method,
      args.params,
      args.timeoutMs,
      {
        onResponse: callbacks.onEvent,
        onError: callbacks.onError,
        onClose: () => callbacks.onClose?.()
      },
      { signal: args.signal }
    )
    if (!subscription.sendRequest) {
      subscription.close()
      throw new RuntimeClientError(
        'incompatible_runtime',
        'This remote Orca transport does not support same-socket requests required for interactive terminal attach.'
      )
    }
    const sendRequest = subscription.sendRequest
    return {
      requestId: subscription.requestId,
      close: subscription.close,
      sendRequest: (reqMethod, reqParams, reqTimeoutMs = 15_000) =>
        sendRequest(reqMethod, reqParams, reqTimeoutMs)
    }
  }
  const metadata = readMetadata(args.userDataPath)
  const expectedRuntimeSource = await args.runtimeSourceFence.check(metadata, args.method)
  return await openLocalRuntimeStream(
    {
      metadata,
      method: args.method,
      params: args.params,
      timeoutMs: args.timeoutMs,
      expectedRuntimeSource,
      signal: args.signal
    },
    callbacks
  )
}
