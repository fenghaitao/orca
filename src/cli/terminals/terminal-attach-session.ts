import type { RuntimeRpcResponse } from '../../shared/remote-runtime/rpc/runtime-rpc-envelope'
import type { RuntimeStreamHandle } from '../runtime/connection/local-runtime-stream'
import { RuntimeClientError, RuntimeRpcFailureError } from '../runtime/connection/types'
import {
  isSendExplicitlyRejected,
  readProcessViewport,
  takeUtf16SafeChunk,
  type AttachViewport
} from './terminal-attach-protocol'

const RPC_SEND_TIMEOUT_MS = 15_000
const DETACH_PREFIX_DRAIN_TIMEOUT_MS = 500
const RESIZE_DEBOUNCE_MS = 25
const MAX_INPUT_CHUNK_CHARS = 32_768
const INPUT_HIGH_WATER_CHARS = 64 * 1024
const INPUT_LOW_WATER_CHARS = 32 * 1024

export function createAttachInputQueue(args: {
  targetHandle: string
  attachClientId: string
  getStream: () => RuntimeStreamHandle | null
  isFinishing: () => boolean
  onError: (error: Error) => void
}) {
  let pendingInput = ''
  let inFlight = false
  let pausedForBackpressure = false
  let drainPromise: Promise<void> = Promise.resolve()

  const maybeResumeStdin = (): void => {
    if (
      pausedForBackpressure &&
      pendingInput.length <= INPUT_LOW_WATER_CHARS &&
      !args.isFinishing()
    ) {
      pausedForBackpressure = false
      process.stdin.resume()
    }
  }

  const drain = (): void => {
    if (inFlight || pendingInput.length === 0) {
      return
    }
    inFlight = true
    drainPromise = (async () => {
      try {
        while (pendingInput.length > 0) {
          const activeStream = args.getStream()
          if (!activeStream) {
            pendingInput = ''
            return
          }
          const { chunk, rest } = takeUtf16SafeChunk(pendingInput, MAX_INPUT_CHUNK_CHARS)
          pendingInput = rest
          maybeResumeStdin()
          const response: RuntimeRpcResponse<unknown> = await activeStream.sendRequest(
            'terminal.send',
            {
              terminal: args.targetHandle,
              text: chunk,
              enter: false,
              interrupt: false,
              client: { id: args.attachClientId, type: 'desktop' }
            },
            RPC_SEND_TIMEOUT_MS
          )
          if (response.ok === false) {
            pendingInput = ''
            if (!args.isFinishing()) {
              args.onError(new RuntimeRpcFailureError(response))
            }
            return
          }
          if (isSendExplicitlyRejected(response.result)) {
            pendingInput = ''
            if (!args.isFinishing()) {
              args.onError(
                new RuntimeClientError(
                  'terminal_not_writable',
                  `Terminal ${args.targetHandle} rejected input.`
                )
              )
            }
            return
          }
        }
      } catch (error) {
        pendingInput = ''
        if (!args.isFinishing()) {
          args.onError(error instanceof Error ? error : new Error(String(error)))
        }
      } finally {
        inFlight = false
        if (!args.isFinishing() && pendingInput.length > 0 && args.getStream()) {
          drain()
        }
      }
    })()
  }

  return {
    enqueue(text: string): void {
      if (!text || args.isFinishing() || !args.getStream()) {
        return
      }
      pendingInput += text
      if (!pausedForBackpressure && pendingInput.length >= INPUT_HIGH_WATER_CHARS) {
        pausedForBackpressure = true
        process.stdin.pause()
      }
      drain()
    },
    clear(): void {
      pendingInput = ''
      pausedForBackpressure = false
    },
    async waitForPrefixDrain(): Promise<void> {
      if (pendingInput.length === 0 && !inFlight) {
        return
      }
      await Promise.race([
        drainPromise,
        new Promise<void>((resolve) => {
          const timer = setTimeout(resolve, DETACH_PREFIX_DRAIN_TIMEOUT_MS)
          timer.unref?.()
        })
      ])
    }
  }
}

export function createAttachResizeQueue(args: {
  targetHandle: string
  attachClientId: string
  initialViewport: AttachViewport
  getStream: () => RuntimeStreamHandle | null
  isFinishing: () => boolean
}) {
  let supported = true
  let inFlight = false
  let timer: ReturnType<typeof setTimeout> | null = null
  let lastSent = args.initialViewport
  let pending: AttachViewport | null = null

  const drain = (): void => {
    if (inFlight || !pending || !supported || args.isFinishing()) {
      return
    }
    inFlight = true
    void (async () => {
      try {
        while (pending && supported && !args.isFinishing()) {
          const activeStream = args.getStream()
          if (!activeStream) {
            pending = null
            return
          }
          const viewport = pending
          pending = null
          if (viewport.cols === lastSent.cols && viewport.rows === lastSent.rows) {
            continue
          }
          const response = await activeStream.sendRequest(
            'terminal.updateViewport',
            {
              terminal: args.targetHandle,
              client: { id: args.attachClientId, type: 'desktop' },
              viewport,
              claim: true
            },
            RPC_SEND_TIMEOUT_MS
          )
          if (response.ok === false) {
            if (response.error.code === 'method_not_found') {
              supported = false
              return
            }
            continue
          }
          lastSent = viewport
        }
      } catch (error) {
        if (error instanceof RuntimeClientError && error.code === 'method_not_found') {
          supported = false
        }
      } finally {
        inFlight = false
      }
    })()
  }

  return {
    syncNow(): void {
      const current = readProcessViewport()
      if (current.cols !== lastSent.cols || current.rows !== lastSent.rows) {
        pending = current
        drain()
      }
    },
    schedule(): void {
      if (args.isFinishing() || !supported) {
        return
      }
      if (timer) {
        clearTimeout(timer)
      }
      timer = setTimeout(() => {
        timer = null
        if (!args.isFinishing()) {
          pending = readProcessViewport()
          drain()
        }
      }, RESIZE_DEBOUNCE_MS)
      timer.unref?.()
    },
    clear(): void {
      pending = null
      if (timer) {
        clearTimeout(timer)
        timer = null
      }
    }
  }
}
