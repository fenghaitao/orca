import { randomUUID } from 'node:crypto'
import type { RuntimeRpcResponse } from '../../shared/remote-runtime/rpc/runtime-rpc-envelope'
import type { CommandHandler } from '../dispatch/dispatch'
import type { RuntimeStreamHandle } from '../runtime/connection/local-runtime-stream'
import { RuntimeClientError, RuntimeRpcFailureError } from '../runtime/connection/types'
import {
  closeAttachStream,
  formatInitialScreen,
  isUnsupportedLocalStreamError,
  parseSubscribeEvent,
  readProcessViewport
} from './terminal-attach-protocol'
import { createAttachInputQueue, createAttachResizeQueue } from './terminal-attach-session'
import { assertAttachPreconditions, resolveAttachTarget } from './terminal-attach-target'
import { createAttachTtyController } from './terminal-attach-tty'

const INITIAL_SUBSCRIBE_TIMEOUT_MS = 15_000

export const terminalAttachHandler: CommandHandler = async ({ flags, client, json }) => {
  assertAttachPreconditions(json, client)
  const targetHandle = await resolveAttachTarget(flags, client)
  const attachClientId = `orca-cli-attach:${randomUUID()}`
  const initialViewport = readProcessViewport()

  let stream: RuntimeStreamHandle | null = null
  let attached = false
  let finishing = false
  let readyTimer: ReturnType<typeof setTimeout> | null = null

  // Always resolve (never reject) so early stream callbacks cannot create unhandled rejections.
  let settleSession!: (error: Error | null) => void
  const sessionOutcome = new Promise<Error | null>((resolve) => {
    settleSession = resolve
  })

  const clearReadyTimer = (): void => {
    if (readyTimer) {
      clearTimeout(readyTimer)
      readyTimer = null
    }
  }

  const releaseStream = (sendUnsubscribe: boolean): Promise<void> => {
    const active = stream
    stream = null
    return closeAttachStream(active, targetHandle, attachClientId, sendUnsubscribe)
  }

  const inputQueue = createAttachInputQueue({
    targetHandle,
    attachClientId,
    getStream: () => stream,
    isFinishing: () => finishing,
    onError: (error) => finishError(error)
  })
  const resizeQueue = createAttachResizeQueue({
    targetHandle,
    attachClientId,
    initialViewport,
    getStream: () => stream,
    isFinishing: () => finishing
  })
  const tty = createAttachTtyController({
    isActive: () => attached && !finishing,
    onInput: (text) => inputQueue.enqueue(text),
    onResize: () => resizeQueue.schedule(),
    onDetach: (reason) => void finishDetach(reason),
    onError: (error) => finishError(error)
  })

  const cleanupLocalState = (): void => {
    clearReadyTimer()
    resizeQueue.clear()
    tty.restore()
  }

  const finishError = (error: Error): void => {
    if (finishing) {
      return
    }
    finishing = true
    inputQueue.clear()
    cleanupLocalState()
    void releaseStream(false)
    settleSession(error)
  }

  const finishExited = (): void => {
    if (finishing) {
      return
    }
    finishing = true
    inputQueue.clear()
    cleanupLocalState()
    void releaseStream(false)
    process.stderr.write(`\r\n[terminal ${targetHandle} exited]\r\n`)
    settleSession(null)
  }

  const finishDetach = async (reason: 'detach' | 'signal'): Promise<void> => {
    if (finishing) {
      return
    }
    finishing = true
    if (reason === 'detach') {
      await inputQueue.waitForPrefixDrain()
    }
    inputQueue.clear()
    cleanupLocalState()
    await releaseStream(true)
    if (reason === 'detach') {
      process.stderr.write(`\r\n[detached from ${targetHandle}]\r\n`)
    }
    settleSession(null)
  }

  const handleStreamResponse = (response: RuntimeRpcResponse<unknown>): void => {
    if (finishing) {
      return
    }
    if (response.ok === false) {
      if (!attached && isUnsupportedLocalStreamError(response.error)) {
        finishError(
          new RuntimeClientError(
            'incompatible_runtime',
            'This Orca host does not support interactive terminal attach over this transport yet. Update or restart Orca on the host and try again.'
          )
        )
        return
      }
      finishError(new RuntimeRpcFailureError(response))
      return
    }
    const event = parseSubscribeEvent(response.result)
    if (!event) {
      return
    }
    if (event.type === 'subscribed' && event.streamId === null) {
      finishError(
        new RuntimeClientError(
          'terminal_not_ready',
          `Terminal ${targetHandle} does not have a live connected PTY to attach to.`
        )
      )
      return
    }
    if (event.type === 'scrollback') {
      const screen = formatInitialScreen(event)
      if (!attached) {
        clearReadyTimer()
        try {
          attached = true
          tty.enter(screen)
          resizeQueue.syncNow()
        } catch (error) {
          finishError(error instanceof Error ? error : new Error(String(error)))
        }
      } else {
        process.stdout.write(screen)
      }
      return
    }
    if (event.type === 'data') {
      if (attached && event.chunk.length > 0) {
        process.stdout.write(event.chunk)
      }
      return
    }
    if (event.type === 'end') {
      if (!attached) {
        finishError(
          new RuntimeClientError(
            'terminal_not_ready',
            `Terminal ${targetHandle} ended before attach completed.`
          )
        )
        return
      }
      finishExited()
    }
  }

  readyTimer = setTimeout(() => {
    if (!attached && !finishing) {
      finishError(
        new RuntimeClientError(
          'runtime_timeout',
          `Timed out waiting for terminal ${targetHandle} to start streaming.`
        )
      )
    }
  }, INITIAL_SUBSCRIBE_TIMEOUT_MS)
  readyTimer.unref?.()

  let fatalError: Error | null = null
  try {
    // Omit terminalBinaryStream to use JSON subscribe (scrollback.serialized + data.chunk + end).
    stream = await client.subscribe(
      'terminal.subscribe',
      {
        terminal: targetHandle,
        client: { id: attachClientId, type: 'desktop' },
        viewport: initialViewport
      },
      {
        onEvent: handleStreamResponse,
        onError: finishError,
        onClose: () => {
          if (!finishing) {
            finishError(
              new RuntimeClientError(
                'runtime_unavailable',
                `Disconnected from terminal ${targetHandle}.`
              )
            )
          }
        }
      },
      { timeoutMs: INITIAL_SUBSCRIBE_TIMEOUT_MS }
    )
    if (finishing) {
      await releaseStream(false)
    }
    fatalError = await sessionOutcome
  } finally {
    inputQueue.clear()
    cleanupLocalState()
    await releaseStream(false)
  }
  if (fatalError) {
    throw fatalError
  }
}
