import type { RuntimeStreamHandle } from '../runtime/connection/local-runtime-stream'

// Ctrl+] (ASCII GS) detaches without stopping the attached terminal's process.
export const TERMINAL_ATTACH_DETACH_BYTE = 0x1d
const DETACH_UNSUBSCRIBE_TIMEOUT_MS = 250
const CLEAR_SCREEN_HOME = '\x1b[0m\x1b[2J\x1b[H'

export type AttachViewport = { cols: number; rows: number }

export type TerminalSubscribeJsonEvent =
  | { type: 'scrollback'; serialized?: string; lines?: string[] }
  | { type: 'data'; chunk: string }
  | { type: 'subscribed'; streamId: number | null }
  | { type: 'fit-override-changed' }
  | { type: 'end' }

export function readProcessViewport(): AttachViewport {
  const { columns, rows } = process.stdout
  return {
    cols:
      typeof columns === 'number' && Number.isFinite(columns) && columns > 0
        ? Math.floor(columns)
        : 80,
    rows: typeof rows === 'number' && Number.isFinite(rows) && rows > 0 ? Math.floor(rows) : 24
  }
}

export function isUnsupportedLocalStreamError(error: { code: string; message: string }): boolean {
  const message = error.message.toLowerCase()
  return (
    error.code === 'method_not_supported' ||
    error.code === 'unsupported_transport' ||
    error.code === 'method_not_found' ||
    message.includes('requires a streaming transport') ||
    message.includes('streaming method') ||
    message.includes('not supported on this transport')
  )
}

export function isSendExplicitlyRejected(result: unknown): boolean {
  if (typeof result !== 'object' || result === null || !('send' in result)) {
    return false
  }
  const send = result.send
  return typeof send === 'object' && send !== null && 'accepted' in send && send.accepted === false
}

export function takeUtf16SafeChunk(
  text: string,
  maxChars: number
): { chunk: string; rest: string } {
  if (text.length <= maxChars) {
    return { chunk: text, rest: '' }
  }
  let splitAt = maxChars
  const lastCodeUnit = text.charCodeAt(splitAt - 1)
  if (lastCodeUnit >= 0xd800 && lastCodeUnit <= 0xdbff) {
    splitAt -= 1
  }
  return { chunk: text.slice(0, splitAt), rest: text.slice(splitAt) }
}

export function parseSubscribeEvent(result: unknown): TerminalSubscribeJsonEvent | null {
  if (typeof result !== 'object' || result === null || !('type' in result)) {
    return null
  }
  const type = result.type
  if (type === 'scrollback') {
    const serialized =
      'serialized' in result && typeof result.serialized === 'string'
        ? result.serialized
        : undefined
    const lines =
      'lines' in result && Array.isArray(result.lines)
        ? result.lines.filter((line): line is string => typeof line === 'string')
        : undefined
    return { type: 'scrollback', serialized, lines }
  }
  if (type === 'data') {
    const chunk = 'chunk' in result && typeof result.chunk === 'string' ? result.chunk : ''
    return { type: 'data', chunk }
  }
  if (type === 'subscribed') {
    const streamId =
      'streamId' in result && typeof result.streamId === 'number' ? result.streamId : null
    return { type: 'subscribed', streamId }
  }
  if (type === 'fit-override-changed') {
    return { type: 'fit-override-changed' }
  }
  return type === 'end' ? { type: 'end' } : null
}

export function formatInitialScreen(
  event: Extract<TerminalSubscribeJsonEvent, { type: 'scrollback' }>
): string {
  if (event.serialized && event.serialized.length > 0) {
    return `${CLEAR_SCREEN_HOME}${event.serialized}`
  }
  if (event.lines && event.lines.length > 0) {
    return `${CLEAR_SCREEN_HOME}${event.lines.join('\r\n')}`
  }
  return CLEAR_SCREEN_HOME
}

export async function closeAttachStream(
  activeStream: RuntimeStreamHandle | null,
  targetHandle: string,
  attachClientId: string,
  sendUnsubscribe: boolean
): Promise<void> {
  if (!activeStream) {
    return
  }
  if (sendUnsubscribe) {
    // Best-effort unsubscribe before socket close; closing the socket alone also cleans up on every host.
    await activeStream
      .sendRequest(
        'terminal.unsubscribe',
        {
          subscriptionId: `${targetHandle}:${attachClientId}`,
          requestId: activeStream.requestId,
          client: { id: attachClientId, type: 'desktop' }
        },
        DETACH_UNSUBSCRIBE_TIMEOUT_MS
      )
      .catch(() => undefined)
  }
  try {
    activeStream.close()
  } catch {}
}
