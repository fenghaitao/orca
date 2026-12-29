import { Buffer } from 'node:buffer'
import { StringDecoder } from 'node:string_decoder'
import { PROCESS_BOUNDARY_GROUND } from '../../shared/terminal/protocol/input-modes/terminal-mode-reset-profiles'
import { TERMINAL_ATTACH_DETACH_BYTE } from './terminal-attach-protocol'

export function createAttachTtyController(args: {
  isActive: () => boolean
  onInput: (text: string) => void
  onResize: () => void
  onDetach: (reason: 'detach' | 'signal') => void
  onError: (error: Error) => void
}) {
  const decoder = new StringDecoder('utf8')
  let priorRawMode: boolean | null = null
  let stdinResumed = false
  let screenTouched = false
  let listenersAttached = false

  const onSignal = (): void => args.onDetach('signal')
  const onStdoutResize = (): void => args.onResize()
  const onIoError = (error: Error): void => {
    args.onError(error)
  }

  const onStdinData = (raw: Buffer | string): void => {
    if (!args.isActive()) {
      return
    }
    const buf = Buffer.isBuffer(raw) ? raw : Buffer.from(raw, 'utf8')
    const detachIndex = buf.indexOf(TERMINAL_ATTACH_DETACH_BYTE)
    if (detachIndex !== -1) {
      if (detachIndex > 0) {
        args.onInput(decoder.write(buf.subarray(0, detachIndex)))
      }
      const tail = decoder.end()
      if (tail) {
        args.onInput(tail)
      }
      args.onDetach('detach')
      return
    }
    const text = decoder.write(buf)
    if (text) {
      args.onInput(text)
    }
  }

  const onStdinEnd = (): void => {
    if (!args.isActive()) {
      return
    }
    const tail = decoder.end()
    if (tail) {
      args.onInput(tail)
    }
    args.onDetach('detach')
  }

  return {
    enter(initialScreen: string): void {
      const wasRaw = process.stdin.isRaw === true
      process.stdin.setRawMode(true)
      priorRawMode = wasRaw
      process.stdin.resume()
      stdinResumed = true
      process.stdin.on('data', onStdinData)
      process.stdin.on('end', onStdinEnd)
      process.stdin.on('error', onIoError)
      process.stdout.on('resize', onStdoutResize)
      process.stdout.on('error', onIoError)
      process.on('SIGTERM', onSignal)
      process.on('SIGINT', onSignal)
      if (process.platform !== 'win32') {
        process.on('SIGHUP', onSignal)
      }
      listenersAttached = true
      screenTouched = true
      process.stdout.write(initialScreen)
    },
    restore(): void {
      if (listenersAttached) {
        listenersAttached = false
        process.stdin.off('data', onStdinData)
        process.stdin.off('end', onStdinEnd)
        process.stdin.off('error', onIoError)
        process.stdout.off('resize', onStdoutResize)
        process.stdout.off('error', onIoError)
        process.off('SIGTERM', onSignal)
        process.off('SIGINT', onSignal)
        if (process.platform !== 'win32') {
          process.off('SIGHUP', onSignal)
        }
      }
      if (priorRawMode !== null) {
        const restoreRaw = priorRawMode
        priorRawMode = null
        try {
          process.stdin.setRawMode(restoreRaw)
        } catch {}
      }
      if (stdinResumed) {
        stdinResumed = false
        try {
          process.stdin.pause()
        } catch {}
      }
      if (screenTouched) {
        screenTouched = false
        try {
          process.stdout.write(PROCESS_BOUNDARY_GROUND)
        } catch {}
      }
    }
  }
}
