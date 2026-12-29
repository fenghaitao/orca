import type { RuntimeTerminalShow } from '../../shared/terminal/runtime/runtime-terminal-contracts'
import { getPresentStringFlag } from '../arguments/flags'
import type { RuntimeClient } from '../runtime/client'
import { RuntimeClientError } from '../runtime/connection/types'
import { resolveTerminalReference } from '../tab-reference/copied-tab-reference'

function selfAttachError(handle: string): RuntimeClientError {
  return new RuntimeClientError(
    'invalid_argument',
    `Cannot attach terminal ${handle} to itself (target matches ORCA_TERMINAL_HANDLE).`
  )
}

export function assertAttachPreconditions(json: boolean, client: RuntimeClient): void {
  if (json) {
    throw new RuntimeClientError(
      'invalid_argument',
      'orca terminal attach is an interactive TTY command and cannot be used with --json.'
    )
  }
  if (
    !process.stdin.isTTY ||
    !process.stdout.isTTY ||
    typeof process.stdin.setRawMode !== 'function'
  ) {
    throw new RuntimeClientError(
      'invalid_argument',
      'orca terminal attach requires an interactive TTY (stdin and stdout must both be TTYs).'
    )
  }
  if (client.isRelayedWsl) {
    throw new RuntimeClientError(
      'invalid_argument',
      'Interactive terminal attach is not supported for relayed WSL hosts. Attach directly on the WSL host or use a directly paired server.'
    )
  }
}

export async function resolveAttachTarget(
  flags: Map<string, string | boolean>,
  client: RuntimeClient
): Promise<string> {
  const explicit = getPresentStringFlag(flags, 'terminal')
  if (!explicit) {
    throw new RuntimeClientError(
      'invalid_argument',
      'orca terminal attach requires a terminal handle: pass <handle> or --terminal <handle>.'
    )
  }
  const resolvedHandle = await resolveTerminalReference(client, explicit)
  const callerHandle = process.env.ORCA_TERMINAL_HANDLE?.trim() || undefined
  if (callerHandle && resolvedHandle === callerHandle) {
    throw selfAttachError(resolvedHandle)
  }
  const show = await client.call<{ terminal: RuntimeTerminalShow }>('terminal.show', {
    terminal: resolvedHandle
  })
  const targetHandle = show.result.terminal.handle
  if (callerHandle && targetHandle === callerHandle) {
    throw selfAttachError(targetHandle)
  }
  if (!show.result.terminal.ptyId || show.result.terminal.connected === false) {
    throw new RuntimeClientError(
      'terminal_not_ready',
      `Terminal ${targetHandle} does not have a live connected PTY to attach to.`
    )
  }
  if (show.result.terminal.writable === false) {
    throw new RuntimeClientError(
      'terminal_not_writable',
      `Terminal ${targetHandle} is not writable.`
    )
  }
  return targetHandle
}
