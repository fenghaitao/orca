import type { CommandSpec } from '../discovery/command-spec'
import { CLI_GLOBAL_FLAGS as GLOBAL_FLAGS } from '../../shared/cli/cli-argument-boundary'

export const TERMINAL_ATTACH_COMMAND_SPEC: CommandSpec = {
  path: ['terminal', 'attach'],
  summary: 'Attach interactively to a live terminal',
  rootHelp: {
    section: 'Terminals',
    summary: 'Attach interactively to a live terminal (detach with Ctrl+])'
  },
  usage: 'orca terminal attach (<handle> | --terminal <handle>)',
  allowedFlags: [...GLOBAL_FLAGS, 'terminal'],
  positionalArgs: ['terminal'],
  notes: [
    'Requires an explicit terminal handle (<handle> or --terminal <handle>).',
    'Requires an interactive TTY for both stdin and stdout; refuses non-TTY invocations and --json.',
    'Refuses attaching to the current Orca terminal ($ORCA_TERMINAL_HANDLE on the same runtime).',
    'Streams the initial terminal screen and live output, forwards raw keystrokes (including Ctrl+C), and syncs terminal resizes.',
    'Press Ctrl+] to detach cleanly without stopping the shell or process inside the terminal.',
    'Works with local desktop Orca, headless local orcad, and directly paired remote servers (--environment / --pairing-code). Relayed WSL hosts are not supported.'
  ],
  examples: [
    'orca terminal attach term_abc123',
    'orca terminal attach --terminal term_abc123',
    'orca terminal attach term_abc123 --environment devbox'
  ]
}
