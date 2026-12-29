import { orchestrationMigrationData } from '../../../shared/orchestration/orchestration-rpc-contract'
import { ORCHESTRATION_CONTRACT_RUNTIME_CAPABILITY } from '../../../shared/orchestration/orchestration-runtime-capabilities'
import type { RuntimeRpcSuccess } from '../../../shared/remote-runtime/rpc/runtime-rpc-envelope'
import type {
  CliStatusResult,
  RuntimeStatus
} from '../../../shared/remote-runtime/session-graph/runtime-session-contracts'
import { runtimeHostConnectionState } from '../../../shared/remote-runtime/host-status/runtime-host-connection-state'
import { projectRemoteAppStatus } from '../../../shared/remote-runtime/session-graph/cli-app-status-projection'
import type { RemoteRuntimeCompatGate } from '../connection/remote-runtime-compat-gate'
import { RuntimeClientError, type OrchestrationContractProbe } from '../connection/types'
import type { OfflineRuntimeAdmission } from './status'

export function projectRemoteCliStatus(
  response: RuntimeRpcSuccess<RuntimeStatus>,
  environmentSelector: string | null
): RuntimeRpcSuccess<CliStatusResult> {
  const graphState = response.result.graphStatus
  return {
    id: response.id,
    ok: true,
    result: {
      target: {
        kind: 'environment',
        environment: environmentSelector ?? 'pairing-code'
      },
      app: projectRemoteAppStatus(response.result),
      runtime: {
        state: graphState === 'ready' ? 'ready' : 'graph_not_ready',
        reachable: true,
        connectionState: runtimeHostConnectionState({
          hasStatusEntry: true,
          status: response.result
        }),
        runtimeId: response.result.runtimeId,
        ...(response.result.appVersion ? { appVersion: response.result.appVersion } : {}),
        ...(response.result.remoteUpdateSupport
          ? { remoteUpdateSupport: response.result.remoteUpdateSupport }
          : {}),
        ...(response.result.capabilities ? { capabilities: response.result.capabilities } : {}),
        ...(response.result.degradations ? { degradations: response.result.degradations } : {})
      },
      graph: {
        state: graphState
      }
    },
    _meta: response._meta
  }
}

export async function readRemoteCliStatus(
  fetchStatus: () => Promise<RuntimeRpcSuccess<RuntimeStatus>>,
  getCompat: () => Promise<RemoteRuntimeCompatGate>,
  environmentSelector: string | null
): Promise<RuntimeRpcSuccess<CliStatusResult>> {
  const response = await fetchStatus()
  ;(await getCompat()).noteVerifiedStatus(response.result)
  return projectRemoteCliStatus(response, environmentSelector)
}

export function offlineAdmissionFromCliStatus(
  status: RuntimeRpcSuccess<CliStatusResult>
): OfflineRuntimeAdmission {
  return {
    reachable: status.result.runtime.reachable,
    legacyPidRunning: status.result.app.running,
    pid: status.result.app.pid ?? null
  }
}

export async function runOrchestrationContractProbe(
  fetchStatus: () => Promise<RuntimeRpcSuccess<RuntimeStatus>>,
  noteRemoteStatus?: (status: RuntimeStatus) => Promise<void>
): Promise<OrchestrationContractProbe> {
  const response = await fetchStatus()
  if (noteRemoteStatus) {
    await noteRemoteStatus(response.result)
  }
  return verifyOrchestrationContractResponse(response)
}

export function verifyOrchestrationContractResponse(
  response: RuntimeRpcSuccess<RuntimeStatus>
): OrchestrationContractProbe {
  const capabilities = response.result.capabilities ?? []
  if (!capabilities.includes(ORCHESTRATION_CONTRACT_RUNTIME_CAPABILITY)) {
    throw new RuntimeClientError(
      'orchestration_migration_required',
      'The connected Orca runtime does not support the current orchestration contract. No effects were applied.',
      orchestrationMigrationData('runtime_capability_missing')
    )
  }
  return { capabilities, runtimeId: response._meta?.runtimeId }
}
