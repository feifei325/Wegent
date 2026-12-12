import { createAsyncResource } from '@wegent/chat-core/async-resource'
import type { ArchiveReadResult } from '@/api/runtimeWork'
import { createRuntimeWorkRefreshQueue } from '@/features/workbench/workbenchDataRefreshHelpers'
import type { WorkbenchServices } from '@/features/workbench/workbenchServices'
import type { ArchivedConversationItem } from '@/types/api'
import { listArchivedLocalHarnessSessions } from '@/lib/local-terminal'
import { itemAddressKey, localHarnessArchivedItem } from './archivedConversationItems'
import {
  hasArchivedBulkDeletedKey,
  hasArchivedCleanupFailedKey,
  subscribeArchivedBulkDeleteDeleted,
  subscribeArchivedCleanupError,
} from '@/components/settings/archivedConversationsSettingsState'

interface ArchivedSnapshot {
  items: ArchivedConversationItem[]
  loading: boolean
  failure: { cause: unknown } | null
  cloudStatus?: ArchiveReadResult['cloudStatus']
}

/** Keep independent archive sources visible while the page owns its reads and cleanup subscriptions. */
export function createArchivedConversationsResource(
  api: NonNullable<WorkbenchServices['runtimeWorkApi']>
) {
  const listeners = new Set<() => void>()
  const hidden = new Set<string>()
  let version = 0
  let runtimeItems: ArchivedConversationItem[] = [],
    harnessItems: ArchivedConversationItem[] = []
  let state: ArchivedSnapshot = { items: [], loading: true, failure: null }
  let stopQuery: (() => void) | undefined,
    stopDeleted: (() => void) | undefined,
    stopCleanup: (() => void) | undefined
  const publish = (patch: Partial<ArchivedSnapshot>) => {
    const next = { ...state, ...patch }
    state = {
      ...next,
      items: next.items.filter(
        item =>
          !hidden.has(itemAddressKey(item)) && !hasArchivedBulkDeletedKey(itemAddressKey(item))
      ),
    }
    listeners.forEach(listener => listener())
  }
  let forceCloudRefresh = true
  let needsHarnessRead = true
  let runtimeRefresh: ReturnType<typeof createRuntimeWorkRefreshQueue> | undefined
  const readHarness = async () =>
    (await listArchivedLocalHarnessSessions()).map(localHarnessArchivedItem)
  const loadSnapshot = async (signal: AbortSignal): Promise<ArchivedSnapshot> => {
    let failure: ArchivedSnapshot['failure'] = null
    let cloudStatus = state.cloudStatus
    const forceRefresh = forceCloudRefresh
    forceCloudRefresh = false
    await Promise.allSettled([
      (async () => {
        try {
          const response = await api.listArchivedConversations({}, { forceRefresh })
          if (signal.aborted) return
          runtimeItems = response.items
          cloudStatus = response.cloudStatus
        } catch (cause) {
          if (signal.aborted) return
          if (cloudStatus === 'loading') cloudStatus = undefined
          failure = { cause }
        }
        if (!signal.aborted) publish({ items: [...runtimeItems, ...harnessItems], failure })
      })(),
      (async () => {
        try {
          if (!needsHarnessRead) return
          const items = await readHarness()
          if (signal.aborted) return
          harnessItems = items
          needsHarnessRead = false
        } catch (cause) {
          if (signal.aborted) return
          failure = { cause }
        }
        if (!signal.aborted) publish({ items: [...runtimeItems, ...harnessItems], failure })
      })(),
    ])
    return { items: [...runtimeItems, ...harnessItems], failure, loading: false, cloudStatus }
  }
  const query = createAsyncResource('settings/archived-conversations', loadSnapshot)
  const reload = () => {
    if (state.cloudStatus === 'failed') forceCloudRefresh = true
    needsHarnessRead = true
    return query.reload()
  }
  const publishQuery = () => {
    const current = query.getSnapshot()
    if (current.status === 'loading') {
      version += 1
      publish({ loading: true, failure: null })
    } else if (current.status === 'ready' && current.data) publish(current.data)
    else if (current.status === 'error')
      publish({ loading: false, failure: { cause: current.error } })
  }
  return {
    getSnapshot: () => state,
    isActive: () => listeners.size > 0,
    subscribe(listener: () => void) {
      listeners.add(listener)
      if (listeners.size === 1) {
        runtimeRefresh = createRuntimeWorkRefreshQueue(() => query.reload())
        stopDeleted = subscribeArchivedBulkDeleteDeleted(() => publish({}))
        stopCleanup = subscribeArchivedCleanupError(error => {
          if (!error) return
          for (const key of hidden) if (hasArchivedCleanupFailedKey(key)) hidden.delete(key)
          void reload()
        })
        stopQuery = query.subscribe(publishQuery)
      }
      return () => {
        listeners.delete(listener)
        if (!listeners.size) {
          runtimeRefresh?.dispose()
          runtimeRefresh = undefined
          stopDeleted?.()
          stopDeleted = undefined
          stopCleanup?.()
          stopCleanup = undefined
          stopQuery?.()
          stopQuery = undefined
        }
      }
    },
    reload,
    refreshRuntime: () => runtimeRefresh?.refresh(),
    removeItem(item: ArchivedConversationItem) {
      if (!listeners.size) return
      version += 1
      hidden.add(itemAddressKey(item))
      publish({})
    },
    async fetchForDeletion(sources: ReadonlySet<ArchivedConversationItem['source']>) {
      const startedVersion = version
      const local = sources.has('local')
      const cloud = sources.has('cloud')
      // Verify only the affected sources, keeping unrelated snapshots and their status.
      const [response, harness] = await Promise.all([
        local && cloud
          ? api.listArchivedConversations({}, { awaitCloud: true })
          : api.listArchivedConversations({ source: local ? 'local' : 'cloud' }),
        local ? readHarness() : harnessItems,
      ])
      const runtime =
        local && cloud
          ? response.items
          : [...response.items, ...runtimeItems.filter(item => !sources.has(item.source))]
      return { runtime, harness, items: [...runtime, ...harness], version: startedVersion }
    },
    applyVerifiedItems(
      items: ArchivedConversationItem[],
      verified: {
        runtime: ArchivedConversationItem[]
        harness: ArchivedConversationItem[]
        version: number
      }
    ) {
      // Updating the query aborts an active read. Its result will already exclude deleted keys.
      if (!listeners.size || verified.version !== version || state.loading) return
      version += 1
      const retained = new Set(items.map(itemAddressKey))
      runtimeItems = verified.runtime.filter(item => retained.has(itemAddressKey(item)))
      harnessItems = verified.harness.filter(item => retained.has(itemAddressKey(item)))
      query.update(() => ({
        items,
        failure: state.failure,
        loading: false,
        cloudStatus: state.cloudStatus,
      }))
    },
  }
}
