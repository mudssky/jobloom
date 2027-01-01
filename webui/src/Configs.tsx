import { useQuery, useQueryClient } from '@tanstack/react-query'
import type { ConfigSchemaView, ConfigScopeType, ConfigView, WorkerView } from 'jobloom'
import { lazy, Suspense, useRef, useState } from 'react'
import { Badge } from '@/components/ui/badge'
import { Input } from '@/components/ui/input'
import { Label } from '@/components/ui/label'
import { Select, SelectContent, SelectItem, SelectTrigger, SelectValue } from '@/components/ui/select'
import { Tabs, TabsList, TabsTrigger } from '@/components/ui/tabs'
import { Textarea } from '@/components/ui/textarea'
import { useConsole } from './context'
import { permitted, problem } from './data'
import type { Snapshot } from './domain'
import { type Key, useLocale } from './i18n'
import { Button, Dialog, Empty, Issue, Loading } from './ui'

const JsonEditor = lazy(() =>
  import('@/components/ui/json-editor').then((mod) => ({ default: mod.JsonEditor })),
)

interface PropSchema {
  type?: string
  title?: string
  description?: string
  minimum?: number
  maximum?: number
  enum?: unknown[]
  default?: unknown
}

type EditorState = { mode: 'create'; namespace: string } | { mode: 'edit'; entry: ConfigView }

type ConfigKind = 'builtin' | 'schema' | 'custom'
type FreeformType = 'string' | 'number' | 'boolean' | 'json'

interface FreeformRow {
  id: number
  key: string
  type: FreeformType
  value: string
}

const ALL_NAMESPACES = '*'
const INHERIT_SENTINEL = '__jobloom_inherit__'
const SCOPES: readonly ConfigScopeType[] = ['global', 'service', 'queue', 'worker']
const SCOPE_LABEL_KEYS: Record<ConfigScopeType, Key> = {
  global: 'config.scope.global',
  service: 'config.scope.service',
  queue: 'config.scope.queue',
  worker: 'config.scope.worker',
}
const KIND_LABEL_KEYS: Record<ConfigKind, Key> = {
  builtin: 'config.kind.builtin',
  schema: 'config.kind.schema',
  custom: 'config.kind.custom',
}
const RUNTIME_FIELD_KEYS: Record<string, { title: Key; desc: Key }> = {
  global_limit: {
    title: 'config.runtime.global_limit.title',
    desc: 'config.runtime.global_limit.desc',
  },
  local_limit: {
    title: 'config.runtime.local_limit.title',
    desc: 'config.runtime.local_limit.desc',
  },
  draining: {
    title: 'config.runtime.draining.title',
    desc: 'config.runtime.draining.desc',
  },
  poll_interval_ms: {
    title: 'config.runtime.poll_interval_ms.title',
    desc: 'config.runtime.poll_interval_ms.desc',
  },
  scheduler_interval_ms: {
    title: 'config.runtime.scheduler_interval_ms.title',
    desc: 'config.runtime.scheduler_interval_ms.desc',
  },
}

function getConfigKind(namespace: string, schemaNamespaces: ReadonlySet<string>): ConfigKind {
  if (namespace === 'runtime') return 'builtin'
  if (schemaNamespaces.has(namespace)) return 'schema'
  return 'custom'
}

function KindBadge({ kind }: { kind: ConfigKind }) {
  const { t } = useLocale()
  const extra = `config-kind-${kind}`
  return (
    <Badge variant="outline" className={`px-1.5 py-0 text-[11px] ${extra}`}>
      {t(KIND_LABEL_KEYS[kind])}
    </Badge>
  )
}

function extractProps(schema: ConfigSchemaView | undefined): Record<string, PropSchema> {
  if (!schema || typeof schema.schema !== 'object' || schema.schema === null) return {}
  const raw = schema.schema.properties
  if (!raw || typeof raw !== 'object' || Array.isArray(raw)) return {}
  return raw as Record<string, PropSchema>
}

function formatConfigValue(value: unknown): string {
  if (typeof value === 'string' || typeof value === 'number' || typeof value === 'boolean') {
    return String(value)
  }
  return JSON.stringify(value)
}

function objectToFreeformRows(obj: Record<string, unknown>): FreeformRow[] {
  const entries = Object.entries(obj)
  if (entries.length === 0) return [{ id: 1, key: '', type: 'string', value: '' }]
  return entries.map(([key, val], idx) => {
    if (typeof val === 'boolean') {
      return { id: idx + 1, key, type: 'boolean', value: String(val) }
    }
    if (typeof val === 'number') {
      return { id: idx + 1, key, type: 'number', value: String(val) }
    }
    if (typeof val === 'string') {
      return { id: idx + 1, key, type: 'string', value: val }
    }
    return { id: idx + 1, key, type: 'json', value: JSON.stringify(val) }
  })
}

function freeformRowsToObject(rows: readonly FreeformRow[]): Record<string, unknown> | null {
  const out: Record<string, unknown> = Object.create(null)
  for (const row of rows) {
    const k = row.key.trim()
    if (!k && !row.value) continue
    if (!k || Object.hasOwn(out, k)) return null
    if (row.type === 'boolean') {
      out[k] = row.value === 'true'
    } else if (row.type === 'number') {
      const n = Number(row.value)
      if (!Number.isFinite(n) || row.value.trim() === '') return null
      out[k] = n
    } else if (row.type === 'json') {
      try {
        out[k] = parseJson(row.value)
      } catch {
        return null
      }
    } else {
      out[k] = row.value
    }
  }
  return out
}

// JSON.stringify silently turns overflows such as 1e400 into null, which
// would remove an inherited key rather than store the requested number.
function parseJson(text: string): unknown {
  return JSON.parse(text, (_, value: unknown) => {
    if (typeof value === 'number' && !Number.isFinite(value)) throw new RangeError()
    return value
  })
}

// Preview nested RFC 7396 patches without mutating cached rows or copying
// inherited data into the user's draft. Arrays and scalars replace as a unit.
function inheritedValue(base: unknown, patch: unknown): unknown {
  if (patch === null || typeof patch !== 'object' || Array.isArray(patch)) return patch
  const out: Record<string, unknown> = Object.create(null)
  if (base && typeof base === 'object' && !Array.isArray(base)) Object.assign(out, base)
  for (const [key, value] of Object.entries(patch)) {
    if (value === null) delete out[key]
    else out[key] = inheritedValue(out[key], value)
  }
  return out
}

function resolveInherited(
  configs: readonly ConfigView[],
  namespace: string,
  scopeType: ConfigScopeType,
  serviceName: string | undefined,
  worker: WorkerView | undefined,
) {
  const inherited: Record<string, { scope: ConfigScopeType; value: unknown }> = Object.create(null)
  const ids: Partial<Record<ConfigScopeType, string | undefined>> = {
    global: 'default',
    service: scopeType === 'worker' ? worker?.service_name : serviceName,
    queue: worker?.queues[0],
  }
  for (const scope of SCOPES) {
    if (scope === scopeType) break
    const id = ids[scope]
    if (!id) continue
    const layer = configs.find(
      (c) => c.namespace === namespace && c.scope_type === scope && c.scope_id === id,
    )
    if (!layer) continue
    for (const [key, value] of Object.entries(layer.config)) {
      if (value === null) delete inherited[key]
      else inherited[key] = { scope, value: inheritedValue(inherited[key]?.value, value) }
    }
  }
  return inherited
}

function ConfigChips({ config }: { config: Record<string, unknown> }) {
  const { t } = useLocale()
  const pairs = Object.entries(config)
  if (pairs.length === 0) {
    return <span className="muted">{t('config.emptyValues')}</span>
  }
  return (
    <div className="config-kv-list">
      {pairs.map(([k, v]) => (
        <Badge key={k} variant="secondary" className="max-w-full font-normal">
          <span className="text-muted-foreground">{k}</span>
          <span className="mono max-w-[220px] truncate font-medium text-foreground">
            {formatConfigValue(v)}
          </span>
        </Badge>
      ))}
    </div>
  )
}

function ConfigEditorDialog({
  editor,
  snapshot,
  schemas,
  schemaNamespaces,
  configs,
  workers,
  knownNamespaces,
  canWrite,
  onClose,
  onSaved,
}: {
  editor: EditorState
  snapshot: Snapshot
  schemas: readonly ConfigSchemaView[]
  schemaNamespaces: ReadonlySet<string>
  configs: readonly ConfigView[]
  workers: readonly WorkerView[]
  knownNamespaces: readonly string[]
  canWrite: boolean
  onClose: () => void
  onSaved: () => Promise<void>
}) {
  const { t } = useLocale()
  const { notify } = useConsole()
  const { service } = snapshot
  const isEdit = editor.mode === 'edit'
  const initial = isEdit ? editor.entry : undefined

  const [namespace, setNamespace] = useState(
    editor.mode === 'edit' ? editor.entry.namespace : editor.namespace,
  )
  const [scopeType, setScopeType] = useState<ConfigScopeType>(initial?.scope_type ?? 'queue')
  const [scopeId, setScopeId] = useState(initial?.scope_id ?? 'default')
  const [values, setValues] = useState<Record<string, unknown>>(() =>
    initial ? { ...initial.config } : {},
  )
  const [editorMode, setEditorMode] = useState<'visual' | 'json'>('visual')
  const [freeformRows, setFreeformRows] = useState<FreeformRow[]>(() =>
    objectToFreeformRows(initial ? initial.config : {}),
  )
  const [rawJson, setRawJson] = useState(() => (initial ? JSON.stringify(initial.config, null, 2) : '{}'))
  const [structured, setStructured] = useState<Record<string, string>>({})
  const [saving, setSaving] = useState(false)
  const submitting = useRef(false)

  const trimmedNamespace = namespace.trim()
  const activeSchema = schemas.find((s) => s.namespace === trimmedNamespace)
  const props = extractProps(activeSchema)
  const propKeys = Object.keys(props)
  const hasSchema = propKeys.length > 0
  const activeKind = getConfigKind(trimmedNamespace || 'custom', schemaNamespaces)
  const worker = scopeType === 'worker' ? workers.find((w) => w.worker_id === scopeId) : undefined
  const inherited = resolveInherited(
    configs,
    trimmedNamespace,
    scopeType,
    snapshot.health?.service_name,
    worker,
  )
  const formId = `cfg-form-${service.id}`
  const scopeDatalistId = `cfg-scope-list-${service.id}-${scopeType}`
  const nsDatalistId = `cfg-ns-list-${service.id}`

  const scopeSuggestions = new Set(configs.filter((c) => c.scope_type === scopeType).map((c) => c.scope_id))
  if (scopeType === 'service' && snapshot.health?.service_name)
    scopeSuggestions.add(snapshot.health.service_name)
  if (scopeType === 'queue') {
    scopeSuggestions.add('default')
    for (const q of snapshot.queues ?? []) scopeSuggestions.add(q.queue)
  }
  if (scopeType === 'worker') {
    for (const w of workers) scopeSuggestions.add(w.worker_id)
  }

  function selectNamespace(next: string) {
    if (next === namespace) return
    setNamespace(next)
    setStructured({})
    setValues({})
    setFreeformRows([{ id: 1, key: '', type: 'string', value: '' }])
    setRawJson('{}')
  }

  function updateField(key: string, next: unknown) {
    const copy = { ...values, [key]: next }
    if (next === undefined) delete copy[key]
    setValues(copy)
  }

  function updateFreeformRow(id: number, patch: Partial<Omit<FreeformRow, 'id'>>) {
    setFreeformRows((prev) =>
      prev.map((row) => {
        if (row.id !== id) return row
        const next = { ...row, ...patch }
        if (patch.type === 'boolean' && next.value !== 'true' && next.value !== 'false') {
          next.value = 'true'
        }
        return next
      }),
    )
  }

  function addFreeformRow() {
    setFreeformRows((prev) => {
      const nextId = prev.reduce((max, r) => Math.max(max, r.id), 0) + 1
      return [...prev, { id: nextId, key: '', type: 'string', value: '' }]
    })
  }

  function removeFreeformRow(id: number) {
    setFreeformRows((prev) => {
      const kept = prev.filter((r) => r.id !== id)
      return kept.length > 0 ? kept : [{ id: 1, key: '', type: 'string', value: '' }]
    })
  }

  // Switching modes and saving must interpret the exact same draft.
  function payloadFromEditor(): Record<string, unknown> | null {
    try {
      if (editorMode === 'json') {
        const value = parseJson(rawJson)
        if (!value || typeof value !== 'object' || Array.isArray(value)) return null
        return value as Record<string, unknown>
      }
      if (!hasSchema) return freeformRowsToObject(freeformRows)
      const payload: Record<string, unknown> = Object.assign(Object.create(null), values)
      for (const [key, draft] of Object.entries(structured)) {
        if (draft.trim() === '') delete payload[key]
        else payload[key] = parseJson(draft)
      }
      return payload
    } catch {
      return null
    }
  }

  function switchEditorMode(target: 'visual' | 'json') {
    if (target === editorMode) return
    const payload = payloadFromEditor()
    if (!payload) {
      notify(t('error.invalid_argument'))
      return
    }
    if (target === 'json') setRawJson(JSON.stringify(payload, null, 2))
    else if (hasSchema) {
      setStructured({})
      setValues(payload)
    } else setFreeformRows(objectToFreeformRows(payload))
    setEditorMode(target)
  }

  async function save(e: React.FormEvent) {
    e.preventDefault()
    if (!canWrite || submitting.current) return
    const payload = payloadFromEditor()
    const targetScopeId = initial?.scope_id ?? (scopeType === 'global' ? 'default' : scopeId.trim())
    if (!trimmedNamespace || !targetScopeId || !payload) {
      notify(t('error.invalid_argument'))
      return
    }
    submitting.current = true
    setSaving(true)
    try {
      await service.call(undefined, 'upsertConfig', {
        scope_type: scopeType,
        scope_id: targetScopeId,
        namespace: trimmedNamespace,
        config: payload,
        // Never adopt a newer revision from a background refetch. A create
        // is conditional on absence, not permission to overwrite an entry.
        expected_revision: initial?.revision ?? 0,
      })
      await onSaved()
      notify(t('config.saved'))
      onClose()
    } catch (error) {
      if (problem(error) === 'invalid_state_transition') {
        notify(t(initial ? 'config.conflict' : 'config.exists'))
        await onSaved()
      } else notify(t(`error.${problem(error)}`))
    } finally {
      submitting.current = false
      setSaving(false)
    }
  }

  const title = isEdit
    ? canWrite
      ? t('config.editTitle')
      : t('config.viewTitle')
    : t('config.createTitle')

  const schemaSummary =
    trimmedNamespace === 'runtime'
      ? t('config.runtime.desc')
      : activeSchema?.description || (!hasSchema ? t('config.freeformNote') : '')

  return (
    <Dialog
      title={title}
      kind="config-dialog"
      close={onClose}
      locked={saving}
      dismissOnBackdrop={false}
      footer={
        <>
          <Button kind="ghost" disabled={saving} onClick={onClose}>
            {t('config.cancel')}
          </Button>
          {canWrite && (
            <Button submit form={formId} kind="primary" disabled={saving}>
              {saving ? t('change.pending') : t('config.save')}
            </Button>
          )}
        </>
      }
    >
      <form id={formId} className="config-modal-form" onSubmit={(e) => void save(e)}>
        {isEdit && initial ? (
          <div className="config-target-banner">
            <div className="config-target-meta">
              <strong>{initial.namespace}</strong>
              <KindBadge kind={getConfigKind(initial.namespace, schemaNamespaces)} />
              <Badge variant="secondary">{t(SCOPE_LABEL_KEYS[initial.scope_type])}</Badge>
              <span className="mono">{initial.scope_id}</span>
            </div>
            <span className="muted mono">r{initial.revision}</span>
          </div>
        ) : (
          <div className="config-create-target">
            <div className="config-field">
              <div className="config-field-label">
                <Label htmlFor={`${formId}-ns`}>{t('config.namespace')}</Label>
                {trimmedNamespace && <KindBadge kind={activeKind} />}
              </div>
              <Input
                id={`${formId}-ns`}
                variant="field"
                type="text"
                list={knownNamespaces.length > 0 ? nsDatalistId : undefined}
                placeholder={t('config.namespacePlaceholder')}
                value={namespace}
                disabled={saving}
                onChange={(e) => selectNamespace(e.target.value)}
              />
              {knownNamespaces.length > 0 && (
                <datalist id={nsDatalistId}>
                  {knownNamespaces.map((ns) => (
                    <option key={ns} value={ns} />
                  ))}
                </datalist>
              )}
              <small className="muted">{t('config.namespaceHint')}</small>
              {knownNamespaces.length > 0 && (
                <div className="config-quick-ns">
                  {knownNamespaces.map((ns) => {
                    const kind = getConfigKind(ns, schemaNamespaces)
                    return (
                      <button
                        key={ns}
                        type="button"
                        className={`config-ns-chip ${trimmedNamespace === ns ? 'active' : ''}`}
                        disabled={saving}
                        onClick={() => selectNamespace(ns)}
                      >
                        <span>{ns}</span>
                        <span className="config-ns-chip-tag">{t(KIND_LABEL_KEYS[kind])}</span>
                      </button>
                    )
                  })}
                </div>
              )}
            </div>

            <div className="config-form-meta">
              <div className="config-field">
                <Label htmlFor={`${formId}-scope-type`}>{t('config.scopeType')}</Label>
                <Select
                  value={scopeType}
                  disabled={saving}
                  onValueChange={(val) => {
                    const next = val as ConfigScopeType
                    setScopeType(next)
                    if (next === 'global') setScopeId('default')
                    else if (next === 'service' && snapshot.health?.service_name)
                      setScopeId(snapshot.health.service_name)
                    else if (next === 'queue') setScopeId(snapshot.queues?.[0]?.queue ?? 'default')
                    else if (next === 'worker') setScopeId(workers[0]?.worker_id ?? '')
                  }}
                >
                  <SelectTrigger id={`${formId}-scope-type`}>
                    <SelectValue />
                  </SelectTrigger>
                  <SelectContent>
                    {SCOPES.map((st) => (
                      <SelectItem key={st} value={st}>
                        {t(SCOPE_LABEL_KEYS[st])} ({st})
                      </SelectItem>
                    ))}
                  </SelectContent>
                </Select>
              </div>
              <div className="config-field">
                <Label htmlFor={`${formId}-scope-id`}>{t('config.scopeId')}</Label>
                <Input
                  id={`${formId}-scope-id`}
                  variant="field"
                  type="text"
                  list={scopeType !== 'global' && scopeSuggestions.size > 0 ? scopeDatalistId : undefined}
                  value={scopeType === 'global' ? 'default' : scopeId}
                  disabled={saving || scopeType === 'global'}
                  onChange={(e) => setScopeId(e.target.value)}
                />
                {scopeType !== 'global' && scopeSuggestions.size > 0 && (
                  <datalist id={scopeDatalistId}>
                    {[...scopeSuggestions].sort().map((item) => (
                      <option key={item} value={item} />
                    ))}
                  </datalist>
                )}
              </div>
            </div>
          </div>
        )}

        <p className="config-hint muted">
          {schemaSummary ? `${schemaSummary} · ` : ''}
          {t('config.scopeHint')}
        </p>

        <div className="config-freeform-head">
          <Tabs value={editorMode} onValueChange={(v) => switchEditorMode(v as 'visual' | 'json')}>
            <TabsList>
              <TabsTrigger value="visual">
                {hasSchema ? t('config.modeForm') : t('config.modeKv')}
              </TabsTrigger>
              <TabsTrigger value="json">{t('config.modeJson')}</TabsTrigger>
            </TabsList>
          </Tabs>
          {!hasSchema && editorMode === 'visual' && canWrite && (
            <Button kind="ghost compact" disabled={saving} onClick={addFreeformRow}>
              + {t('config.addField')}
            </Button>
          )}
        </div>

        {editorMode === 'json' ? (
          <Suspense fallback={<Loading />}>
            <JsonEditor
              value={rawJson}
              onChange={setRawJson}
              readOnly={!canWrite || saving}
              formatLabel={t('config.jsonFormat')}
              validLabel={t('config.jsonValid')}
              invalidLabel={t('config.jsonInvalid')}
            />
          </Suspense>
        ) : hasSchema ? (
          <div className="config-schema-fields">
            {propKeys.map((key) => {
              const def = props[key] ?? {}
              const val = Object.hasOwn(values, key) ? values[key] : undefined
              const base = inherited[key]
              const inheritLabel = base
                ? t('config.inheritedFrom', {
                    scope: t(SCOPE_LABEL_KEYS[base.scope]),
                    value: formatConfigValue(base.value),
                  })
                : def.default !== undefined
                  ? t('config.defaultHint', { value: formatConfigValue(def.default) })
                  : t('config.inherit')
              const choices = def.enum ?? (def.type === 'boolean' ? [true, false] : undefined)
              const selected =
                choices?.findIndex((opt) => JSON.stringify(opt) === JSON.stringify(val)) ?? -1
              const runtimeKeys = trimmedNamespace === 'runtime' ? RUNTIME_FIELD_KEYS[key] : undefined
              const label = runtimeKeys ? t(runtimeKeys.title) : (def.title ?? key)
              const description = runtimeKeys ? t(runtimeKeys.desc) : def.description
              const fieldId = `cfg-${service.id}-${trimmedNamespace}-${key}`
              return (
                <div key={key} className="config-field">
                  <Label htmlFor={fieldId} className="config-field-label">
                    <span>{label}</span>
                    {label !== key && (
                      <Badge variant="secondary" className="mono px-1.5 py-0 text-[11px] font-normal">
                        {key}
                      </Badge>
                    )}
                  </Label>
                  {choices ? (
                    <Select
                      value={selected === -1 ? INHERIT_SENTINEL : String(selected)}
                      disabled={!canWrite || saving}
                      onValueChange={(next) =>
                        updateField(key, next === INHERIT_SENTINEL ? undefined : choices[Number(next)])
                      }
                    >
                      <SelectTrigger id={fieldId}>
                        <SelectValue />
                      </SelectTrigger>
                      <SelectContent>
                        <SelectItem value={INHERIT_SENTINEL}>{inheritLabel}</SelectItem>
                        {choices.map((opt, index) => (
                          <SelectItem key={JSON.stringify(opt)} value={String(index)}>
                            {typeof opt === 'boolean'
                              ? t(opt ? 'config.boolTrue' : 'config.boolFalse')
                              : opt === ''
                                ? '""'
                                : formatConfigValue(opt)}
                          </SelectItem>
                        ))}
                      </SelectContent>
                    </Select>
                  ) : def.type === 'object' || def.type === 'array' ? (
                    <Textarea
                      id={fieldId}
                      className="mono"
                      disabled={!canWrite || saving}
                      placeholder={inheritLabel}
                      value={
                        Object.hasOwn(structured, key)
                          ? structured[key]
                          : (JSON.stringify(val, null, 2) ?? '')
                      }
                      onChange={(e) => setStructured({ ...structured, [key]: e.target.value })}
                    />
                  ) : def.type === 'integer' || def.type === 'number' ? (
                    <Input
                      id={fieldId}
                      variant="field"
                      type="number"
                      min={def.minimum}
                      max={def.maximum}
                      step={def.type === 'integer' ? 1 : 'any'}
                      placeholder={inheritLabel}
                      disabled={!canWrite || saving}
                      value={val === undefined ? '' : String(val)}
                      onChange={(e) => {
                        if (e.target.value === '') updateField(key, undefined)
                        else {
                          const num = Number(e.target.value)
                          if (Number.isFinite(num)) updateField(key, num)
                        }
                      }}
                    />
                  ) : (
                    <Input
                      id={fieldId}
                      variant="field"
                      type="text"
                      placeholder={inheritLabel}
                      disabled={!canWrite || saving}
                      value={val === undefined ? '' : String(val)}
                      onChange={(e) => updateField(key, e.target.value || undefined)}
                    />
                  )}
                  {description && <small className="muted">{description}</small>}
                </div>
              )
            })}
          </div>
        ) : (
          <div className="config-kv-editor">
            {freeformRows.map((row) => (
              <div key={row.id} className="config-kv-editor-row">
                <Input
                  variant="field"
                  type="text"
                  aria-label={t('config.fieldKey')}
                  placeholder={t('config.fieldKey')}
                  disabled={!canWrite || saving}
                  value={row.key}
                  onChange={(e) => updateFreeformRow(row.id, { key: e.target.value })}
                />
                <Select
                  value={row.type}
                  disabled={!canWrite || saving}
                  onValueChange={(v) => updateFreeformRow(row.id, { type: v as FreeformType })}
                >
                  <SelectTrigger aria-label={t('config.fieldType')}>
                    <SelectValue />
                  </SelectTrigger>
                  <SelectContent>
                    <SelectItem value="string">{t('config.typeString')}</SelectItem>
                    <SelectItem value="number">{t('config.typeNumber')}</SelectItem>
                    <SelectItem value="boolean">{t('config.typeBoolean')}</SelectItem>
                    <SelectItem value="json">{t('config.typeJson')}</SelectItem>
                  </SelectContent>
                </Select>
                {row.type === 'boolean' ? (
                  <Select
                    value={row.value === 'false' ? 'false' : 'true'}
                    disabled={!canWrite || saving}
                    onValueChange={(v) => updateFreeformRow(row.id, { value: v })}
                  >
                    <SelectTrigger aria-label={t('config.fieldValue')}>
                      <SelectValue />
                    </SelectTrigger>
                    <SelectContent>
                      <SelectItem value="true">{t('config.boolTrue')}</SelectItem>
                      <SelectItem value="false">{t('config.boolFalse')}</SelectItem>
                    </SelectContent>
                  </Select>
                ) : (
                  <Input
                    variant="field"
                    type={row.type === 'number' ? 'number' : 'text'}
                    step="any"
                    aria-label={t('config.fieldValue')}
                    placeholder={row.type === 'json' ? '["a","b"]' : t('config.fieldValue')}
                    disabled={!canWrite || saving}
                    value={row.value}
                    onChange={(e) => updateFreeformRow(row.id, { value: e.target.value })}
                  />
                )}
                {canWrite && (
                  <Button
                    kind="ghost compact"
                    disabled={saving}
                    title={t('config.removeField')}
                    onClick={() => removeFreeformRow(row.id)}
                  >
                    ×
                  </Button>
                )}
              </div>
            ))}
          </div>
        )}

        <p className="config-guard muted">{t('config.noSecrets')}</p>
      </form>
    </Dialog>
  )
}

function DeleteConfigDialog({
  entry,
  kind,
  deleting,
  onClose,
  onConfirm,
}: {
  entry: ConfigView
  kind: ConfigKind
  deleting: boolean
  onClose: () => void
  onConfirm: () => Promise<void>
}) {
  const { t } = useLocale()
  return (
    <Dialog
      title={t('config.deleteTitle')}
      close={onClose}
      locked={deleting}
      footer={
        <>
          <Button kind="ghost" disabled={deleting} onClick={onClose}>
            {t('config.cancel')}
          </Button>
          <Button kind="danger" disabled={deleting} onClick={() => void onConfirm()}>
            {deleting ? t('change.pending') : t('config.deleteConfirm')}
          </Button>
        </>
      }
    >
      <div className="config-target-banner">
        <div className="config-target-meta">
          <strong>{entry.namespace}</strong>
          <KindBadge kind={kind} />
          <Badge variant="secondary">{t(SCOPE_LABEL_KEYS[entry.scope_type])}</Badge>
          <span className="mono">{entry.scope_id}</span>
        </div>
        <span className="muted mono">r{entry.revision}</span>
      </div>
      <div className="config-delete-preview">
        <ConfigChips config={entry.config} />
      </div>
      <p className="soft">{t('config.deleteHelp')}</p>
    </Dialog>
  )
}

function ConfigServicePanel({ snapshot }: { snapshot: Snapshot }) {
  const { t, fmt } = useLocale()
  const { notify } = useConsole()
  const queries = useQueryClient()
  const { service } = snapshot
  const canWrite = permitted(service, 'upsertConfig')

  const schemasQ = useQuery({
    queryKey: [service.id, 'config-schemas'],
    queryFn: ({ signal }) => service.call(signal, 'listConfigSchemas'),
  })
  const configsQ = useQuery({
    queryKey: [service.id, 'configs'],
    queryFn: ({ signal }) => service.call(signal, 'listConfigs', {}),
  })
  const workersQ = useQuery({
    queryKey: [service.id, 'workers', {}],
    queryFn: ({ signal }) => service.call(signal, 'listWorkers', {}),
  })

  const [nsFilter, setNsFilter] = useState(ALL_NAMESPACES)
  const [editor, setEditor] = useState<EditorState | null>(null)
  const [pendingDelete, setPendingDelete] = useState<ConfigView | null>(null)
  const [deleting, setDeleting] = useState(false)
  const removing = useRef(false)

  if (schemasQ.isError || configsQ.isError) {
    return (
      <Issue
        error={(schemasQ.error ?? configsQ.error) as Error}
        name={service.id}
        retry={() => {
          void schemasQ.refetch()
          void configsQ.refetch()
        }}
      />
    )
  }
  if (!schemasQ.isSuccess || !configsQ.isSuccess) return <Loading />

  const schemas = schemasQ.data.schemas
  const schemaNamespaces = new Set(schemas.map((s) => s.namespace))
  const configs = configsQ.data.configs
  const workers = workersQ.data?.workers ?? []

  const namespaces = [
    ...new Set([...schemas.map((s) => s.namespace), ...configs.map((c) => c.namespace)]),
  ].sort()
  const selectedNs = namespaces.includes(nsFilter) ? nsFilter : ALL_NAMESPACES
  const visibleConfigs =
    selectedNs === ALL_NAMESPACES ? configs : configs.filter((c) => c.namespace === selectedNs)

  async function refreshConfigs() {
    await queries.invalidateQueries({ queryKey: [service.id, 'configs'] })
  }

  async function confirmDelete() {
    if (!pendingDelete || !canWrite || removing.current) return
    const current = configs.find(
      (c) =>
        c.scope_type === pendingDelete.scope_type &&
        c.scope_id === pendingDelete.scope_id &&
        c.namespace === pendingDelete.namespace,
    )
    if (
      !current ||
      current.revision !== pendingDelete.revision ||
      current.updated_at !== pendingDelete.updated_at
    ) {
      notify(t('config.conflict'))
      setPendingDelete(null)
      return
    }
    removing.current = true
    setDeleting(true)
    try {
      const result = await service.call(undefined, 'deleteConfig', {
        scope_type: pendingDelete.scope_type,
        scope_id: pendingDelete.scope_id,
        namespace: pendingDelete.namespace,
      })
      await refreshConfigs()
      notify(t(result.deleted ? 'config.deleted' : 'error.not_found'))
      setPendingDelete(null)
    } catch (error) {
      notify(t(`error.${problem(error)}`))
    } finally {
      removing.current = false
      setDeleting(false)
    }
  }

  const defaultCreateNs =
    selectedNs !== ALL_NAMESPACES
      ? selectedNs
      : (schemas.find((s) => s.namespace === 'runtime')?.namespace ?? schemas[0]?.namespace ?? 'runtime')

  return (
    <section className="panel config-panel" aria-label={service.id}>
      <div className="panel-head config-panel-head">
        <div>
          <strong>{snapshot.title}</strong>
          <span className="muted"> · {t('config.entries', { count: visibleConfigs.length })}</span>
        </div>
        <div className="config-toolbar">
          {namespaces.length > 1 && (
            <Tabs value={selectedNs} onValueChange={setNsFilter}>
              <TabsList aria-label={t('config.namespace')}>
                <TabsTrigger value={ALL_NAMESPACES}>{t('config.allNamespaces')}</TabsTrigger>
                {namespaces.map((ns) => (
                  <TabsTrigger key={ns} value={ns}>
                    {ns}
                  </TabsTrigger>
                ))}
              </TabsList>
            </Tabs>
          )}
          {canWrite ? (
            <Button
              kind="primary compact"
              onClick={() => setEditor({ mode: 'create', namespace: defaultCreateNs })}
            >
              {t('config.new')}
            </Button>
          ) : (
            <Badge variant="secondary">{t('role.read')}</Badge>
          )}
        </div>
      </div>

      <div className="config-list">
        {visibleConfigs.length === 0 ? (
          <Empty title={t('config.empty')} />
        ) : (
          visibleConfigs.map((entry) => {
            const kind = getConfigKind(entry.namespace, schemaNamespaces)
            return (
              <div
                key={`${entry.namespace}:${entry.scope_type}:${entry.scope_id}`}
                className="data-row config-row"
              >
                <div className="config-identity">
                  <div className="config-ns-line">
                    <strong>{entry.namespace}</strong>
                    <KindBadge kind={kind} />
                  </div>
                  <div className="config-scope-line">
                    <Badge variant="secondary" className="px-1.5 py-0 text-[11px]">
                      {t(SCOPE_LABEL_KEYS[entry.scope_type])}
                    </Badge>
                    <span className="muted mono">{entry.scope_id}</span>
                  </div>
                </div>
                <ConfigChips config={entry.config} />
                <div className="muted mono">r{entry.revision}</div>
                <div className="muted">{fmt.time(entry.updated_at)}</div>
                <div className="config-actions">
                  <Button kind="ghost compact" onClick={() => setEditor({ mode: 'edit', entry })}>
                    {canWrite ? t('config.edit') : t('config.view')}
                  </Button>
                  {canWrite && (
                    <Button kind="ghost compact" onClick={() => setPendingDelete(entry)}>
                      {t('config.delete')}
                    </Button>
                  )}
                </div>
              </div>
            )
          })
        )}
      </div>

      {editor && (
        <ConfigEditorDialog
          key={
            editor.mode === 'edit'
              ? `edit:${editor.entry.namespace}:${editor.entry.scope_type}:${editor.entry.scope_id}:${editor.entry.revision}`
              : `create:${editor.namespace}`
          }
          editor={editor}
          snapshot={snapshot}
          schemas={schemas}
          schemaNamespaces={schemaNamespaces}
          configs={configs}
          workers={workers}
          knownNamespaces={namespaces}
          canWrite={canWrite}
          onClose={() => setEditor(null)}
          onSaved={refreshConfigs}
        />
      )}

      {pendingDelete && (
        <DeleteConfigDialog
          entry={pendingDelete}
          kind={getConfigKind(pendingDelete.namespace, schemaNamespaces)}
          deleting={deleting}
          onClose={() => setPendingDelete(null)}
          onConfirm={confirmDelete}
        />
      )}
    </section>
  )
}

export function ConfigsPage() {
  const { visible } = useConsole()
  const { t } = useLocale()
  return (
    <div className="page">
      <div className="page-head">
        <div>
          <h1>{t('page.configs')}</h1>
          <p className="muted">{t('filter.configs')}</p>
        </div>
      </div>
      {visible.map((snapshot) => (
        <ConfigServicePanel key={snapshot.service.id} snapshot={snapshot} />
      ))}
    </div>
  )
}
