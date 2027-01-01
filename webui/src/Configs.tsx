import { useQuery, useQueryClient } from '@tanstack/react-query'
import type { ConfigSchemaView, ConfigScopeType, ConfigView } from 'jobloom'
import { useState } from 'react'
import { useConsole } from './context'
import { permitted, problem } from './data'
import type { Snapshot } from './domain'
import { useLocale } from './i18n'
import { Button, Empty, Issue, Loading } from './ui'

interface PropSchema {
  type?: string
  title?: string
  description?: string
  minimum?: number
  maximum?: number
  enum?: unknown[]
  default?: unknown
}

const SCOPES: readonly ConfigScopeType[] = ['global', 'service', 'queue', 'worker']

function extractProps(schema: ConfigSchemaView | undefined): Record<string, PropSchema> {
  if (!schema || typeof schema.schema !== 'object' || schema.schema === null) return {}
  const raw = (schema.schema as Record<string, unknown>).properties
  if (!raw || typeof raw !== 'object' || Array.isArray(raw)) return {}
  return raw as Record<string, PropSchema>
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

  const [namespace, setNamespace] = useState('runtime')
  const [scopeType, setScopeType] = useState<ConfigScopeType>('queue')
  const [scopeId, setScopeId] = useState('default')
  const [values, setValues] = useState<Record<string, unknown>>({})
  const [rawJson, setRawJson] = useState('{}')
  const [saving, setSaving] = useState(false)

  const schemas = schemasQ.isSuccess ? schemasQ.data.schemas : []
  const configs = configsQ.isSuccess ? configsQ.data.configs : []
  const activeSchema = schemas.find((s) => s.namespace === namespace)
  const props = extractProps(activeSchema)
  const propKeys = Object.keys(props)

  function loadEntry(entry: ConfigView) {
    setNamespace(entry.namespace)
    setScopeType(entry.scope_type)
    setScopeId(entry.scope_id)
    setValues({ ...entry.config })
    setRawJson(JSON.stringify(entry.config, null, 2))
  }

  function updateField(key: string, next: unknown) {
    const copy = { ...values }
    if (next === '' || next === undefined) delete copy[key]
    else copy[key] = next
    setValues(copy)
    setRawJson(JSON.stringify(copy, null, 2))
  }

  async function save(e: React.FormEvent) {
    e.preventDefault()
    if (!canWrite || saving) return
    let payload: Record<string, unknown> = values
    if (propKeys.length === 0) {
      try {
        const parsed: unknown = JSON.parse(rawJson)
        if (!parsed || typeof parsed !== 'object' || Array.isArray(parsed)) {
          notify(t('error.invalid_argument'))
          return
        }
        payload = parsed as Record<string, unknown>
      } catch {
        notify(t('error.invalid_argument'))
        return
      }
    }
    setSaving(true)
    try {
      const existing = configs.find(
        (c) => c.namespace === namespace && c.scope_type === scopeType && c.scope_id === scopeId,
      )
      await service.call(undefined, 'upsertConfig', {
        scope_type: scopeType,
        scope_id: scopeType === 'global' ? 'default' : scopeId.trim(),
        namespace,
        config: payload,
        expected_revision: existing?.revision,
      })
      await queries.invalidateQueries({ queryKey: [service.id, 'configs'] })
      notify(t('config.saved'))
    } catch (error) {
      notify(t(`error.${problem(error)}`))
    } finally {
      setSaving(false)
    }
  }

  async function remove(entry: ConfigView) {
    if (!canWrite || saving) return
    setSaving(true)
    try {
      await service.call(undefined, 'deleteConfig', {
        scope_type: entry.scope_type,
        scope_id: entry.scope_id,
        namespace: entry.namespace,
      })
      await queries.invalidateQueries({ queryKey: [service.id, 'configs'] })
      notify(t('config.deleted'))
    } catch (error) {
      notify(t(`error.${problem(error)}`))
    } finally {
      setSaving(false)
    }
  }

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

  return (
    <section className="panel config-panel">
      <div className="panel-head">
        <div>
          <strong>{snapshot.title}</strong>
          <span className="muted"> · {t('config.entries', { count: configs.length })}</span>
        </div>
        <span className="muted">{canWrite ? t('config.editable') : t('app.off')}</span>
      </div>

      <div className="config-list">
        {configs.length === 0 ? (
          <Empty title={t('config.empty')} />
        ) : (
          configs.map((entry) => (
            <div
              key={`${entry.namespace}:${entry.scope_type}:${entry.scope_id}`}
              className="data-row config-row"
            >
              <div>
                <strong>{entry.namespace}</strong>
                <div className="muted">
                  {entry.scope_type} / {entry.scope_id}
                </div>
              </div>
              <div className="mono config-json">{JSON.stringify(entry.config)}</div>
              <div className="muted">r{entry.revision}</div>
              <div className="muted">{fmt.time(entry.updated_at)}</div>
              <div className="config-actions">
                <Button kind="ghost compact" onClick={() => loadEntry(entry)}>
                  {t('config.edit')}
                </Button>
                {canWrite && (
                  <Button kind="ghost compact" disabled={saving} onClick={() => void remove(entry)}>
                    {t('config.delete')}
                  </Button>
                )}
              </div>
            </div>
          ))
        )}
      </div>

      <form className="config-form" onSubmit={(e) => void save(e)}>
        <div className="config-form-meta">
          <label className="config-field">
            <span>{t('config.namespace')}</span>
            <select
              value={namespace}
              onChange={(e) => {
                setNamespace(e.target.value)
                setValues({})
                setRawJson('{}')
              }}
            >
              {schemas.map((s) => (
                <option key={s.namespace} value={s.namespace}>
                  {s.namespace}
                </option>
              ))}
            </select>
          </label>
          <label className="config-field">
            <span>{t('config.scopeType')}</span>
            <select
              value={scopeType}
              onChange={(e) => {
                const next = e.target.value as ConfigScopeType
                setScopeType(next)
                if (next === 'global') setScopeId('default')
              }}
            >
              {SCOPES.map((st) => (
                <option key={st} value={st}>
                  {st}
                </option>
              ))}
            </select>
          </label>
          <label className="config-field">
            <span>{t('config.scopeId')}</span>
            <input
              type="text"
              value={scopeType === 'global' ? 'default' : scopeId}
              disabled={scopeType === 'global'}
              onChange={(e) => setScopeId(e.target.value)}
            />
          </label>
        </div>

        {activeSchema?.description && <p className="muted">{activeSchema.description}</p>}

        {propKeys.length > 0 ? (
          <div className="config-schema-fields">
            {propKeys.map((key) => {
              const def = props[key] ?? {}
              const val = values[key]
              const label = def.title ?? key
              const fieldId = `cfg-${service.id}-${namespace}-${key}`
              return (
                <div key={key} className="config-field">
                  <label htmlFor={fieldId}>{label}</label>
                  {def.type === 'boolean' ? (
                    <select
                      id={fieldId}
                      value={val === undefined ? '' : String(val)}
                      disabled={!canWrite}
                      onChange={(e) =>
                        updateField(key, e.target.value === '' ? undefined : e.target.value === 'true')
                      }
                    >
                      <option value="">{t('config.inherit')}</option>
                      <option value="true">true</option>
                      <option value="false">false</option>
                    </select>
                  ) : Array.isArray(def.enum) ? (
                    <select
                      id={fieldId}
                      value={val === undefined ? '' : String(val)}
                      disabled={!canWrite}
                      onChange={(e) => updateField(key, e.target.value === '' ? undefined : e.target.value)}
                    >
                      <option value="">{t('config.inherit')}</option>
                      {def.enum.map((opt) => (
                        <option key={String(opt)} value={String(opt)}>
                          {String(opt)}
                        </option>
                      ))}
                    </select>
                  ) : def.type === 'integer' || def.type === 'number' ? (
                    <input
                      id={fieldId}
                      type="number"
                      min={def.minimum}
                      max={def.maximum}
                      step={def.type === 'integer' ? 1 : 'any'}
                      placeholder={t('config.inherit')}
                      disabled={!canWrite}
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
                    <input
                      id={fieldId}
                      type="text"
                      placeholder={t('config.inherit')}
                      disabled={!canWrite}
                      value={val === undefined ? '' : String(val)}
                      onChange={(e) => updateField(key, e.target.value)}
                    />
                  )}
                  {def.description && <small className="muted">{def.description}</small>}
                </div>
              )
            })}
          </div>
        ) : (
          <label className="config-field">
            <span>JSON</span>
            <textarea
              rows={4}
              disabled={!canWrite}
              value={rawJson}
              onChange={(e) => setRawJson(e.target.value)}
            />
          </label>
        )}

        <div className="config-form-foot">
          <span className="muted">{t('config.noSecrets')}</span>
          <Button submit kind="primary" disabled={!canWrite || saving}>
            {t('config.save')}
          </Button>
        </div>
      </form>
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
