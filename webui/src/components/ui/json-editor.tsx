import { defaultKeymap, history, historyKeymap } from '@codemirror/commands'
import { json, jsonParseLinter } from '@codemirror/lang-json'
import { bracketMatching, HighlightStyle, syntaxHighlighting } from '@codemirror/language'
import { linter, lintGutter } from '@codemirror/lint'
import { Compartment, EditorState } from '@codemirror/state'
import {
  EditorView,
  highlightActiveLine,
  highlightActiveLineGutter,
  keymap,
  lineNumbers,
} from '@codemirror/view'
import { tags } from '@lezer/highlight'
import { useEffect, useRef } from 'react'
import { Button } from '@/components/ui/button'
import { cn } from '@/lib/utils'

const jsonHighlight = syntaxHighlighting(
  HighlightStyle.define([
    { tag: tags.propertyName, color: 'var(--accent)' },
    { tag: tags.string, color: 'var(--positive)' },
    { tag: tags.number, color: 'var(--warning)' },
    { tag: [tags.bool, tags.null], color: 'var(--negative)' },
    { tag: tags.punctuation, color: 'var(--muted)' },
  ]),
)

const consoleEditorTheme = EditorView.theme({
  '&': {
    backgroundColor: 'var(--surface)',
    color: 'var(--text)',
    fontSize: '13px',
    fontFamily: 'var(--mono)',
    minHeight: '180px',
    maxHeight: '340px',
  },
  '.cm-scroller': {
    overflow: 'auto',
    fontFamily: 'var(--mono)',
    lineHeight: '1.55',
  },
  '.cm-content': {
    padding: '8px 0',
    caretColor: 'var(--accent)',
  },
  '.cm-line': {
    padding: '0 10px',
  },
  '.cm-gutters': {
    backgroundColor: 'var(--raised)',
    color: 'var(--muted)',
    borderRight: '1px solid var(--border)',
    fontSize: '12px',
  },
  '.cm-activeLine': {
    backgroundColor: 'var(--hover)',
  },
  '.cm-activeLineGutter': {
    backgroundColor: 'var(--hover)',
    color: 'var(--text)',
  },
  '.cm-selectionBackground, &.cm-focused .cm-selectionBackground': {
    backgroundColor: 'var(--selected)',
  },
  '.cm-cursor': {
    borderLeftColor: 'var(--accent)',
  },
  '.cm-tooltip': {
    backgroundColor: 'var(--raised)',
    border: '1px solid var(--border)',
    color: 'var(--text)',
  },
})

function parseObject(source: string): object | null {
  try {
    const parsed: unknown = JSON.parse(source, (_, v: unknown) => {
      if (typeof v === 'number' && !Number.isFinite(v)) throw new RangeError()
      return v
    })
    return parsed && typeof parsed === 'object' && !Array.isArray(parsed) ? parsed : null
  } catch {
    return null
  }
}

export function JsonEditor({
  value,
  onChange,
  readOnly = false,
  formatLabel,
  validLabel,
  invalidLabel,
  className,
}: {
  value: string
  onChange: (next: string) => void
  readOnly?: boolean
  formatLabel: string
  validLabel: string
  invalidLabel: string
  className?: string
}) {
  const hostRef = useRef<HTMLDivElement>(null)
  const viewRef = useRef<EditorView | null>(null)
  const readOnlyComp = useRef(new Compartment())
  const onChangeRef = useRef(onChange)
  onChangeRef.current = onChange
  const initialValueRef = useRef(value)

  useEffect(() => {
    const host = hostRef.current
    if (!host) return
    const view = new EditorView({
      state: EditorState.create({
        doc: initialValueRef.current,
        extensions: [
          lineNumbers(),
          highlightActiveLine(),
          highlightActiveLineGutter(),
          history(),
          bracketMatching(),
          json(),
          jsonHighlight,
          consoleEditorTheme,
          lintGutter(),
          linter(jsonParseLinter(), { delay: 200 }),
          keymap.of([...defaultKeymap, ...historyKeymap]),
          readOnlyComp.current.of([]),
          EditorView.updateListener.of((update) => {
            if (update.docChanged) {
              onChangeRef.current(update.state.doc.toString())
            }
          }),
        ],
      }),
      parent: host,
    })
    viewRef.current = view
    return () => {
      view.destroy()
      viewRef.current = null
    }
  }, [])

  useEffect(() => {
    // A rejected save toggles readOnly twice. Keep the same document,
    // selection and undo history instead of remounting with the first draft.
    viewRef.current?.dispatch({
      effects: readOnlyComp.current.reconfigure([
        EditorState.readOnly.of(readOnly),
        EditorView.editable.of(!readOnly),
      ]),
    })
  }, [readOnly])

  useEffect(() => {
    const view = viewRef.current
    if (!view) return
    const current = view.state.doc.toString()
    if (current !== value) {
      view.dispatch({
        changes: { from: 0, to: current.length, insert: value },
      })
    }
  }, [value])

  const parsed = parseObject(value)
  const syntaxIssue = parsed === null

  function handleFormat() {
    if (!readOnly && parsed) onChange(JSON.stringify(parsed, null, 2))
  }

  return (
    <div
      data-slot="json-editor"
      className={cn('overflow-hidden rounded-lg border border-input bg-background', className)}
    >
      <div className="flex items-center justify-between gap-2 border-b border-border bg-muted px-2.5 py-1.5 text-xs">
        <span className={cn('flex items-center gap-1.5', syntaxIssue ? 'bad' : 'good')}>
          <span className={cn('dot', syntaxIssue ? 'bad' : 'good')} aria-hidden="true" />
          <span>{syntaxIssue ? invalidLabel : validLabel}</span>
        </span>
        {!readOnly && (
          <Button type="button" variant="ghost" size="sm" disabled={!!syntaxIssue} onClick={handleFormat}>
            {formatLabel}
          </Button>
        )}
      </div>
      <div ref={hostRef} />
    </div>
  )
}
