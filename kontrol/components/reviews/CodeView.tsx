'use client'

import { json } from '@codemirror/lang-json'
import { markdown } from '@codemirror/lang-markdown'
import { yaml } from '@codemirror/lang-yaml'
import { syntaxTree } from '@codemirror/language'
import type { EditorState } from '@codemirror/state'
import { EditorView } from '@codemirror/view'
import CodeMirror from '@uiw/react-codemirror'
import type { ReactCodeMirrorRef } from '@uiw/react-codemirror'
import { yamlSchema } from 'codemirror-json-schema/yaml'
import { useRef } from 'react'

import { highlighter } from '@/components/reviews/highlight'
import styles from '@/styles/reviews/Entry.module.scss'

const LANGUAGES = { yaml, json, markdown, text: () => [] }

/** The text value under the cursor, unquoted; nothing while a range is selected, which is someone editing. */
function valueAt(state: EditorState): string | null {
  const range = state.selection.main
  if (!range.empty) return null
  const node = syntaxTree(state).resolveInner(range.head)
  if (!['String', 'Literal', 'QuotedLiteral'].includes(node.type.name)) return null
  return state.doc.sliceString(node.from, node.to).replace(/^["']|["']$/g, '') || null
}

/**
 * Show text in the code editor, read-only unless `onChange` is given.
 *
 * It is the one place CodeMirror is set up. `schema` makes a YAML editor check and complete against a JSON
 * Schema; `find` marks every place a text appears; `onPick` hears the value that was clicked on and `onSelect`
 * the text that was selected, for finding one pane's text in another.
 */
export default function CodeView({
  label,
  value,
  language = 'text',
  schema,
  find,
  onChange,
  onPick,
  onSelect,
  autoFocus = false,
}: {
  label: string
  value: string
  language?: keyof typeof LANGUAGES
  schema?: object
  find?: string
  onChange?: (value: string) => void
  onPick?: (value: string) => void
  onSelect?: (text: string) => void
  /** Take the focus when the view opens. */
  autoFocus?: boolean
}) {
  const editor = useRef<ReactCodeMirrorRef>(null)
  const pick = () => {
    const state = editor.current?.view?.state
    const picked = state ? valueAt(state) : null
    if (picked) onPick?.(picked)
  }
  const select = () => {
    const text = window.getSelection()?.toString().trim()
    if (text) onSelect?.(text)
  }
  return (
    // The pane hears the editor's clicks; the editor itself is what takes the focus and the keys.
    <div className={styles.code} onClick={onPick && pick} onMouseUp={onSelect && select}>
      <CodeMirror
        ref={editor}
        value={value}
        height="100%"
        editable={onChange !== undefined}
        readOnly={onChange === undefined}
        onChange={onChange}
        autoFocus={autoFocus}
        extensions={[
          EditorView.lineWrapping,
          EditorView.contentAttributes.of({ 'aria-label': label }),
          language === 'yaml' && schema ? yamlSchema(schema) : LANGUAGES[language](),
          highlighter(find),
        ]}
      />
    </div>
  )
}
