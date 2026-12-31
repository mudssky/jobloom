import { readFileSync } from 'node:fs'
import { join, resolve } from 'node:path'
import { parse } from 'parse5'

export const out = resolve('dist')
export const base = (process.env.JOBLOOM_SITE_BASE || '/').replace(/\/?$/, '/')
export const hosts = ['python', 'typescript', 'go', 'rust']
export const stores = ['memory', 'sqlite', 'postgres', 'redis']
export const routes = [
  '', 'guide/', 'guide/storage/', 'guide/console/', 'guide/http/',
  ...hosts.map(host => 'guide/' + host + '/'),
  ...hosts.flatMap(host => stores.map(store => 'examples/' + host + '/' + store + '/')),
]
export const read = path => readFileSync(path, 'utf8')
export function text(node) {
  if (node.nodeName === '#text') return node.value
  return (node.childNodes || []).map(text).join('')
}

function* elements(node) {
  if (node.tagName) yield node
  for (const child of node.childNodes || []) yield* elements(child)
}

/** Read rendered copy targets, never the source data used to generate them. */
export function page(path) {
  const dom = parse(read(join(out, path, 'index.html')))
  const tags = [...elements(dom)].map(el => ({
    name: el.tagName,
    attrs: Object.fromEntries(el.attrs.map(a => [a.name, a.value])),
    node: el,
  }))
  const ids = tags.map(t => t.attrs.id).filter(Boolean)
  const snippets = tags.filter(t => t.name === 'pre').map(t => text(t.node).trimEnd())
  const commands = tags.filter(t => t.name === 'pre' && t.attrs['data-command'] !== undefined)
    .map(t => text(t.node).trimEnd())
  const installs = Object.fromEntries(tags.filter(t => t.name === 'pre' && t.attrs['data-install'])
    .map(t => [t.attrs['data-install'], text(t.node).trimEnd()]))
  const archives = tags.filter(t => t.name === 'a' && t.attrs.href?.endsWith('.zip')).map(t => t.attrs.href)
  return { ids, snippets, commands, installs, archives, tags }
}
