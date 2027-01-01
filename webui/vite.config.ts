import { readdirSync, readFileSync, realpathSync } from 'node:fs'
import { join } from 'node:path'
import { fileURLToPath } from 'node:url'
import { type Schema, validator } from '@exodus/schemasafe'
import tailwind from '@tailwindcss/vite'
import react from '@vitejs/plugin-react'
import type { Plugin } from 'vite'
import { defineConfig } from 'vite'
import { parse } from 'yaml'

const path = (file: string) => fileURLToPath(new URL(file, import.meta.url))
const contract = path('../spec/v1/openapi.yaml')
const moduleId = 'virtual:jobloom-operations'
type Operation = {
  operationId: string
  'x-permission': string
  responses: Record<string, { content: { 'application/json': { schema: { $ref: string } } } }>
}

// Compile the public projections directly from the checked-in JSON Schema.
// TypeScript types alone cannot enforce if/then, oneOf, or closed responses.
// Only the generated predicates ship; there is no browser eval or spec fetch.
function operations(): Plugin {
  return {
    name: 'jobloom-operations',
    resolveId(id) {
      if (id === moduleId) return `\0${id}`
    },
    load(id) {
      if (id !== `\0${moduleId}`) return
      this.addWatchFile(contract)
      const doc = parse(readFileSync(contract, 'utf8')) as {
        paths: Record<string, Record<string, Operation>>
        components: { schemas: Record<string, Schema> }
      }
      const defs = JSON.parse(
        JSON.stringify(doc.components.schemas, (k, v) => {
          if (k === '$ref') return String(v).replace('#/components/schemas/', '#/$defs/')
          if (v?.format === 'int32')
            return { ...v, format: undefined, minimum: -2147483648, maximum: 2147483647 }
          return v
        }),
      ) as Record<string, Schema>
      const models = new Map<string, string>()
      const entries: string[] = []
      for (const pathItem of Object.values(doc.paths)) {
        for (const op of Object.values(pathItem)) {
          const success = Object.entries(op.responses).find(([status]) => status.startsWith('2'))
          if (!success) throw Error(`Missing success schema for ${op.operationId}`)
          const [status, response] = success
          const name = response.content['application/json'].schema.$ref.split('/').at(-1)
          if (!name || !defs[name]) throw Error(`Missing model for ${op.operationId}`)
          if (!models.has(name)) {
            const schema = {
              $schema: 'https://json-schema.org/draft/2020-12/schema',
              $defs: defs,
              $ref: `#/$defs/${name}`,
            }
            const check = validator(schema, { formatAssertion: true }).toModule()
            models.set(name, `const check_${name} = ${check};`)
          }
          const permission = JSON.stringify(op['x-permission'])
          entries.push(
            `${JSON.stringify(op.operationId)}:{status:${status},permission:${permission},valid:check_${name}}`,
          )
        }
      }
      return [...models.values(), `export const operations = {${entries.join(',')}};`].join('\n')
    },
    generateBundle(_options, bundle) {
      // pnpm keeps transitive runtime packages in its virtual store. Attribute
      // only modules included in chunks, plus the compiled schema predicates.
      const folders = new Set([
        realpathSync(path('./node_modules/@exodus/schemasafe')),
        realpathSync(path('./node_modules/tailwindcss')),
      ])
      for (const item of Object.values(bundle)) {
        if (item.type !== 'chunk') continue
        for (const id of Object.keys(item.modules)) {
          const root = /^(.*\/node_modules\/(?:@[^/]+\/)?[^/]+)\//.exec(id.replaceAll('\\', '/'))?.[1]
          if (root && !root.startsWith('\0')) folders.add(root)
        }
      }
      const notices = [...folders].map((dir) => {
        const meta = JSON.parse(readFileSync(join(dir, 'package.json'), 'utf8'))
        const license = readdirSync(dir).find((name) => /^licen[sc]e(?:\..*)?$/i.test(name))
        if (!license) throw Error(`Missing license: ${meta.name}`)
        return `${meta.name} ${meta.version}\n${readFileSync(join(dir, license), 'utf8').trim()}`
      })
      this.emitFile({ type: 'asset', fileName: 'NOTICE.txt', source: `${notices.sort().join('\n\n')}\n` })
    },
  }
}
export default defineConfig({
  base: './',
  plugins: [react(), tailwind(), operations()],
  resolve: { alias: { jobloom: path('../ts/src/index.ts'), '@': path('./src') } },
  build: {
    assetsInlineLimit: 0,
    target: 'es2022',
    sourcemap: false,
    rolldownOptions: {
      output: {
        codeSplitting: {
          groups: [
            { name: 'react', test: /node_modules\/(react|react-dom|scheduler)\// },
            { name: 'tanstack', test: /node_modules\/@tanstack\// },
            { name: 'radix', test: /node_modules\/@radix-ui\// },
          ],
        },
      },
    },
  },
  server: { fs: { allow: [path('.'), path('../ts/src')] } },
})
