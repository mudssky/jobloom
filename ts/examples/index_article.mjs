import { writeFile } from 'node:fs/promises'
import { JobLoom } from 'jobloom/worker'
import { SQLiteBackend } from 'jobloom/sqlite'

const backend = await SQLiteBackend.open({ path: 'articles.db' })
try {
  const app = new JobLoom({ backend })
  app.registerJob('search.index', async ({ id, payload }) => {
    const { slug, title, body } = payload
    const entry = { slug, title, excerpt: Array.from(body).slice(0, 9).join('') }
    await writeFile('search-index.json', JSON.stringify(entry))
    console.log('indexed:', id)
  })
  await app.runOnce()
} finally {
  await backend.close()
}
