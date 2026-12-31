import { JobLoom } from 'jobloom/worker'
import { SQLiteBackend } from 'jobloom/sqlite'

const backend = await SQLiteBackend.open({ path: 'articles.db', autoMigrate: true })
try {
  const app = new JobLoom({ backend })
  const { job } = await app.enqueue('search.index', {
    slug: 'seaside',
    title: '海边散步',
    body: '清晨的海风吹过松林，小路的尽头是一片蓝色的大海。',
  })
  console.log('queued:', job.id)
} finally {
  await backend.close()
}
