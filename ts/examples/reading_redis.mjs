import { JobLoom } from 'jobloom/worker'
import { RedisBackend } from 'jobloom/redis'

const url = process.env.JOBLOOM_DEMO_REDIS_URL
if (!url) throw new Error('Set JOBLOOM_DEMO_REDIS_URL')
const backend = await RedisBackend.open({ url, keyPrefix: 'reading' })
try {
  const app = new JobLoom({ backend })
  app.registerJob('article.reading_time', ({ payload }) => {
    const characters = Array.from(payload.body).length
    return { title: payload.title, seconds: Math.ceil(characters / 5) }
  })

  const { job } = await app.enqueue('article.reading_time', {
    title: '海边散步',
    body: '清晨的海风吹过松林，小路的尽头是一片蓝色的大海。',
  })
  await app.runOnce()

  const saved = await app.backend.getJob(job.id)
  if (saved.status !== 'completed') throw new Error('Job did not complete')
  console.log(`${saved.status} | ${saved.result.title} | ${saved.result.seconds} s`)
} finally {
  await backend.close()
}
