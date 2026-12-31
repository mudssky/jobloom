import { JobLoom } from '../../ts/src/worker'
import { task } from './article'

/** Each run owns a fresh volatile store; no input or receipt outlives this page. */
export async function runArticle(article: {title: string; body: string}) {
  const app = new JobLoom()
  app.registerJob(task, ({ payload }) => {
    if (!payload || typeof payload !== 'object' || Array.isArray(payload) ||
        typeof payload.title !== 'string' || typeof payload.body !== 'string') {
      throw new Error('Expected an article')
    }
    return { title: payload.title, seconds: Math.ceil(Array.from(payload.body).length / 5) }
  })
  const { job } = await app.enqueue(task, article)
  await app.runOnce()
  const saved = await app.backend.getJob(job.id)
  const result = saved.result
  if (saved.status !== 'completed' || !result || typeof result !== 'object' ||
      Array.isArray(result) || typeof result.title !== 'string' || typeof result.seconds !== 'number') {
    throw new Error('Missing completed reading-time job')
  }
  return {id: saved.id, status: saved.status, attempts: saved.attempts, result: {title: result.title, seconds: result.seconds}}
}
