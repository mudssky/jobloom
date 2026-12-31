// Local HTTP host for the article example. The worker runs in another process.
import { writeFile } from 'node:fs/promises'
import { createServer } from 'node:http'
import { JobLoom } from 'jobloom/worker'
import { SQLiteBackend } from 'jobloom/sqlite'

const backend = await SQLiteBackend.open({ path: 'articles.db', autoMigrate: true })
const app = new JobLoom({ backend })

async function publish(article) {
  await writeFile('article.json', JSON.stringify(article))
  const { job } = await app.enqueue('search.index', article)
  return job.id
}

const form = `<!doctype html><meta charset="utf-8"><title>JobLoom · Publish</title>
<h1>发布文章 / Publish an article</h1>
<form method="post" action="/publish">
  <p><label>标题 / Title <input name="title" value="海边散步" required maxlength="100"></label></p>
  <p><label>正文 / Text<br><textarea name="body" required maxlength="4000" rows="5" cols="34">清晨的海风吹过松林，小路的尽头是一片蓝色的大海。</textarea></label></p>
  <button>发布并提交索引任务 / Publish and queue</button>
</form>`

const server = createServer(async (req, res) => {
  const local = '127.0.0.1:' + server.address().port
  res.setHeader('Cache-Control', 'no-store')
  res.setHeader('Content-Security-Policy', "default-src 'none'; form-action 'self'; frame-ancestors 'none'")
  if (req.headers.host !== local) return res.writeHead(403).end()
  try {
    if (req.method === 'GET' && req.url === '/') {
      return res.writeHead(200, { 'Content-Type': 'text/html; charset=utf-8' }).end(form)
    }
    if (req.method === 'GET' && /^\/jobs\/job_[a-f0-9]{32}$/.test(req.url)) {
      const { id, status, attempts } = await backend.getJob(req.url.slice(6))
      return res.writeHead(200, { 'Content-Type': 'application/json' })
        .end(JSON.stringify({ id, status, attempts }))
    }
    if (req.method !== 'POST' || req.url !== '/publish') return res.writeHead(404).end()
    if (req.headers.origin !== 'http://' + local) return res.writeHead(403).end()
    if (req.headers['content-type']?.split(';', 1)[0].trim().toLowerCase() !== 'application/x-www-form-urlencoded') return res.writeHead(415).end()
    const chunks = []
    let bytes = 0
    for await (const chunk of req) {
      bytes += chunk.length
      if (bytes > 65536) return res.writeHead(413).end()
      chunks.push(chunk)
    }
    const data = new URLSearchParams(Buffer.concat(chunks).toString())
    const title = data.get('title')?.trim()
    const body = data.get('body')?.trim()
    if (!title || !body || title.length > 100 || body.length > 4000) return res.writeHead(400).end()
    const id = await publish({ slug: 'seaside', title, body })
    const url = '/jobs/' + encodeURIComponent(id)
    res.writeHead(202, { 'Content-Type': 'text/html; charset=utf-8', Location: url })
      .end(`<p>已入队 / Queued</p><a href="${url}">查看状态 / Check status</a>`)
  } catch (error) {
    if (error.code === 'not_found') return res.writeHead(404).end()
    res.writeHead(503).end('Check the article and the original queue before retrying.')
  }
})
server.listen(0, '127.0.0.1', () => console.log('http://127.0.0.1:' + server.address().port))
for (const signal of ['SIGTERM', 'SIGINT']) {
  process.once(signal, () => server.close(() => backend.close()))
}
