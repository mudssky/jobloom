import { createHash } from 'node:crypto'
import { readFileSync } from 'node:fs'
import { Layout, Session, verifyLedger } from '../dist/sql/driver.js'
import { PGConnection } from '../dist/sql/pg-driver.js'
import { nativeConnection } from '../dist/sql/sqlite-native.js'
import { pgFixture, sqliteFixture } from './sql-fixture.mjs'

const digest = bytes => createHash('sha256').update(bytes).digest('hex')

export async function legacySql(t, name, count) {
  const f = name === 'sqlite' ? await sqliteFixture(t) : await pgFixture(t)
  const naming = { schema: f.schema, tablePrefix: 'legacy_' }
  const layout = new Layout(name, { naming })
  function load(version) {
    const suffix = version === '0001' ? '' : '_' + version
    const bytes = readFileSync(new URL('../contracts/' + name + suffix + '.sql', import.meta.url))
    return { version, checksum: digest(bytes), sql: layout.render(bytes.toString()) }
  }
  const catalog = ['0001', '0002', '0003', '0004', '0005'].slice(0, count).map(load)
  const withConnection = async run => {
    if (name === 'postgres') {
      const client = await f.pool.connect()
      try { return await run(new Session(layout, new PGConnection(client))) }
      finally { client.release(true) }
    }
    const { DatabaseSync } = await import('node:sqlite')
    const db = new DatabaseSync(f.path)
    try { return await run(new Session(layout, nativeConnection(db))) }
    finally { db.close() }
  }
  const ledger = q => q.rows('SELECT version,checksum FROM ' + q.t.schema_migrations + ' ORDER BY version LIMIT 6')
  // Exercise the real SDK ledger verifier with the historical catalog,
  // on a fresh connection both before admission and after cutover.
  const legacy = fn => withConnection(async q => {
    verifyLedger(await ledger(q), catalog)
    return fn(q)
  })
  const apply = revisions => withConnection(async q => {
    for (const revision of revisions) {
      for (const statement of revision.sql.split(';')) if (statement.trim()) await q.exec(statement)
      await q.change('INSERT INTO ' + q.t.schema_migrations + ' (version,checksum,applied_at) VALUES (?,?,?)',
        [revision.version, revision.checksum, q.stamp(await q.now())])
    }
  })
  await apply(catalog)
  return { f, naming, withConnection, ledger, legacy, migrate: version => apply([load(version)]) }
}
