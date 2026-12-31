// The native SQLite APIs are synchronous. Run managed connection calls in
// their own thread so a busy writer cannot stall the host or its heartbeats.
import { parentPort } from 'node:worker_threads'
import type { Value } from './driver.js'
import { openNative, SQLiteBusyError, sqliteError } from './sqlite-native.js'
import type { NativeOptions } from './sqlite-native.js'

export type Operation =
  | { op: 'open'; options: NativeOptions }
  | { op: 'close' }
  | { op: 'query' | 'execute'; sql: string; values: Value[] }

let connection: Awaited<ReturnType<typeof openNative>>

parentPort!.on('message', async (request: Operation) => {
  try {
    if (request.op === 'open') connection = await openNative(request.options)
    else if (request.op === 'close') connection.close()
    else {
      const result = await connection.conn[request.op](request.sql, request.values)
      parentPort!.postMessage({ result })
      return
    }
    parentPort!.postMessage({ result: 0 })
  } catch (error) {
    const failure = sqliteError(error)
    parentPort!.postMessage({ error: failure.code, busy: failure instanceof SQLiteBusyError ? failure.sqliteCode : undefined })
  }
})
