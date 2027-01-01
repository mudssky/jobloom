import { createConnection, createServer } from 'node:net'
import { once } from 'node:events'

/** A loopback-only link for this test's client. The independent peer
 * always talks to the real Redis endpoint without passing through here. */
export async function proxy(t, options, online = true) {
  const endpoint = new URL(options.url)
  if (endpoint.protocol !== 'redis:') throw new Error('fault tests require a disposable non-TLS Redis server')
  const target = { host: endpoint.hostname.replace(/^\[|\]$/g, ''), port: Number(endpoint.port || 6379) }
  const sockets = new Set()
  const state = {
    admissions: 0,
    dropAdmission: false,
    cleanups: 0,
    dropCleanup: false,
    cooldowns: 0,
    dropCooldown: false,
    dropStep: false,
    stepCommits: 0,
    dropDelivery: false,
    dropSettlement: false,
    readScript: false,
    writeScript: false,
    setOnline(enabled) {
      online = enabled
      if (!online) for (const socket of sockets) socket.destroy()
    },
  }
  const server = createServer(client => {
    if (!online) { client.destroy(); return }
    const upstream = createConnection(target)
    function stop() {
      client.destroy()
      upstream.destroy()
      sockets.delete(client)
      sockets.delete(upstream)
    }
    for (const socket of [client, upstream]) {
      sockets.add(socket)
      socket.on('error', stop)
      socket.once('close', stop)
      socket.setNoDelay(true)
    }
    // Observe only script command names; never log or retain auth frames.
    client.on('data', bytes => {
      if (bytes.includes('\r\nEVAL_RO\r\n')) state.readScript = true
      if (bytes.includes('\r\nEVAL\r\n') || bytes.includes('\r\nEVALSHA\r\n')) state.writeScript = true
      if (bytes.includes('\r\ncommit_step\r\n')) state.stepCommits++
      if (bytes.includes('\r\ncooldown_resource\r\n')) state.cooldowns++
    })
    client.pipe(upstream)
    let incoming = Buffer.alloc(0)
    upstream.on('data', bytes => {
      incoming = Buffer.concat([incoming, bytes])
      while (incoming.length) {
        const header = incoming.indexOf('\r\n')
        if (header < 0) return
        const from = header + 2
        let end = from
        if (incoming[0] === 36) { // RESP2 bulk reply: $length CRLF body CRLF
          const length = Number(incoming.toString('ascii', 1, header))
          if (!Number.isSafeInteger(length) || length < -1 || length > 16 << 20) { stop(); return }
          if (length >= 0) {
            end += length + 2
            if (end > incoming.length) return
            let reply
            try { reply = JSON.parse(incoming.toString('utf8', from, from + length)) } catch { /* not a dispatcher reply */ }
            if (state.dropStep && state.stepCommits && reply?.data === true) {
              state.dropStep = false
              stop()
              return
            }
            if (state.dropDelivery && reply?.data?.outcome === 'enqueued' && reply.data.schedule_id) {
              state.dropDelivery = false
              stop()
              return
            }
            if (state.dropSettlement && reply?.data?.status === 'completed' && reply.data.run_id) {
              state.dropSettlement = false
              stop()
              return
            }
            // The armed cooldown is the only operation returning a future
            // instant. Never drop a monitor's ordinary TIME response.
            if (state.dropCooldown && typeof reply?.data === 'number' && reply.data > Date.now() + 1000) {
              state.dropCooldown = false
              stop()
              return
            }
            if (typeof reply?.data?.deduplicated === 'boolean') {
              state.admissions++
              // The authoritative script has committed. Do not forward even a
              // partial acknowledgement for the specifically armed admission.
              if (state.dropAdmission) {
                state.dropAdmission = false
                stop()
                return
              }
            }
            if (typeof reply?.data?.jobs === 'number' && typeof reply.data.schedule_runs === 'number') {
              state.cleanups++
              if (state.dropCleanup) {
                state.dropCleanup = false
                stop()
                return
              }
            }
          }
        }
        client.write(incoming.subarray(0, end))
        incoming = incoming.subarray(end)
      }
    })
  })
  server.listen({ host: 'localhost', port: 0 })
  await once(server, 'listening')
  t.after(async () => {
    state.setOnline(false)
    await new Promise(resolve => server.close(resolve))
  })
  const address = server.address()
  endpoint.hostname = address.family === 'IPv6' ? '[' + address.address + ']' : address.address
  endpoint.port = String(address.port)
  return { link: state, options: { ...options, url: endpoint.toString() } }
}
