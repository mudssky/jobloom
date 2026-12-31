import { MemoryBackend } from 'jobloom/worker'
import { runConformance } from './conformance.mjs'

runConformance('memory', (_t, start) => {
  let now = start
  const store = new MemoryBackend({ clock: () => now })
  return { store, advanceTo(ms) { now = ms } }
})
