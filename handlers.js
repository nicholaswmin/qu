import { add, release } from './scripts.js'

const enqueue = (redis, [stream, active], [id, data]) => {
  const current = redis.hget(active, id)
  if (current)
    return current

  if (redis.maxmemory > 0 && redis.bytes >= 0.8 * redis.maxmemory)
    return null

  const entry = redis.xadd(stream, '*', 'job', data)
  redis.hset(active, id, entry)
  return entry
}

const remove = (redis, [stream, active], [id, expected]) => {
  const current = redis.hget(active, id)
  if (!current || (expected !== undefined && expected !== current))
    return 0

  redis.xdelex(stream, 'DELREF', 'IDS', 1, current)
  return redis.hdel(active, id)
}

export default new Map([
  [add, enqueue],
  [release, remove]
])
