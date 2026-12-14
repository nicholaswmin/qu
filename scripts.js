export const add = `
  local stream, active = KEYS[1], KEYS[2]
  local id, data = ARGV[1], ARGV[2]
  local current = redis.call('HGET', active, id)
  if current then return current end

  local memory = redis.call('INFO', 'memory')
  local limit = tonumber(memory:match('maxmemory:(%d+)'))
  local used = tonumber(memory:match('used_memory:(%d+)'))
  if limit > 0 and used >= 0.8 * limit then return false end

  local entry = redis.call('XADD', stream, '*', 'job', data)
  redis.call('HSET', active, id, entry)
  return entry
`

export const release = `
  local stream, active = KEYS[1], KEYS[2]
  local id, expected = ARGV[1], ARGV[2]
  local current = redis.call('HGET', active, id)
  if not current or (expected and expected ~= current) then return 0 end

  redis.call('XDELEX', stream, 'DELREF', 'IDS', 1, current)
  return redis.call('HDEL', active, id)
`
