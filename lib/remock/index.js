import { isAsyncFunction } from 'node:util/types'

class Stream {
  constructor({ sequence = 0, entries, groups = [] } = {}) {
    this.sequence = sequence
    this.entries = new Map(entries)
    this.groups = new Map(groups.map(([name, ready, pending]) =>
      [name, { ready: new Set(ready), pending: new Map(pending) }]))
  }

  toJSON() {
    return {
      sequence: this.sequence,
      entries: [...this.entries],
      groups: Array.from(this.groups, ([name, { ready, pending }]) =>
        [name, [...ready], [...pending]])
    }
  }

  create(name, offset) {
    if (this.groups.has(name))
      throw new Error('BUSYGROUP Consumer Group name already exists')

    const ready = new Set(offset === '$' ? [] : this.entries.keys())
    this.groups.set(name, { ready, pending: new Map() })
    return 'OK'
  }

  append(fields) {
    const id = `${++this.sequence}-0`
    this.entries.set(id, fields.map(String))

    for (const group of this.groups.values())
      group.ready.add(id)

    return id
  }

  read(group, consumer, count) {
    const batch = []

    for (const id of group.ready) {
      group.ready.delete(id)
      group.pending.set(id, consumer)
      batch.push([id, [...this.entries.get(id)]])

      if (batch.length === count)
        break
    }

    return batch
  }

  remove(id) {
    for (const group of this.groups.values()) {
      group.ready.delete(id)
      group.pending.delete(id)
    }

    return this.entries.delete(id) ? 1 : -1
  }
}

class Store {
  streams = new Map()
  hashes = new Map()
  waiting = new Set()
  closed = false
  maxmemory = 0
  minReplicas = 0

  stream(key) {
    if (!this.streams.has(key))
      this.streams.set(key, new Stream())

    return this.streams.get(key)
  }

  #writable() {
    if (this.minReplicas)
      throw new Error('NOREPLICAS Not enough good replicas to write.')
  }

  hget(key, field) {
    return this.hashes.get(key)?.get(String(field)) ?? null
  }

  hset(key, field, value) {
    this.#writable()
    const fields = this.hashes.get(key) ?? new Map()
    const added = !fields.has(String(field))

    fields.set(String(field), String(value))
    this.hashes.set(key, fields)
    return Number(added)
  }

  hdel(key, field) {
    this.#writable()
    const fields = this.hashes.get(key)
    if (!fields?.delete(String(field)))
      return 0

    if (!fields.size)
      this.hashes.delete(key)

    return 1
  }

  xadd(key, id, ...fields) {
    this.#writable()
    if (id !== '*' || !fields.length || fields.length % 2)
      throw new Error('Expected XADD key * field value ...')

    return this.stream(key).append(fields)
  }

  xdelex(key, policy, ids, count, ...entries) {
    this.#writable()
    if (policy !== 'DELREF' || ids !== 'IDS' || +count !== entries.length)
      throw new Error('Expected XDELEX key DELREF IDS count id ...')

    const stream = this.streams.get(key)
    return entries.map(id => stream?.remove(id) ?? -1)
  }

  info(section) {
    if (section === 'clients')
      return `blocked_clients:${this.waiting.size}\r\n`
    if (section === 'memory')
      return `used_memory:${this.bytes}\r\nmaxmemory:${this.maxmemory}\r\n`

    throw new Error('Unsupported INFO section')
  }

  wake() {
    for (const waiter of this.waiting)
      if (waiter.group.ready.size)
        waiter.finish(waiter.read())
  }

  get bytes() {
    let bytes = 0
    for (const stream of this.streams.values())
      for (const fields of stream.entries.values())
        for (const field of fields)
          bytes += Buffer.byteLength(field)

    return bytes
  }
}

export default class Remock {
  static handlers = new Map()

  #store
  #owner

  constructor(handlers, store) {
    if (handlers)
      Remock.handlers = handlers

    this.#owner = !store
    this.#store = store ?? new Store()
  }

  toJSON() {
    const { streams, hashes, maxmemory, minReplicas } = this.#db

    return {
      __type: 'Remock@1',
      maxmemory,
      minReplicas,
      streams: [...streams],
      hashes: Array.from(hashes, ([name, fields]) => [name, [...fields]])
    }
  }

  static from(json) {
    return JSON.parse(json, Remock.reviver)
  }

  static reviver(_, value) {
    if (value?.__type !== 'Remock@1')
      return value

    const redis = new Remock()
    const store = redis.#store
    store.maxmemory = value.maxmemory
    store.minReplicas = value.minReplicas

    for (const [name, stream] of value.streams)
      store.streams.set(name, new Stream(stream))

    for (const [name, fields] of value.hashes)
      store.hashes.set(name, new Map(fields))

    return redis
  }

  get #db() {
    if (!this.#store || this.#store.closed)
      throw new Error('Connection is closed.')

    return this.#store
  }

  duplicate() {
    return new Remock(undefined, this.#db)
  }

  disconnect() {
    if (!this.#store)
      return

    if (this.#owner)
      this.#store.closed = true

    for (const waiter of this.#store.waiting)
      if (this.#owner || waiter.client === this)
        waiter.finish(null, new Error('Connection is closed.'))

    this.#store = null
  }

  async quit() {
    this.disconnect()
    return 'OK'
  }

  async eval(script, count, ...args) {
    const db = this.#db
    const handler = Remock.handlers.get(script)

    if (!handler)
      throw new Error('Unsupported script')
    if (isAsyncFunction(handler))
      throw new TypeError('Script handlers must be synchronous')
    if (!Number.isInteger(count) || count < 0 || count > args.length)
      throw new RangeError('Invalid number of keys')

    const keys = args.slice(0, count).map(String)
    const argv = args.slice(count).map(String)

    try {
      return handler(db, keys, argv)
    } finally {
      db.wake()
    }
  }

  async hget(...args) {
    return this.#db.hget(...args)
  }

  async hset(...args) {
    return this.#db.hset(...args)
  }

  async hdel(...args) {
    return this.#db.hdel(...args)
  }

  async xadd(...args) {
    const id = this.#db.xadd(...args)
    this.#db.wake()
    return id
  }

  async xgroup(action, key, name, offset, option) {
    if (action !== 'CREATE' || !['0', '0-0', '$'].includes(String(offset)))
      throw new Error('Expected XGROUP CREATE key group 0|$ [MKSTREAM]')

    if (!this.#db.streams.has(key) && option !== 'MKSTREAM')
      throw new Error('ERR Stream does not exist')

    return this.#db.stream(key).create(name, offset)
  }

  async xreadgroup(action, name, consumer, ...args) {
    const [streams, key, offset] = args.splice(-3)
    if (action !== 'GROUP' || streams !== 'STREAMS' || offset !== '>')
      throw new Error('Expected GROUP group consumer ... STREAMS key >')

    const db = this.#db
    const stream = db.streams.get(key)
    const group = stream?.groups.get(name)
    if (!group)
      throw new Error('NOGROUP No such consumer group')

    let count = Infinity, block
    for (let i = 0; i < args.length; i += 2) {
      const value = Number(args[i + 1])
      if (!Number.isSafeInteger(value) || value < 0)
        throw new Error('ERR Invalid command argument')

      if (args[i] === 'COUNT' && value > 0)
        count = value
      else if (args[i] === 'BLOCK')
        block = value
      else
        throw new Error('ERR Unsupported read option')
    }

    const read = () => [[key, stream.read(group, consumer, count)]]
    if (group.ready.size)
      return read()
    if (block === undefined)
      return null

    const { promise, resolve, reject } = Promise.withResolvers()
    const waiter = {
      group, read, client: this,
      finish(value, error) {
        clearTimeout(timer)
        db.waiting.delete(waiter)
        if (error)
          reject(error)
        else
          resolve(value)
      }
    }

    const timer = block && setTimeout(() => waiter.finish(null), block)
    db.waiting.add(waiter)
    return promise
  }

  async xack(key, name, ...ids) {
    const group = this.#db.streams.get(key)?.groups.get(name)
    return ids.filter(id => group?.pending.delete(id)).length
  }

  async xdelex(...args) {
    return this.#db.xdelex(...args)
  }

  async xlen(key) {
    return this.#db.streams.get(key)?.entries.size ?? 0
  }

  async info(section) {
    return this.#db.info(section)
  }

  async config(action, key, value) {
    if (action !== 'SET')
      throw new Error('Only CONFIG SET is supported')

    if (key === 'maxmemory')
      this.#db.maxmemory = Number(value)
    else if (key === 'min-replicas-to-write')
      this.#db.minReplicas = Number(value)
    else
      throw new Error('Unsupported config key')

    return 'OK'
  }

  async flushdb() {
    for (const waiter of this.#db.waiting)
      waiter.finish(null)

    this.#db.streams.clear()
    this.#db.hashes.clear()
    return 'OK'
  }
}
