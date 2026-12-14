import { setTimeout as wait } from 'node:timers/promises'

import Remock from './lib/remock/index.js'
import handlers from './handlers.js'
import record from './log.js'
import { add, release } from './scripts.js'

const memory = new Remock(handlers)

export class Job {
  constructor(id = crypto.randomUUID()) {
    this.id = id
  }
}

export class Queue {
  #redis
  #Job
  #name
  #keys
  #concurrency

  constructor(redis, JobType, options) {
    if (typeof redis === 'function')
      [redis, JobType, options] = [undefined, redis, JobType]

    const { concurrency = 1 } = options ?? {}

    if (!Number.isSafeInteger(concurrency) || concurrency < 1)
      throw new RangeError('Concurrency must be a positive integer')

    this.#redis = redis ?? memory
    this.#Job = JobType ?? Job
    this.#name = this.#Job.name.toLowerCase()
    this.#keys = [this.#name, `${this.#name}:active`]
    this.#concurrency = concurrency
  }

  add(job) {
    if (!(job instanceof this.#Job))
      throw new TypeError(`Expected a ${this.#Job.name} job`)

    return record(this.#name, job, 'send', async () => {
      const { id, userId } = job
      const data = JSON.stringify({ id, userId })

      while (true) {
        const entry = await this.#redis.eval(add, 2, ...this.#keys, id, data)

        if (entry)
          return entry

        await wait(100)
      }
    })
  }

  eject(id) {
    return this.#redis.eval(release, 2, ...this.#keys, id)
  }

  async take(consumer, timeout = 5000) {
    const reader = this.#redis.duplicate()

    try {
      const [job] = await this.#read(reader, consumer, 1, timeout)

      return job ?? null
    } finally {
      reader.disconnect()
    }
  }

  process(job) {
    const { id, entryId } = job

    if (!(job instanceof this.#Job) || !entryId)
      throw new TypeError('Expected a delivered job')

    return record(this.#name, job, 'process', async () => {
      const finish = () =>
        this.#redis.eval(release, 2, ...this.#keys, id, entryId)
      let result

      try {
        result = await job.run()
      } catch (cause) {
        await finish().catch(error => {
          throw new AggregateError([cause, error], 'Job and cleanup failed',
            { cause })
        })
        throw cause
      }

      await finish()
      return result
    })
  }

  async run(consumer, { signal } = {}) {
    const reader = this.#redis.duplicate()
    const active = new Set()
    let available

    try {
      while (!signal?.aborted) {
        const free = this.#concurrency - active.size

        if (!free) {
          available = Promise.withResolvers()
          await available.promise
          available = undefined
          continue
        }

        const jobs = await this.#read(reader, consumer, free, 250)

        for (const job of jobs) {
          const settled = () => {
            active.delete(task)
            available?.resolve()
          }
          const task = this.process(job).then(settled, settled)

          active.add(task)
        }
      }
    } finally {
      reader.disconnect()
      await Promise.all(active)
    }
  }

  async #read(reader, consumer, count, timeout) {
    const read = () => reader.xreadgroup('GROUP', 'workers', consumer,
      'COUNT', count, 'BLOCK', timeout, 'STREAMS', this.#name, '>')

    const records = await read().catch(async error => {
      if (!error.message.startsWith('NOGROUP'))
        throw error

      await reader.xgroup('CREATE', this.#name, 'workers', 0, 'MKSTREAM')
        .catch(error => {
          if (!error.message.startsWith('BUSYGROUP'))
            throw error
        })

      return read()
    })

    if (!records)
      return []

    const [[, entries]] = records

    return entries.map(([entryId, [, data]]) => {
      const { id, userId } = JSON.parse(data)
      const job = new this.#Job(id)

      job.entryId = entryId
      if (userId != null)
        job.userId = userId

      return job
    })
  }
}
