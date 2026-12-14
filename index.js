import { setTimeout as wait } from 'node:timers/promises'

import Remock from './lib/remock/index.js'
import handlers from './handlers.js'
import record from './log.js'
import { add, release } from './scripts.js'
import stream from './stream.js'

const memory = new Remock(handlers)

export class Job {
  constructor(id = crypto.randomUUID()) {
    this.id = id
  }
}

export class Queue {
  #stream
  #Job
  #name
  #concurrency

  constructor(redis, JobType, options) {
    if (typeof redis === 'function')
      [redis, JobType, options] = [undefined, redis, JobType]

    const { concurrency = 1 } = options ?? {}

    if (!Number.isSafeInteger(concurrency) || concurrency < 1)
      throw new RangeError('Concurrency must be a positive integer')

    this.#Job = JobType ?? Job
    this.#name = this.#Job.name.toLowerCase()
    this.#stream = stream(redis ?? memory, this.#name)
    this.#concurrency = concurrency
  }

  add(job) {
    if (!(job instanceof this.#Job))
      throw new TypeError(`Expected a ${this.#Job.name} job`)

    return record(this.#name, job, 'send', async () => {
      const { id } = job
      const data = JSON.stringify({ id })

      while (true) {
        const entry = await this.#stream.eval(add, id, data)

        if (entry)
          return entry

        await wait(100)
      }
    })
  }

  eject(id) {
    return this.#stream.eval(release, id)
  }

  async take(consumer, timeout = 5000) {
    using reader = await this.#stream.reader(consumer)
    const [job] = await this.#read(reader, 1, timeout)

    return job ?? null
  }

  process(job) {
    const { id, entryId } = job

    if (!(job instanceof this.#Job) || !entryId)
      throw new TypeError('Expected a delivered job')

    return record(this.#name, job, 'process', async () => {
      const finish = () => this.#stream.eval(release, id, entryId)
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
    if (signal?.aborted)
      return

    const active = new Set()
    let available

    try {
      using reader = await this.#stream.reader(consumer, signal)

      while (!signal?.aborted) {
        const free = this.#concurrency - active.size

        if (!free) {
          available = Promise.withResolvers()
          await available.promise
          available = undefined
          continue
        }

        const jobs = await this.#read(reader, free, 250)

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
      await Promise.all(active)
    }
  }

  async #read(reader, count, timeout) {
    const read = () => reader.read(count, timeout)

    const entries = await read().catch(async error => {
      if (!error.message.startsWith('NOGROUP'))
        throw error

      await reader.create().catch(error => {
        if (!error.message.startsWith('BUSYGROUP'))
          throw error
      })

      return read()
    })

    return entries.map(([entryId, data]) => {
      const { id } = JSON.parse(data)
      const job = new this.#Job(id)

      job.entryId = entryId
      return job
    })
  }
}
