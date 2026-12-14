import { test } from 'node:test'

import Redis from './utils/redis/index.js'
import Task from './utils/task/index.js'
import { Queue } from '../index.js'

const redis = new Redis()
const details = {
  'io.bitpaper.job.type': 'Task',
  'io.bitpaper.session.id': 'maths',
  'user.id': 'alice',
  'messaging.system.name': 'redis',
  'messaging.destination.name': 'task'
}

test('The console log', async t => {
  let client

  t.before(async () => {
    await redis.start()
    client = redis.connect()
  })

  t.after(() => redis.stop())

  t.beforeEach(async t => {
    await redis.reset()
    t.queue = new Queue(client, Task)
    t.task = new Task('maths')
    t.task.userId = 'alice'
    t.records = []

    t.mock.method(console, 'log', line => t.records.push(JSON.parse(line)))
  })

  await t.test('for a submission', async t => {
    const send = {
      ...details,
      'messaging.operation.type': 'send',
      'messaging.operation.name': 'XADD'
    }

    await t.test('that succeeds', async t => {
      t.beforeEach(async t => {
        t.message = await t.queue.add(t.task)
      })

      await t.test('records send.start followed by send.end', t => {
        t.assert.deepStrictEqual(t.records.map(record => record.msg), [
          'io.bitpaper.job.send.start', 'io.bitpaper.job.send.end'
        ])
        for (const record of t.records) {
          t.assert.strictEqual(record.time, new Date(record.time).toISOString())
          t.assert.partialDeepStrictEqual(record, { ...send, level: 'INFO' })
        }
        t.assert.strictEqual(t.records[1]['messaging.message.id'], t.message)
      })
    })

    await t.test('that fails', async t => {
      t.beforeEach(async t => {
        await redis.config('min-replicas-to-write', 1)
        try {
          t.failure = await t.queue.add(t.task).catch(error => error)
        } finally {
          await redis.config('min-replicas-to-write', 0)
        }
      })

      await t.test('records send.start followed by send.exception', t => {
        t.assert.deepStrictEqual(t.records.map(record => record.msg), [
          'io.bitpaper.job.send.start', 'io.bitpaper.job.send.exception'
        ])
        t.assert.partialDeepStrictEqual(t.records[1], {
          ...send,
          level: 'WARN',
          'exception.type': t.failure.name,
          'exception.message': t.failure.message,
          'exception.stacktrace': t.failure.stack
        })
      })
    })
  })

  await t.test('for an execution', async t => {
    t.beforeEach(async t => {
      const message = await t.queue.add(t.task)

      t.job = await t.queue.take('worker')
      t.records.length = 0
      t.details = {
        ...details,
        'messaging.operation.type': 'process',
        'messaging.operation.name': 'process',
        'messaging.message.id': message
      }
    })

    await t.test('that succeeds', async t => {
      t.beforeEach(async t => {
        t.job.result.resolve()
        await t.queue.process(t.job)
      })

      await t.test('records process.start followed by process.end', t => {
        t.assert.deepStrictEqual(t.records.map(record => record.msg), [
          'io.bitpaper.job.process.start', 'io.bitpaper.job.process.end'
        ])
        const expected = { ...t.details, level: 'INFO' }

        for (const record of t.records)
          t.assert.partialDeepStrictEqual(record, expected)
      })
    })

    await t.test('that fails', async t => {
      t.beforeEach(async t => {
        const done = t.queue.process(t.job)

        t.cause = new Error('Job failed')
        t.job.result.reject(t.cause)
        await t.assert.rejects(done, t.cause)
      })

      await t.test('records process.start followed by process.exception', t => {
        t.assert.deepStrictEqual(t.records.map(record => record.msg), [
          'io.bitpaper.job.process.start', 'io.bitpaper.job.process.exception'
        ])
        t.assert.partialDeepStrictEqual(t.records[1], {
          ...t.details,
          level: 'ERROR',
          'exception.type': t.cause.name,
          'exception.message': t.cause.message,
          'exception.stacktrace': t.cause.stack
        })
      })
    })
  })

  await t.test('for two submissions that reuse an ID', async t => {
    t.beforeEach(async t => {
      t.messages = []
      for (const task of [t.task, new Task('maths')]) {
        t.messages.push(await t.queue.add(task))
        const job = await t.queue.take('worker')

        job.result.resolve()
        await t.queue.process(job)
      }
    })

    await t.test('links each execution to its own submission', t => {
      const [first, second] = t.messages

      t.assert.notStrictEqual(first, second)
      t.assert.deepStrictEqual(
        t.records.map(record => record['messaging.message.id']),
        [undefined, first, first, first, undefined, second, second, second])
    })
  })
})
