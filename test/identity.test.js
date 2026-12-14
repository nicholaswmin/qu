import { test } from 'node:test'
import { once } from 'node:events'

import Redis from './utils/redis/index.js'
import Task from './utils/task/index.js'
import { Queue } from '../index.js'

const redis = new Redis()

test('A queue', async t => {
  let first, second, worker

  t.before(async () => {
    await redis.start()
    first = redis.connect()
    second = redis.connect()
    worker = redis.connect()
  })

  t.after(() => redis.stop())

  t.beforeEach(async t => {
    await redis.reset()

    t.first = new Queue(first, Task)
    t.second = new Queue(second, Task)
    t.worker = new Queue(worker, Task)
  })

  await t.test('receiving two simultaneous submissions', async t => {
    t.beforeEach(t => {
      t.runs = []
      t.mock.method(Task.prototype, 'run', function () {
        t.runs.push(this.id)
      })
    })

    await t.test('with different IDs', async t => {
      t.beforeEach(async t => {
        await Promise.all([
          t.first.add(new Task('maths')),
          t.second.add(new Task('physics'))
        ])

        await t.worker.process(await t.worker.take('alice'))
        await t.worker.process(await t.worker.take('alice'))
      })

      await t.test('runs both jobs', t => {
        t.assert.deepStrictEqual(t.runs.toSorted(), ['maths', 'physics'])
      })
    })

    await t.test('without explicit IDs', async t => {
      t.beforeEach(async t => {
        const first = new Task(), second = new Task()
        t.ids = [first.id, second.id]

        await Promise.all([t.first.add(first), t.second.add(second)])

        await t.worker.process(await t.worker.take('alice'))
        const next = await t.worker.take('alice', 200)

        if (next)
          await t.worker.process(next)
      })

      await t.test('runs each job under its own generated ID', t => {
        t.assert.notStrictEqual(t.ids[0], t.ids[1])
        t.assert.deepStrictEqual(t.runs.toSorted(), t.ids.toSorted())
      })
    })

    await t.test('with the same ID', async t => {
      t.beforeEach(async t => {
        await Promise.all([
          t.first.add(new Task('maths')),
          t.second.add(new Task('maths'))
        ])

        await t.worker.process(await t.worker.take('alice'))
        const extra = await t.worker.take('alice', 50)

        if (extra)
          await t.worker.process(extra)
      })

      await t.test('runs just one job', t => {
        t.assert.deepStrictEqual(t.runs, ['maths'])
      })
    })
  })

  await t.test('receiving a second submission for the same ID', async t => {
    t.beforeEach(async t => {
      t.original = await t.first.add(new Task('maths'))
    })

    await t.test('while the first job is waiting', async t => {
      t.beforeEach(async t => {
        await t.second.add(new Task('maths'))

        const job = await t.worker.take('alice')
        job.result.resolve(job.entryId)
        t.run = await t.worker.process(job)
        t.extra = await t.worker.take('alice', 50)
      })

      await t.test('runs only the first job', t => {
        t.assert.deepStrictEqual([t.run, t.extra], [t.original, null])
      })
    })

    await t.test('while the first job is running', async t => {
      t.beforeEach(async t => {
        const job = await t.worker.take('alice')
        const started = once(Task.events, 'start')
        const done = t.worker.process(job)

        await started
        await t.second.add(new Task('maths'))
        job.result.resolve()
        await done

        t.next = await t.worker.take('alice', 50)
      })

      await t.test('schedules no additional run', t => {
        t.assert.strictEqual(t.next, null)
      })
    })
  })
})
