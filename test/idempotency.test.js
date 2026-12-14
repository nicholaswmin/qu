import { test } from 'node:test'

import Redis from './utils/redis/index.js'
import Removal from './utils/removal/index.js'
import { Job, Queue } from '../index.js'

const redis = new Redis()

test('A job', async t => {
  let first, second

  t.before(async () => {
    await redis.start()
    first = redis.connect()
    second = await redis.connectNode()
  })

  t.after(() => redis.stop())

  t.beforeEach(async t => {
    await redis.reset()
    t.queue = new Queue(first, Job)
    t.first = new Removal('maths', t.queue)
    t.second = new Removal('maths', new Queue(second, Job))

    await t.queue.add(new Job('maths'))
    await t.queue.add(new Job('physics'))
  })

  await t.test('run once', async t => {
    t.beforeEach(async t => {
      await t.first.run()
      t.remaining = await t.queue.take('alice')
      t.extra = await t.queue.take('alice', 50)
    })

    await t.test('applies the requested change', t => {
      t.assert.deepStrictEqual([t.remaining.id, t.extra], ['physics', null])
    })
  })

  await t.test('run twice in succession', async t => {
    t.beforeEach(async t => {
      await t.first.run()
      await t.second.run()
      t.remaining = await t.queue.take('alice')
      t.extra = await t.queue.take('alice', 50)
    })

    await t.test('has the same effect as one run', t => {
      t.assert.deepStrictEqual([t.remaining.id, t.extra], ['physics', null])
    })
  })

  await t.test('run twice concurrently', async t => {
    t.beforeEach(async t => {
      await Promise.all([t.first.run(), t.second.run()])
      t.remaining = await t.queue.take('alice')
      t.extra = await t.queue.take('alice', 50)
    })

    await t.test('has the same effect as one run', t => {
      t.assert.deepStrictEqual([t.remaining.id, t.extra], ['physics', null])
    })
  })
})
