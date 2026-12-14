import { test } from 'node:test'

import Task from './utils/task/index.js'
import { Queue } from '../index.js'

test('An in-memory queue', async t => {
  t.beforeEach(async t => {
    t.producer = new Queue(Task)
    await t.producer.eject('maths')
    t.original = await t.producer.add(new Task('maths'))
  })

  await t.test('when a worker asks for the same job type', async t => {
    t.beforeEach(async t => {
      t.job = await new Queue(Task).take('alice', 100)
    })

    await t.test('delivers the original job', t => {
      t.assert.strictEqual(t.job.entryId, t.original)
    })
  })

  await t.test('when a worker asks for a different job type', async t => {
    t.beforeEach(async t => {
      t.job = await new Queue().take('bob', 50)
    })

    await t.test('withholds the job', t => {
      t.assert.strictEqual(t.job, null)
    })
  })

  await t.test('when another worker completes the job', async t => {
    t.beforeEach(async t => {
      const worker = new Queue(Task)
      const job = await worker.take('alice', 100)

      job.result.resolve()
      await worker.process(job)
      t.next = await t.producer.add(new Task('maths'))
    })

    await t.test('accepts new work for the same ID', t => {
      t.assert.notStrictEqual(t.next, t.original)
    })
  })
})
