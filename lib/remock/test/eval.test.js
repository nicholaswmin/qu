import { test } from 'node:test'
import Remock from '../index.js'

test('A client with script handlers', async t => {
  t.before(() => {
    Remock.handlers = new Map([
      ['put', (db, [key], [field, value]) => db.hset(key, field, value)],
      ['read', (db, [key], [field]) => db.hget(key, field)],
      ['write pair', (db, keys, values) =>
        keys.map((key, i) => db.xadd(key, '*', 'value', values[i]))]
    ])
  })

  t.beforeEach(t => {
    t.client = new Remock()
  })

  t.afterEach(t => t.client.disconnect())
  t.after(() => Remock.handlers.clear())

  await t.test('when another connection writes a field', async t => {
    t.beforeEach(async t => {
      await t.client.duplicate().eval('put', 1, 'prices', 'tea', 3)
      t.price = await t.client.eval('read', 1, 'prices', 'tea')
    })

    await t.test('reads the new value as a string', t => {
      t.assert.strictEqual(t.price, '3')
    })
  })

  await t.test('with a reader waiting for two entries', async t => {
    await t.test('when a script appends both', async t => {
      t.beforeEach(async t => {
        await t.client.xgroup('CREATE', 'events', 'group', 0, 'MKSTREAM')
        const reader = t.client.duplicate()
        const read = reader.xreadgroup('GROUP', 'group', 'alice',
          'COUNT', 2, 'BLOCK', 500, 'STREAMS', 'events', '>')

        t.assert.match(await t.client.info('clients'), /blocked_clients:1/)
        t.ids = await t.client.eval('write pair', 2, 'events', 'events', 1, 2)
        t.batch = await read
      })

      await t.test('delivers both entries together', t => {
        t.assert.deepStrictEqual(t.batch, [['events', [
          [t.ids[0], ['value', '1']],
          [t.ids[1], ['value', '2']]
        ]]])
      })
    })
  })

  await t.test('when an unknown script is submitted', async t => {
    await t.test('rejects it', async t => {
      await t.assert.rejects(t.client.eval('unknown', 0), /Unsupported script/)
    })
  })

  await t.test('when the original server shuts down', async t => {
    t.beforeEach(async t => {
      await t.client.eval('put', 1, 'prices', 'tea', 3)
      t.reader = t.client.duplicate()
      t.json = JSON.stringify(t.client)
      await t.client.quit()
    })

    await t.test('closes its other connections', async t => {
      await t.assert.rejects(t.reader.hget('prices', 'tea'), /closed/i)
    })

    await t.test('starting a fresh server', async t => {
      t.beforeEach(async t => {
        const fresh = new Remock()
        t.price = await fresh.eval('read', 1, 'prices', 'tea')
      })

      await t.test('runs the handler against an empty store', t => {
        t.assert.strictEqual(t.price, null)
      })
    })

    await t.test('restoring the snapshot', async t => {
      t.beforeEach(async t => {
        const restored = Remock.from(t.json)
        t.price = await restored.eval('read', 1, 'prices', 'tea')
      })

      await t.test('runs the handler against the restored data', t => {
        t.assert.strictEqual(t.price, '3')
      })
    })
  })
})
