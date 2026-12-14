import { addAbortListener } from 'node:events'

const group = 'workers'

export default function stream(client, key) {
  const keys = [key, `${key}:active`]

  if (typeof client.xReadGroup === 'function')
    return {
      eval: (script, ...args) =>
        client.eval(script, { keys, arguments: args.map(String) }),
      reader: (consumer, signal) => nodeReader(client, key, consumer, signal)
    }

  return {
    eval: (script, ...args) =>
      client.eval(script, keys.length, ...keys, ...args),
    reader: consumer => ioReader(client, key, consumer)
  }
}

function ioReader(client, key, consumer) {
  const reader = client.duplicate()

  return {
    [Symbol.dispose]: () => reader.disconnect(),
    create: () => reader.xgroup('CREATE', key, group, 0, 'MKSTREAM'),
    async read(count, timeout) {
      const streams = await reader.xreadgroup('GROUP', group, consumer,
        'COUNT', count, 'BLOCK', timeout, 'STREAMS', key, '>')

      const entries = streams?.[0][1] ?? []
      return entries.map(([id, [, data]]) => [id, data])
    }
  }
}

async function nodeReader(client, key, consumer, signal) {
  if (!client.isOpen)
    throw new Error('Connect the Redis client before taking jobs')

  const reader = client.duplicate()

  reader.on('error', error => {
    if (client.listenerCount('error'))
      client.emit('error', error)
  })

  try {
    using abort = signal && addAbortListener(signal, () => reader.destroy())
    await reader.connect()
  } catch (error) {
    reader.destroy()
    if (signal?.aborted)
      return

    throw error
  }

  return {
    [Symbol.dispose]: () => reader.destroy(),
    create: () => reader.xGroupCreate(key, group, '0', { MKSTREAM: true }),
    async read(count, timeout) {
      const streams = await reader.xReadGroup(group, consumer,
        { key, id: '>' }, { COUNT: count, BLOCK: timeout })

      const messages = streams?.[0].messages ?? []
      return messages.map(({ id, message }) => [id, message.job])
    }
  }
}
