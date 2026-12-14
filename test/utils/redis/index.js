import { spawn } from 'node:child_process'
import { once } from 'node:events'
import { glob, mkdtemp, rm } from 'node:fs/promises'
import { connect } from 'node:net'
import { tmpdir } from 'node:os'
import { join } from 'node:path'
import { createInterface } from 'node:readline'
import Client from 'ioredis'
import { createClient } from 'redis'

import pkg from '../../../package.json' with { type: 'json' }

const prefix = `${pkg.name}-redis-`

export default class Redis {
  #dir
  #server
  #clients
  #control

  get #socket() {
    return join(this.#dir, 'redis.sock')
  }

  async start() {
    this.#clients = new DisposableStack()
    this.#dir ??= await mkdtemp(join(tmpdir(), `${prefix}${process.pid}-`))

    const url = await this.restart()

    this.#control = this.connect()
    return url
  }

  connect() {
    const client = new Client({ path: this.#socket })

    this.#clients.defer(() => client.disconnect())
    return client
  }

  async connectNode(options) {
    const client = createClient({ ...options, socket: { path: this.#socket } })

    this.#clients.defer(() => client.destroy())
    return client.connect()
  }

  async restart() {
    await this.#terminate()

    const socket = this.#socket

    this.#server = spawn('redis-server', [
      '--port', '0', '--unixsocket', socket, '--dir', this.#dir,
      '--save', '', '--appendonly', 'yes', '--appendfsync', 'always'
    ], { stdio: ['ignore', 'pipe', 'inherit'] })

    await once(this.#server, 'spawn')

    const input = this.#server.stdout

    for await (const line of createInterface({ input }))
      if (/ready to accept connections/i.test(line)) {
        input.resume()
        return `unix://${socket}`
      }

    throw new Error('redis-server exited before accepting connections')
  }

  reset() {
    return this.#control.flushdb()
  }

  pause(ms, mode = 'ALL') {
    return this.#control.client('PAUSE', ms, mode)
  }

  resume() {
    return this.#control.client('UNPAUSE')
  }

  config(name, value) {
    return this.#control.config('SET', name, value)
  }

  async memory() {
    const info = await this.#control.info('memory')

    return Number(info.match(/^used_memory:(\d+)/m)[1])
  }

  async blockedClients() {
    const info = await this.#control.info('clients')

    return Number(info.match(/^blocked_clients:(\d+)/m)[1])
  }

  crash() {
    return this.#terminate('SIGKILL')
  }

  async stop() {
    this.#clients.dispose()
    await this.#terminate()
    await rm(this.#dir, { recursive: true, force: true })
    this.#dir = undefined
  }

  async sweep() {
    for await (const entry of glob(`${prefix}*`, {
      cwd: tmpdir(), withFileTypes: true
    })) {
      const owner = /^(\d+)-\w{6}$/.exec(entry.name.slice(prefix.length))

      if (!entry.isDirectory() || !owner)
        continue

      try {
        process.kill(Number(owner[1]), 0)
        continue
      } catch (error) {
        if (error.code !== 'ESRCH')
          throw error
      }

      const dir = join(tmpdir(), entry.name)

      try {
        const socket = connect(join(dir, 'redis.sock'))

        await once(socket, 'connect')
        socket.write('SHUTDOWN NOSAVE\r\n')
        await once(socket, 'close')
      } catch (error) {
        if (!['ENOENT', 'ECONNREFUSED'].includes(error.code))
          throw error
      }

      await rm(dir, { recursive: true, force: true })
    }
  }

  async #terminate(signal = 'SIGTERM') {
    if (this.#server?.kill(signal))
      await once(this.#server, 'exit')
  }
}
