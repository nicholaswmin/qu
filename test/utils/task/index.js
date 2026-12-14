import { EventEmitter } from 'node:events'

import { Job } from '../../../index.js'

export default class Task extends Job {
  static events = new EventEmitter()

  result = Promise.withResolvers()

  run() {
    Task.events.emit('start', this)

    return this.result.promise
  }
}
