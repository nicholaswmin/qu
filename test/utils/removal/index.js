import { Job } from '../../../index.js'

export default class Removal extends Job {
  constructor(id, queue) {
    super(id)
    this.queue = queue
  }

  run() {
    return this.queue.eject(this.id)
  }
}
