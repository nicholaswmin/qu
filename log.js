export default async function record(queue, job, operation, run) {
  const sending = operation === 'send'
  let message = sending ? undefined : job.entryId

  const log = (mark, level = 'INFO', error) => console.log(JSON.stringify({
    time: new Date().toISOString(),
    level,
    msg: `io.bitpaper.job.${operation}.${mark}`,
    'io.bitpaper.job.type': job.constructor.name,
    'io.bitpaper.session.id': String(job.id),
    'user.id': job.userId,
    'messaging.system.name': 'redis',
    'messaging.operation.type': operation,
    'messaging.operation.name': sending ? 'XADD' : 'process',
    'messaging.destination.name': queue,
    'messaging.message.id': message,
    'exception.type': error?.name,
    'exception.message': error?.message,
    'exception.stacktrace': error?.stack
  }))

  log('start')
  try {
    const result = await run()

    if (sending)
      message = result

    log('end')
    return result
  } catch (error) {
    log('exception', sending ? 'WARN' : 'ERROR', error)
    throw error
  }
}
