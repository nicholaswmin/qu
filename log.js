export default async function record(queue, job, operation, run) {
  const sending = operation === 'send'
  let message = sending ? undefined : job.entryId

  const log = (mark, level = 'INFO', error) => console.log(JSON.stringify({
    time: new Date().toISOString(),
    level,
    msg: `qu.job.${operation}.${mark}`,
    'qu.job.type': job.constructor.name,
    'qu.job.id': String(job.id),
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
