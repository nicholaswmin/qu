[![tests][badge]][ci]

# qu

> A tiny, reliable-“ish” queue

Delegates state semantics to [Redis streams][re-stream].

```sh
npm i github:nicholaswmin/qu
```

Each queue handles one job class.

### Adding Jobs

Extend `Job` and wire in some work.

```js
import { Job, Queue } from 'qu'

class Mail extends Job {
  run() {
    return Mail.announce()
  }
}
```

Create a `queue` and call `queue.add()`.

```js
import Redis from 'ioredis'

const redis = new Redis()
const queue = new Queue(redis, Mail)

await queue.add(new Mail())
```

Start the `queue`.

```js
const ctrl = new AbortController()
const proc = queue.run('courier', { signal: ctrl.signal })
```

Stop the `queue`.

```js
ctrl.abort()
await proc
await redis.quit()
```

## Tests

```sh
npm ci
npm test
```

*Requires Node.js v26 or later.*

## License

[MIT][license] © 2026 nicholaswmin

[badge]: https://github.com/nicholaswmin/qu/actions/workflows/test.yml/badge.svg
[ci]: https://github.com/nicholaswmin/qu/actions/workflows/test.yml
[re-stream]: https://redis.io/docs/latest/develop/data-types/streams/
[license]: LICENSE
