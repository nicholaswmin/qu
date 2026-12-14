[![tests][badge]][tests]

# qu

> featherlight job queue built on (redis) streams

## Usage

Each queue handles one job class.

### Adding jobs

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
const controller = new AbortController()
const running = queue.run('courier', { signal: controller.signal })
```

Stop the `queue`.

```js
controller.abort()
await running
await redis.quit()
```

## Tests

```sh
npm ci
node --run test
```

*Requires Node.js v26 or later.*

## License

[MIT][license] © 2026 nicholaswmin

[badge]: https://img.shields.io/badge/tests-67%20cases-blue
[tests]: #tests
[license]: LICENSE
