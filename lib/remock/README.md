# remock

An in-memory Redis test double for Node.js 26+. No server or dependencies.

## Usage

Each instance owns a store. Use `duplicate()` to share it across connections.

```js
import Remock from 'remock'

const redis = new Remock()
const reader = redis.duplicate()

await redis.hset('prices', 'tea', 3)
await reader.hget('prices', 'tea') // '3'
```

## Scripts

`eval()` uses the script text to look up a synchronous JavaScript handler.
Register it once per process.

```js
const lookup = "return redis.call('HGET', KEYS[1], ARGV[1])"
Remock.handlers.set(lookup, (db, [key], [field]) => db.hget(key, field))

await redis.eval(lookup, 1, 'prices', 'tea') // '3'
```

## Snapshots

Snapshots preserve data and settings. Handlers stay on the class.

```js
const json = JSON.stringify(redis)
await redis.quit()
const restored = Remock.from(json)

await restored.eval(lookup, 1, 'prices', 'tea') // '3'
```

## Tests

```sh
node --run test
```

## Author

[@nicholaswmin](https://github.com/nicholaswmin)
