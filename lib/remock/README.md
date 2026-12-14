# remock

In-memory Redis mock.  
Bare min. of cmds, for stream-“ish” stuff.

You may be looking for [ioredis-mock][io-mock]

## Usage

Use `new Remock()` for the first client.  
Additional clients use the standard `duplicate()`.

```js
import Remock from 'remock'

const redis = new Remock()
const reader = redis.duplicate()

await redis.hset('prices', 'tea', 3)
await reader.hget('prices', 'tea') // '3'
```

## Scripts

No Lua, but you can pass JS:

```js
const lookup = "return redis.call('HGET', KEYS[1], ARGV[1])"
Remock.handlers.set(lookup, (db, [key], [field]) => db.hget(key, field))

await redis.eval(lookup, 1, 'prices', 'tea') // '3'
```

## Snapshots

Serialise <-> revive data and settings.  
Handlers carry over in the same process. Rest is dropped.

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

## License

[MIT][license] © 2026 [@nicholaswmin][author]

[io-mock]: https://github.com/stipsan/ioredis-mock
[license]: ../../LICENSE
[author]: https://github.com/nicholaswmin
