import Redis from '../utils/redis/index.js'

export const globalSetup = () => new Redis().sweep()
