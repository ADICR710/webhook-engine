const path = require('path');
require('dotenv').config({ path: path.resolve(__dirname, '../../.env') });
const Redis = require('ioredis');

const redis = new Redis(process.env.REDIS_URL, {
  maxRetriesPerRequest: 3,
});

redis.on('error', (err) => {
  console.error('Redis connection error:', err.message);
});

module.exports = { redis };
