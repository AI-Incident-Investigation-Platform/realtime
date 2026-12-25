ACQUIRE = """
local key = KEYS[1]
local now = tonumber(ARGV[1])
redis.call('ZREMRANGEBYSCORE', key, '-inf', now)
if redis.call('ZCARD', key) >= tonumber(ARGV[3]) then return 0 end
redis.call('ZADD', key, tonumber(ARGV[2]), ARGV[4])
redis.call('EXPIRE', key, tonumber(ARGV[5]))
return 1
"""

RENEW = """
local expiry = redis.call('ZSCORE', KEYS[1], ARGV[1])
if not expiry or tonumber(expiry) <= tonumber(ARGV[2]) then return 0 end
redis.call('ZADD', KEYS[1], tonumber(ARGV[3]), ARGV[1])
redis.call('EXPIRE', KEYS[1], tonumber(ARGV[4]))
local revisions = {}
for i = 2, #KEYS do
    revisions[i-1] = tonumber(redis.call('GET', KEYS[i]) or '0')
end
return revisions
"""
