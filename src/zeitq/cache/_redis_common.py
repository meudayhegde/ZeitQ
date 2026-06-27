"""Lua scripts and helpers shared by the Redis backends."""

# Atomically pop the earliest-due members of a sorted set.
# KEYS[1] = sorted set key, ARGV[1] = max score (inclusive), ARGV[2] = limit.
# Returns the popped members (lowest score first). Because the script touches a
# single key, it is safe on Redis Cluster as long as that key maps to one slot.
POP_DUE_LUA = """
local due = redis.call('ZRANGEBYSCORE', KEYS[1], '-inf', ARGV[1], 'LIMIT', 0, ARGV[2])
if #due > 0 then
    redis.call('ZREM', KEYS[1], unpack(due))
end
return due
"""

# Compare-and-extend: only refresh the TTL if we still own the lock.
RENEW_LOCK_LUA = """
if redis.call('GET', KEYS[1]) == ARGV[1] then
    return redis.call('SET', KEYS[1], ARGV[1], 'EX', ARGV[2])
end
return nil
"""

# Compare-and-delete: only release the lock if we still own it.
RELEASE_LOCK_LUA = """
if redis.call('GET', KEYS[1]) == ARGV[1] then
    return redis.call('DEL', KEYS[1])
end
return 0
"""


def decode(value):
    return value.decode() if isinstance(value, (bytes, bytearray)) else value
