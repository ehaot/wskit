-- 原子地「写入新连接 + 返回被顶替的旧 connID」
-- KEYS[1]=userKey  ARGV[1]=slot  ARGV[2]=connID  ARGV[3]=ttl
-- slot 由库计算：单 tab 时等于 clientType，多 tab 时为 clientType + tab
local old = redis.call('HGET', KEYS[1], ARGV[1])
redis.call('HSET', KEYS[1], ARGV[1], ARGV[2])
redis.call('EXPIRE', KEYS[1], ARGV[3])
if old then return old end
return ''
