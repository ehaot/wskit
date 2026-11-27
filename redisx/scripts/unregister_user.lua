-- 仅在 user 索引仍指向本连接时删除，避免误删新连接
-- KEYS[1]=userKey  ARGV[1]=slot  ARGV[2]=connID
local v = redis.call('HGET', KEYS[1], ARGV[1])
if v and v == ARGV[2] then
  redis.call('HDEL', KEYS[1], ARGV[1])
  return 1
end
return 0
