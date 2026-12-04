-- 补写丢失的用户索引槽位，返回补写后的最终 owner connID
-- KEYS[1]=userKey  ARGV[1]=slot  ARGV[2]=connID  ARGV[3]=ttl(秒)
-- 仅在槽位不存在时写入，避免覆盖自愈窗口内刚完成注册的新连接
local added = redis.call('HSETNX', KEYS[1], ARGV[1], ARGV[2])
if added == 1 then
  -- 整键丢失时会重建 key，必须同时恢复 TTL，否则会残留永不过期的索引
  redis.call('EXPIRE', KEYS[1], ARGV[3])
  return ARGV[2]
end
-- 槽位已被其它连接写入，返回其 connID 供调用方判定是否被顶替
return redis.call('HGET', KEYS[1], ARGV[1]) or ''
