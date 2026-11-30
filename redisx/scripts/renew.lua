-- 续期 conn 键，并返回 userID / nodeID 以便同步续期索引
-- KEYS[1]=connKey  ARGV[1]=ttl
-- 键不存在（已被顶替删除或已过期）时返回空数组
if redis.call('EXISTS', KEYS[1]) == 0 then return {} end
redis.call('EXPIRE', KEYS[1], ARGV[1])
local uid = redis.call('HGET', KEYS[1], 'userId') or ''
local nid = redis.call('HGET', KEYS[1], 'nodeId') or ''
return {uid, nid}
