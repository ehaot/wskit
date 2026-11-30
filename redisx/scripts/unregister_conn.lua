-- 删除 conn 键，并返回其归属信息用于清理索引
-- KEYS[1]=connKey
-- 返回 {userID, slot, nodeID}；旧数据没有 slot 时回落 clientType
-- 键不存在时返回空数组
if redis.call('EXISTS', KEYS[1]) == 0 then return {} end
local uid = redis.call('HGET', KEYS[1], 'userId') or ''
local ct  = redis.call('HGET', KEYS[1], 'clientType') or ''
local slot = redis.call('HGET', KEYS[1], 'slot')
if not slot or slot == '' then slot = ct end
local nid = redis.call('HGET', KEYS[1], 'nodeId') or ''
redis.call('DEL', KEYS[1])
return {uid, slot, nid}
