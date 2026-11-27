-- 在 epoch 匹配时删除 conn 键，并返回其归属信息用于清理索引
-- KEYS[1]=connKey  ARGV[1]=epoch
-- 返回 {userID, slot, nodeID}；旧数据没有 slot 时回落 clientType
-- epoch 不匹配或键不存在时返回空数组
local e = redis.call('HGET', KEYS[1], 'epoch')
if not e then return {} end
if e ~= ARGV[1] then return {} end
local uid = redis.call('HGET', KEYS[1], 'user_id') or ''
local ct  = redis.call('HGET', KEYS[1], 'client_type') or ''
local slot = redis.call('HGET', KEYS[1], 'slot')
if not slot or slot == '' then slot = ct end
local nid = redis.call('HGET', KEYS[1], 'node_id') or ''
redis.call('DEL', KEYS[1])
return {uid, slot, nid}
