-- 在 epoch 匹配时续期 conn 键，并返回 userID / nodeID 以便同步续期索引
-- KEYS[1]=connKey  ARGV[1]=epoch  ARGV[2]=ttl
local e = redis.call('HGET', KEYS[1], 'epoch')
if not e then return {} end
if e ~= ARGV[1] then return {} end
redis.call('EXPIRE', KEYS[1], ARGV[2])
local uid = redis.call('HGET', KEYS[1], 'user_id') or ''
local nid = redis.call('HGET', KEYS[1], 'node_id') or ''
return {uid, nid}
