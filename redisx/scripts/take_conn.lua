-- 原子读取并删除旧连接元数据，避免查找成功后删除失败留下僵尸 key
-- KEYS[1]=connKey
-- 返回扁平数组 {field, value, ...}；键不存在时返回空表 {}
local h = redis.call('HGETALL', KEYS[1])
if #h == 0 then
  return {}
end
redis.call('DEL', KEYS[1])
return h
