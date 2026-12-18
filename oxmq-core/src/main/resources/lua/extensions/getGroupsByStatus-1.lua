--[[
  Retrieves paginated virtual groups by status ('waiting', 'limited', 'maxed', 'paused')
  along with each group's pending job count. Sorts unordered sets for deterministic pagination,
  handles negative start/stop indices consistently with Redis ranges, and filters expired
  entries from 'limited' when nowTimestamp is supplied.

  KEYS:
    1: targetKey    (groups:waiting, groups:limited, groups:maxed, or groups:paused)

  ARGV:
    1: prefixKey    (bull:<queue>:)
    2: status       ('waiting', 'limited', 'maxed', 'paused')
    3: start        (0-based start index, negative allowed)
    4: stop         (0-based inclusive stop index, negative allowed)
    5: nowTimestamp (optional ms timestamp to filter expired limited groups)
]]

local rcall = redis.call

local targetKey    = KEYS[1]
local prefixKey    = ARGV[1]
local status       = ARGV[2]
local start        = tonumber(ARGV[3]) or 0
local stop         = tonumber(ARGV[4]) or -1
local nowTimestamp = tonumber(ARGV[5]) or 0

local function sliceList(list, s, e)
    local len = #list
    if len == 0 then
        return {}
    end
    if s < 0 then s = len + s end
    if e < 0 then e = len + e end
    if s < 0 then s = 0 end
    if e >= len then e = len - 1 end
    if s > e then
        return {}
    end
    local out = {}
    for i = s + 1, e + 1 do
        table.insert(out, list[i])
    end
    return out
end

local groupIds = {}

if status == "waiting" then
    groupIds = rcall("LRANGE", targetKey, start, stop)
elseif status == "limited" then
    if nowTimestamp > 0 then
        local active = rcall("ZRANGEBYSCORE", targetKey, "(" .. tostring(nowTimestamp), "+inf")
        groupIds = sliceList(active, start, stop)
    else
        groupIds = rcall("ZRANGE", targetKey, start, stop)
    end
elseif status == "maxed" or status == "paused" then
    local all = rcall("SMEMBERS", targetKey)
    table.sort(all)
    groupIds = sliceList(all, start, stop)
end

local result = {}
for _, gid in ipairs(groupIds) do
    local groupWaitKey = prefixKey .. "groups:" .. gid
    local groupPrioKey = prefixKey .. "groups:" .. gid .. ":prioritized"
    local jobCount = rcall("LLEN", groupWaitKey) + rcall("ZCARD", groupPrioKey)
    table.insert(result, { gid, tostring(jobCount) })
end

return result
