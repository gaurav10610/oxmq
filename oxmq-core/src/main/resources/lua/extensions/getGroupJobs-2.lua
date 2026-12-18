--[[
  Retrieves a paginated list of pending job IDs belonging to a virtual group in execution order
  (prioritized ascending score first, then standard FIFO oldest-first matching RPOP).
  Handles negative start/stop indices consistently with Redis ranges.

  KEYS:
    1: groupWaitKey (bull:<queue>:groups:<groupId>)
    2: groupPrioKey (bull:<queue>:groups:<groupId>:prioritized)

  ARGV:
    1: prefixKey    (bull:<queue>:)
    2: start        (start index, 0-based, negative allowed)
    3: stop         (stop index, 0-based inclusive, negative allowed)
]]

local rcall = redis.call

local groupWaitKey = KEYS[1]
local groupPrioKey = KEYS[2]

local start = tonumber(ARGV[2]) or 0
local stop  = tonumber(ARGV[3]) or -1

local prioJobs = rcall("ZRANGE", groupPrioKey, 0, -1)
local standardJobs = rcall("LRANGE", groupWaitKey, 0, -1)

local allJobs = {}
for _, id in ipairs(prioJobs) do
    table.insert(allJobs, id)
end
-- LPUSH stores newest at index 1 and RPOP dequeues from the tail, so reverse for FIFO execution order
for i = #standardJobs, 1, -1 do
    table.insert(allJobs, standardJobs[i])
end

local total = #allJobs
if total == 0 then
    return {}
end

if start < 0 then start = total + start end
if stop < 0 then stop = total + stop end
if start < 0 then start = 0 end
if stop >= total then stop = total - 1 end
if start > stop then
    return {}
end

local result = {}
for i = start + 1, stop + 1 do
    table.insert(result, allJobs[i])
end

return result
