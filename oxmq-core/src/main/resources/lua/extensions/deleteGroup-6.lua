--[[
  Deletes all pending (waiting, prioritized, and delayed) jobs in a virtual group and cleans up
  subkeys, dedup keys, rate-limit metadata, and group indices without corrupting active counts
  for jobs still executing.

  KEYS:
    1: groupsWaitingKey     (bull:<queue>:groups:waiting)
    2: groupsPausedKey      (bull:<queue>:groups:paused)
    3: groupsMaxedKey       (bull:<queue>:groups:maxed)
    4: groupsLimitedKey     (bull:<queue>:groups:limited)
    5: groupsActiveCountKey (bull:<queue>:groups:active:count)
    6: eventsKey            (bull:<queue>:events)

  ARGV:
    1: prefixKey            (bull:<queue>:)
    2: groupId              (group identifier)
    3: maxLenEvents         (optional MAXLEN ~ trim for events stream, 0 = disabled)
]]

local rcall = redis.call

local groupsWaitingKey     = KEYS[1]
local groupsPausedKey      = KEYS[2]
local groupsMaxedKey       = KEYS[3]
local groupsLimitedKey     = KEYS[4]
local groupsActiveCountKey = KEYS[5]
local eventsKey            = KEYS[6]

local prefixKey            = ARGV[1]
local groupId              = ARGV[2]
local maxLenEvents         = tonumber(ARGV[3]) or 0

if not groupId or groupId == "" then
    return 0
end

local function removeJobCompletely(jobId)
    local jobKey = prefixKey .. jobId
    local dedupId = rcall("HGET", jobKey, "deid")
    if dedupId then
        local dedupKey = prefixKey .. "de:" .. dedupId
        if rcall("GET", dedupKey) == jobId then
            rcall("DEL", dedupKey)
            rcall("DEL", prefixKey .. "dn:" .. dedupId)
        end
    end
    rcall("DEL", jobKey, jobKey .. ":lock", jobKey .. ":logs", jobKey .. ":dependencies",
          jobKey .. ":processed", jobKey .. ":failed", jobKey .. ":unsuccessful")
end

local groupWaitKey = prefixKey .. "groups:" .. groupId
local groupPrioritizedKey = prefixKey .. "groups:" .. groupId .. ":prioritized"
local groupsDelayedKey = prefixKey .. "groups:delayed"

local deletedCount = 0

-- 1. Remove all waiting jobs from group
local jobIds = rcall("LRANGE", groupWaitKey, 0, -1)
for _, jobId in ipairs(jobIds) do
    removeJobCompletely(jobId)
    deletedCount = deletedCount + 1
end
rcall("DEL", groupWaitKey)

-- 2. Remove all prioritized jobs from group
local prioJobIds = rcall("ZRANGE", groupPrioritizedKey, 0, -1)
for _, jobId in ipairs(prioJobIds) do
    removeJobCompletely(jobId)
    deletedCount = deletedCount + 1
end
rcall("DEL", groupPrioritizedKey)

-- 3. Remove delayed jobs belonging to this group (only scans if delayed zset exists)
if rcall("ZCARD", groupsDelayedKey) > 0 then
    local delayedIds = rcall("ZRANGE", groupsDelayedKey, 0, -1)
    for _, jobId in ipairs(delayedIds) do
        if rcall("HGET", prefixKey .. jobId, "groupKey") == groupId then
            rcall("ZREM", groupsDelayedKey, jobId)
            removeJobCompletely(jobId)
            deletedCount = deletedCount + 1
        end
    end
end

-- 4. Cleanup group registries (preserve active count if jobs are still executing)
rcall("LREM", groupsWaitingKey, 0, groupId)
rcall("SREM", groupsPausedKey, groupId)
rcall("SREM", groupsMaxedKey, groupId)
rcall("ZREM", groupsLimitedKey, groupId)
rcall("DEL", prefixKey .. "groups:" .. groupId .. ":limit", prefixKey .. "groups:" .. groupId .. ":limit:count")

local activeCount = tonumber(rcall("HGET", groupsActiveCountKey, groupId) or 0)
if activeCount <= 0 then
    rcall("HDEL", groupsActiveCountKey, groupId)
    rcall("HDEL", prefixKey .. "groups:concurrency", groupId)
end

if eventsKey and eventsKey ~= "" then
    if maxLenEvents > 0 then
        rcall("XADD", eventsKey, "MAXLEN", "~", maxLenEvents, "*", "event", "deleted:group", "group", groupId)
    else
        rcall("XADD", eventsKey, "*", "event", "deleted:group", "group", groupId)
    end
end

return deletedCount
