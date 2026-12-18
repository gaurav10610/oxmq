--[[
  Self-healing group repair script.
  Audits virtual groups in groups:maxed (or a targeted groupId), checks actual active jobs
  in the active list, reconciles groups:active:count, clears expired groups:limited entries,
  and restores eligible groups to groups:waiting in O(G + W) time.

  KEYS:
    1: groupsWaitingKey     (bull:<queue>:groups:waiting)
    2: groupsMaxedKey       (bull:<queue>:groups:maxed)
    3: groupsActiveCountKey (bull:<queue>:groups:active:count)
    4: groupsPausedKey      (bull:<queue>:groups:paused)
    5: groupsLimitedKey     (bull:<queue>:groups:limited)
    6: activeKey            (bull:<queue>:active)

  ARGV:
    1: prefixKey            (bull:<queue>:)
    2: targetGroupId        (specific group ID to repair, or "" for all maxed groups)
    3: maxGroupConcurrency  (default concurrency cap per group, 0 = unlimited)
    4: nowTimestamp         (optional current time in ms for expired limited check)
]]

local rcall = redis.call

local groupsWaitingKey     = KEYS[1]
local groupsMaxedKey       = KEYS[2]
local groupsActiveCountKey = KEYS[3]
local groupsPausedKey      = KEYS[4]
local groupsLimitedKey     = KEYS[5]
local activeKey            = KEYS[6]

local prefixKey            = ARGV[1]
local targetGroupId        = ARGV[2]
local maxGroupConcurrency  = tonumber(ARGV[3]) or 0
local nowTimestamp         = tonumber(ARGV[4]) or 0

-- 1. Determine which groups to evaluate
local groupsToRepair = {}
if targetGroupId and targetGroupId ~= "" then
    table.insert(groupsToRepair, targetGroupId)
else
    local allMaxed = rcall("SMEMBERS", groupsMaxedKey)
    if allMaxed then
        for _, g in ipairs(allMaxed) do
            table.insert(groupsToRepair, g)
        end
    end
end

if #groupsToRepair == 0 then
    return 0
end

-- 2. Audit real active jobs across the active list
local activeJobIds = rcall("LRANGE", activeKey, 0, -1)
local realActiveCounts = {}
if activeJobIds and #activeJobIds > 0 then
    for _, jid in ipairs(activeJobIds) do
        local gid = rcall("HGET", prefixKey .. jid, "groupKey")
        if gid and gid ~= "" then
            realActiveCounts[gid] = (realActiveCounts[gid] or 0) + 1
        end
    end
end

-- Build waiting-groups lookup set once (avoids O(G * W) LRANGE inside loop)
local waitingSet = {}
local waitingGroups = rcall("LRANGE", groupsWaitingKey, 0, -1)
for _, w in ipairs(waitingGroups) do
    waitingSet[w] = true
end

local repairedCount = 0
local groupConcurrencyKey = prefixKey .. "groups:concurrency"

-- 3. Reconcile each group
for _, gid in ipairs(groupsToRepair) do
    local didRepair = false
    local prevRecorded = tonumber(rcall("HGET", groupsActiveCountKey, gid) or 0)
    local actualCount = realActiveCounts[gid] or 0
    if actualCount ~= prevRecorded then
        didRepair = true
    end
    if actualCount == 0 then
        rcall("HDEL", groupsActiveCountKey, gid)
    else
        rcall("HSET", groupsActiveCountKey, gid, actualCount)
    end

    local groupConcurrencyOverride = tonumber(rcall("HGET", groupConcurrencyKey, gid))
    local effectiveConcurrency = groupConcurrencyOverride or maxGroupConcurrency

    if effectiveConcurrency == 0 or actualCount < effectiveConcurrency then
        if rcall("SREM", groupsMaxedKey, gid) == 1 then
            didRepair = true
        end

        local isPaused = rcall("SISMEMBER", groupsPausedKey, gid)
        local isLimited = false
        local expireTs = rcall("ZSCORE", groupsLimitedKey, gid)
        if expireTs then
            if nowTimestamp > 0 and tonumber(expireTs) <= nowTimestamp then
                rcall("ZREM", groupsLimitedKey, gid)
                didRepair = true
            else
                isLimited = true
            end
        end

        if isPaused == 0 and not isLimited then
            local groupWaitKey = prefixKey .. "groups:" .. gid
            local groupPrioritizedKey = prefixKey .. "groups:" .. gid .. ":prioritized"
            local remaining = rcall("LLEN", groupWaitKey) + rcall("ZCARD", groupPrioritizedKey)

            if remaining > 0 and not waitingSet[gid] then
                rcall("LPUSH", groupsWaitingKey, gid)
                waitingSet[gid] = true
                didRepair = true
            end
        end
    end

    if didRepair then
        repairedCount = repairedCount + 1
    end
end

return repairedCount
