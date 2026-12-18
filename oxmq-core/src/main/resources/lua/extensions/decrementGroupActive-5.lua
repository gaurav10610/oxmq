--[[
  Decrements active count for a virtual group when a job finishes or fails.
  Unblocks maxed groups even if currently paused (preventing permanent deadlock on resume),
  and respects active rate-limit windows so limited groups are not pushed back to waiting early.

  KEYS:
    1: groupsWaitingKey      (bull:<queue>:groups:waiting)
    2: groupsActiveCountKey  (bull:<queue>:groups:active:count)
    3: groupsMaxedKey        (bull:<queue>:groups:maxed)
    4: groupsPausedKey       (bull:<queue>:groups:paused)
    5: groupsLimitedKey      (bull:<queue>:groups:limited)

  ARGV:
    1: prefixKey             (bull:<queue>:)
    2: groupId               (group identifier)
    3: maxGroupConcurrency   (concurrency cap per group, 0 = unlimited)
    4: nowTimestamp          (optional current time in ms for limited expiry check)
]]

local rcall = redis.call

local groupsWaitingKey     = KEYS[1]
local groupsActiveCountKey = KEYS[2]
local groupsMaxedKey       = KEYS[3]
local groupsPausedKey      = KEYS[4]
local groupsLimitedKey     = KEYS[5]

local prefixKey            = ARGV[1]
local groupId              = ARGV[2]
local maxGroupConcurrency  = tonumber(ARGV[3]) or 0
local nowTimestamp         = tonumber(ARGV[4]) or 0

if not groupId or groupId == "" then
    return 0
end

local active = tonumber(rcall("HINCRBY", groupsActiveCountKey, groupId, -1))
if active <= 0 then
    rcall("HDEL", groupsActiveCountKey, groupId)
    active = 0
end

local groupConcurrencyKey = prefixKey .. "groups:concurrency"
local groupConcurrencyOverride = tonumber(rcall("HGET", groupConcurrencyKey, groupId))
local effectiveConcurrency = groupConcurrencyOverride or maxGroupConcurrency

local isMaxed = rcall("SISMEMBER", groupsMaxedKey, groupId)
if isMaxed == 1 and (effectiveConcurrency == 0 or active < effectiveConcurrency) then
    -- Always clear maxed flag once capacity frees up (even when paused, avoiding resume deadlock)
    rcall("SREM", groupsMaxedKey, groupId)

    local isPaused = rcall("SISMEMBER", groupsPausedKey, groupId)
    local isLimited = false
    if groupsLimitedKey and groupsLimitedKey ~= "" then
        local expireTs = rcall("ZSCORE", groupsLimitedKey, groupId)
        if expireTs then
            if nowTimestamp > 0 and tonumber(expireTs) <= nowTimestamp then
                rcall("ZREM", groupsLimitedKey, groupId)
            else
                isLimited = true
            end
        end
    end

    if isPaused == 0 and not isLimited then
        local groupWaitKey = prefixKey .. "groups:" .. groupId
        local groupPrioritizedKey = prefixKey .. "groups:" .. groupId .. ":prioritized"
        local remaining = rcall("LLEN", groupWaitKey) + rcall("ZCARD", groupPrioritizedKey)
        if remaining > 0 and not rcall("LPOS", groupsWaitingKey, groupId) then
            rcall("LPUSH", groupsWaitingKey, groupId)
        end
    end
end

return active
