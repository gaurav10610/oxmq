--[[
  Resumes processing for a paused virtual group.
  Respects groups:maxed and active groups:limited cooldowns, and wakes sleeping workers via markerKey.

  KEYS:
    1: groupsWaitingKey (bull:<queue>:groups:waiting)
    2: groupsPausedKey  (bull:<queue>:groups:paused)
    3: groupsMaxedKey   (bull:<queue>:groups:maxed)
    4: eventsKey        (bull:<queue>:events)
    5: groupsLimitedKey (bull:<queue>:groups:limited)
    6: markerKey        (bull:<queue>:marker)

  ARGV:
    1: prefixKey        (bull:<queue>:)
    2: groupId          (group identifier)
    3: nowTimestamp     (optional current time in ms for limited expiry check)
    4: maxLenEvents     (optional MAXLEN ~ trim for events stream, 0 = disabled)
]]

local rcall = redis.call

local groupsWaitingKey = KEYS[1]
local groupsPausedKey  = KEYS[2]
local groupsMaxedKey   = KEYS[3]
local eventsKey        = KEYS[4]
local groupsLimitedKey = KEYS[5]
local markerKey        = KEYS[6]

local prefixKey        = ARGV[1]
local groupId          = ARGV[2]
local nowTimestamp     = tonumber(ARGV[3]) or 0
local maxLenEvents     = tonumber(ARGV[4]) or 0

if not groupId or groupId == "" then
    return 0
end

local removed = rcall("SREM", groupsPausedKey, groupId)
if removed == 1 then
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

    local isMaxed = rcall("SISMEMBER", groupsMaxedKey, groupId)
    if isMaxed == 0 and not isLimited then
        local groupWaitKey = prefixKey .. "groups:" .. groupId
        local groupPrioritizedKey = prefixKey .. "groups:" .. groupId .. ":prioritized"
        local remaining = rcall("LLEN", groupWaitKey) + rcall("ZCARD", groupPrioritizedKey)

        if remaining > 0 then
            if not rcall("LPOS", groupsWaitingKey, groupId) then
                rcall("LPUSH", groupsWaitingKey, groupId)
            end
            if markerKey and markerKey ~= "" then
                rcall("ZADD", markerKey, 0, "0")
            end
        end
    end

    if eventsKey and eventsKey ~= "" then
        if maxLenEvents > 0 then
            rcall("XADD", eventsKey, "MAXLEN", "~", maxLenEvents, "*", "event", "resumed:group", "group", groupId)
        else
            rcall("XADD", eventsKey, "*", "event", "resumed:group", "group", groupId)
        end
    end
    return 1
end

return 0
