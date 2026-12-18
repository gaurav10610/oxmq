--[[
  Pauses processing for a specific virtual group.

  KEYS:
    1: groupsWaitingKey (bull:<queue>:groups:waiting)
    2: groupsPausedKey  (bull:<queue>:groups:paused)
    3: eventsKey        (bull:<queue>:events)

  ARGV:
    1: groupId          (group identifier)
    2: maxLenEvents     (optional MAXLEN ~ trim for events stream, 0 = disabled)
]]

local rcall = redis.call

local groupsWaitingKey = KEYS[1]
local groupsPausedKey  = KEYS[2]
local eventsKey        = KEYS[3]

local groupId          = ARGV[1]
local maxLenEvents     = tonumber(ARGV[2]) or 0

if not groupId or groupId == "" then
    return 0
end

local added = rcall("SADD", groupsPausedKey, groupId)
rcall("LREM", groupsWaitingKey, 0, groupId)

if added == 1 and eventsKey and eventsKey ~= "" then
    if maxLenEvents > 0 then
        rcall("XADD", eventsKey, "MAXLEN", "~", maxLenEvents, "*", "event", "paused:group", "group", groupId)
    else
        rcall("XADD", eventsKey, "*", "event", "paused:group", "group", groupId)
    end
end

return added
