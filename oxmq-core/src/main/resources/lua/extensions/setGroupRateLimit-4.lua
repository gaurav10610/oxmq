--[[
  Applies either:
    - An immediate cooldown (when maxJobs <= 0): places the group in groups:limited for durationMs
      and removes it from groups:waiting immediately.
    - A persistent per-group windowed rate-limit rule (when maxJobs >= 1): stores "<maxJobs>:<durationMs>"
      in groups:<groupId>:limit and enforces it atomically in moveToActiveGroup / moveToActiveBatchGroup.

  KEYS:
    1: groupsWaitingKey (bull:<queue>:groups:waiting)
    2: groupsLimitedKey (bull:<queue>:groups:limited)
    3: eventsKey        (bull:<queue>:events)
    4: groupLimitKey    (bull:<queue>:groups:<groupId>:limit)

  ARGV:
    1: groupId          (group identifier)
    2: expireTimestamp  (absolute millisecond timestamp for immediate cooldown)
    3: durationMs       (duration of rate limit window / cooldown in ms)
    4: maxJobs          (0 = immediate cooldown; >= 1 = max jobs per durationMs window)
    5: maxLenEvents     (optional MAXLEN ~ trim for events stream, 0 = disabled)
]]

local rcall = redis.call

local groupsWaitingKey = KEYS[1]
local groupsLimitedKey = KEYS[2]
local eventsKey        = KEYS[3]
local groupLimitKey    = KEYS[4]

local groupId          = ARGV[1]
local expireTimestamp  = tonumber(ARGV[2]) or 0
local durationMs       = tonumber(ARGV[3]) or 0
local maxJobs          = tonumber(ARGV[4]) or 0
local maxLenEvents     = tonumber(ARGV[5]) or 0

if not groupId or groupId == "" or durationMs <= 0 then
    return 0
end

local countKey = groupLimitKey .. ":count"

if maxJobs <= 0 then
    -- Immediate cooldown (e.g. HTTP 429 manual throttle)
    rcall("ZADD", groupsLimitedKey, expireTimestamp, groupId)
    rcall("LREM", groupsWaitingKey, 0, groupId)
    if groupLimitKey and groupLimitKey ~= "" then
        rcall("DEL", countKey)
    end
else
    -- Windowed quota rule: allow maxJobs per durationMs window
    if groupLimitKey and groupLimitKey ~= "" then
        rcall("SET", groupLimitKey, tostring(maxJobs) .. ":" .. tostring(durationMs))
        rcall("DEL", countKey)
    end
    -- Clear any previous cooldown so the new rule starts cleanly
    rcall("ZREM", groupsLimitedKey, groupId)
end

if eventsKey and eventsKey ~= "" then
    if maxLenEvents > 0 then
        rcall("XADD", eventsKey, "MAXLEN", "~", maxLenEvents, "*", "event", "ratelimit:group", "group", groupId, "duration", tostring(durationMs), "max", tostring(maxJobs))
    else
        rcall("XADD", eventsKey, "*", "event", "ratelimit:group", "group", groupId, "duration", tostring(durationMs), "max", tostring(maxJobs))
    end
end

return 1
