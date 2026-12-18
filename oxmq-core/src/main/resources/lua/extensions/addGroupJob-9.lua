--[[
  Adds a job belonging to a virtual group.
  Enforces optional group backlog bounds (maxSize), deduplication with optional TTL,
  delayed group jobs, BullMQ-compatible FIFO priority scores, and event stream trimming.
  Uses BullMQ canonical job hash fields (no attemptsMade/attemptsStarted split).

  KEYS:
    1: groupsWaitingKey     (bull:<queue>:groups:waiting)
    2: groupWaitKey         (bull:<queue>:groups:<groupId>)
    3: groupPrioritizedKey  (bull:<queue>:groups:<groupId>:prioritized)
    4: groupsPausedKey      (bull:<queue>:groups:paused)
    5: groupsMaxedKey       (bull:<queue>:groups:maxed)
    6: groupsLimitedKey     (bull:<queue>:groups:limited)
    7: idKey                (bull:<queue>:id)
    8: eventsKey            (bull:<queue>:events)
    9: markerKey            (bull:<queue>:marker, optional)

  ARGV:
    1: prefixKey            (e.g. "bull:<queue>:")
    2: customJobId          (string or "")
    3: name                 (job name)
    4: timestamp            (enqueue timestamp in ms)
    5: dataJson             (payload JSON string)
    6: optsJson             (options JSON string)
    7: groupId              (virtual group identifier)
    8: maxSize              (max group backlog limit, 0 = unlimited)
    9: priority             (intra-group priority, 0 = FIFO)
    10: deduplicationId     (optional deduplication id or "")
    11: deduplicationTtlMs  (optional dedup TTL in ms, 0 = no expiry)
    12: maxLenEvents        (optional MAXLEN ~ trim for events stream, 0 = disabled)
    13: delayMs             (optional delay in ms, 0 = immediate)
]]

local rcall = redis.call

local groupsWaitingKey    = KEYS[1]
local groupWaitKey        = KEYS[2]
local groupPrioritizedKey = KEYS[3]
local groupsPausedKey     = KEYS[4]
local groupsMaxedKey      = KEYS[5]
local groupsLimitedKey    = KEYS[6]
local idKey               = KEYS[7]
local eventsKey           = KEYS[8]
local markerKey           = KEYS[9]

local prefixKey           = ARGV[1]
local customJobId         = ARGV[2]
local jobName             = ARGV[3]
local timestamp           = tonumber(ARGV[4]) or 0
local dataJson            = ARGV[5]
local optsJson            = ARGV[6]
local groupId             = ARGV[7]
local maxSize             = tonumber(ARGV[8]) or 0
local priority            = tonumber(ARGV[9]) or 0
local deduplicationId     = ARGV[10]
local deduplicationTtlMs  = tonumber(ARGV[11]) or 0
local maxLenEvents        = tonumber(ARGV[12]) or 0
local delayMs             = tonumber(ARGV[13]) or 0

local function emitEvent(eventType, jobId, extraKey, extraVal)
    if eventsKey and eventsKey ~= "" then
        if maxLenEvents > 0 then
            if extraKey then
                rcall("XADD", eventsKey, "MAXLEN", "~", maxLenEvents, "*", "event", eventType, "jobId", jobId, "group", groupId, extraKey, extraVal)
            else
                rcall("XADD", eventsKey, "MAXLEN", "~", maxLenEvents, "*", "event", eventType, "jobId", jobId, "group", groupId)
            end
        else
            if extraKey then
                rcall("XADD", eventsKey, "*", "event", eventType, "jobId", jobId, "group", groupId, extraKey, extraVal)
            else
                rcall("XADD", eventsKey, "*", "event", eventType, "jobId", jobId, "group", groupId)
            end
        end
    end
end

-- 1. Check existing deduplication key before allocating ID or mutating state
local dedupKey = nil
if deduplicationId and deduplicationId ~= "" then
    dedupKey = prefixKey .. "de:" .. deduplicationId
    local existingJobId = rcall("GET", dedupKey)
    if existingJobId then
        return existingJobId
    end
end

-- 2. Custom job ID existence check (match BullMQ: never overwrite an existing job hash)
if customJobId and customJobId ~= "" then
    if rcall("EXISTS", prefixKey .. customJobId) == 1 then
        return customJobId
    end
end

-- 3. Max size check for virtual group backlog
if maxSize > 0 then
    local currentCount = rcall("LLEN", groupWaitKey) + rcall("ZCARD", groupPrioritizedKey)
    if currentCount >= maxSize then
        return redis.error_reply("GROUP_MAX_SIZE_EXCEEDED")
    end
end

-- 4. Determine job ID
local jobId
if customJobId and customJobId ~= "" then
    jobId = customJobId
else
    jobId = tostring(rcall("INCR", idKey))
end

local jobKey = prefixKey .. jobId

-- 5. Atomically claim deduplication key if requested
if dedupKey then
    local ok
    if deduplicationTtlMs > 0 then
        ok = rcall("SET", dedupKey, jobId, "NX", "PX", deduplicationTtlMs)
    else
        ok = rcall("SET", dedupKey, jobId, "NX")
    end
    if not ok then
        local existingJobId = rcall("GET", dedupKey)
        if existingJobId then
            return existingJobId
        end
    end
end

-- 6. Create job hash in Redis using canonical BullMQ fields
-- (atm and ats default to 0 when absent; BullMQ base scripts increment atm/ats)
local hashArgs = {
    "name", jobName,
    "data", dataJson,
    "opts", optsJson,
    "timestamp", tostring(timestamp),
    "groupKey", groupId
}
if priority > 0 then
    table.insert(hashArgs, "priority")
    table.insert(hashArgs, tostring(priority))
end
if deduplicationId and deduplicationId ~= "" then
    table.insert(hashArgs, "deid")
    table.insert(hashArgs, deduplicationId)
end
if delayMs > 0 then
    table.insert(hashArgs, "delay")
    table.insert(hashArgs, tostring(delayMs))
end
rcall("HSET", jobKey, unpack(hashArgs))

-- 7. Schedule delayed group job or enqueue immediately
if delayMs > 0 then
    local groupsDelayedKey = prefixKey .. "groups:delayed"
    rcall("ZADD", groupsDelayedKey, timestamp + delayMs, jobId)
    emitEvent("delayed", jobId, "delay", tostring(delayMs))
    return jobId
end

if priority > 0 then
    -- Match BullMQ getPriorityScore.lua for strict FIFO tie-breaking within same priority
    local prioCounter = rcall("INCR", prefixKey .. "pc")
    local score = priority * 0x100000000 + (prioCounter % 0x100000000)
    rcall("ZADD", groupPrioritizedKey, score, jobId)
else
    rcall("LPUSH", groupWaitKey, jobId)
end

-- 8. Prune expired limit entry if any, then register group in groupsWaiting if eligible
local expireTs = rcall("ZSCORE", groupsLimitedKey, groupId)
local isLimited = false
if expireTs then
    if tonumber(expireTs) <= timestamp then
        rcall("ZREM", groupsLimitedKey, groupId)
    else
        isLimited = true
    end
end

local isPaused = rcall("SISMEMBER", groupsPausedKey, groupId)
local isMaxed = rcall("SISMEMBER", groupsMaxedKey, groupId)

if isPaused == 0 and isMaxed == 0 and not isLimited then
    if not rcall("LPOS", groupsWaitingKey, groupId) then
        rcall("LPUSH", groupsWaitingKey, groupId)
    end
    if markerKey and markerKey ~= "" then
        rcall("ZADD", markerKey, 0, "0")
    end
end

-- 9. Emit waiting event
emitEvent("waiting", jobId, nil, nil)

return jobId
