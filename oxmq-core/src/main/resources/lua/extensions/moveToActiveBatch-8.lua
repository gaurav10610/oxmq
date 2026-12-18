--[[
  Atomically pops a batch of standard jobs (prioritized first, then FIFO wait list)
  and marks them active with worker lock tokens in a single round-trip.
  Respects queue pause (meta.paused), queue global concurrency (meta.concurrency),
  queue rate limit (limiter key), canonical BullMQ fields (ats/pb), ghost-hash safety,
  and event stream trimming.

  KEYS:
    1: waitKey            (bull:<queue>:wait)
    2: activeKey          (bull:<queue>:active)
    3: prioritizedKey     (bull:<queue>:prioritized)
    4: eventsKey          (bull:<queue>:events)
    5: markerKey          (bull:<queue>:marker)
    6: pausedKey          (bull:<queue>:paused)
    7: metaKey            (bull:<queue>:meta)
    8: limiterKey         (bull:<queue>:limiter)

  ARGV:
    1: prefixKey          (bull:<queue>:)
    2: workerId           (worker lock token)
    3: lockDurationMs     (lock TTL in ms)
    4: maxBatchSize       (max jobs to pop)
    5: nowTimestamp       (current timestamp in ms)
    6: maxLenEvents       (optional MAXLEN ~ trim for events stream, 0 = disabled)
]]

local rcall = redis.call

local waitKey        = KEYS[1]
local activeKey      = KEYS[2]
local prioritizedKey = KEYS[3]
local eventsKey      = KEYS[4]
local markerKey      = KEYS[5]
local pausedKey      = KEYS[6]
local metaKey        = KEYS[7]
local limiterKey     = KEYS[8]

local prefixKey      = ARGV[1]
local workerId       = ARGV[2]
local lockDurationMs = tonumber(ARGV[3]) or 30000
local maxBatchSize   = tonumber(ARGV[4]) or 10
local nowTimestamp   = tonumber(ARGV[5]) or 0
local maxLenEvents   = tonumber(ARGV[6]) or 0

if maxBatchSize <= 0 then
    return nil
end

-- Respect queue pause (meta.paused), global concurrency, and global rate limit
local rateMax, rateDur = nil, nil
if metaKey and metaKey ~= "" then
    local metaVals = rcall("HMGET", metaKey, "paused", "concurrency", "max", "duration")
    if metaVals[1] then
        return nil
    end
    local queueConcurrency = tonumber(metaVals[2])
    if queueConcurrency and queueConcurrency > 0 then
        local activeCount = rcall("LLEN", activeKey)
        local available = queueConcurrency - activeCount
        if available <= 0 then
            return nil
        end
        if available < maxBatchSize then
            maxBatchSize = available
        end
    end
    rateMax = tonumber(metaVals[3])
    rateDur = tonumber(metaVals[4])
end

-- Respect active queue-level rate limit
if rateMax and rateDur and rateMax > 0 and rateDur > 0 and limiterKey and limiterKey ~= "" then
    local cur = tonumber(rcall("GET", limiterKey) or 0)
    if cur >= rateMax then
        local pttl = rcall("PTTL", limiterKey)
        if pttl > 0 then
            return nil
        end
    elseif (rateMax - cur) < maxBatchSize then
        maxBatchSize = rateMax - cur
    end
end

local function activateJob(jobId)
    local jobKey = prefixKey .. jobId
    if rcall("EXISTS", jobKey) == 0 then
        return nil
    end
    local lockKey = jobKey .. ":lock"
    rcall("SET", lockKey, workerId, "PX", lockDurationMs)
    rcall("LPUSH", activeKey, jobId)
    rcall("HINCRBY", jobKey, "ats", 1)
    rcall("HSET", jobKey, "processedOn", tostring(nowTimestamp), "pb", workerId)
    if eventsKey and eventsKey ~= "" then
        if maxLenEvents > 0 then
            rcall("XADD", eventsKey, "MAXLEN", "~", maxLenEvents, "*", "event", "active", "jobId", jobId)
        else
            rcall("XADD", eventsKey, "*", "event", "active", "jobId", jobId)
        end
    end
    return { rcall("HGETALL", jobKey), jobId }
end

local jobs = {}

-- 1. Pop from prioritized jobs first if present
if prioritizedKey and prioritizedKey ~= "" and rcall("EXISTS", prioritizedKey) == 1 then
    while #jobs < maxBatchSize do
        local pJobs = rcall("ZPOPMIN", prioritizedKey, 1)
        if not pJobs or #pJobs == 0 then
            break
        end
        local jobId = pJobs[1]
        if jobId and jobId ~= "" then
            local entry = activateJob(jobId)
            if entry then
                table.insert(jobs, entry)
            end
        end
    end
end

-- 2. Pop remaining from FIFO wait list
if waitKey and waitKey ~= "" then
    while #jobs < maxBatchSize do
        local jobId = rcall("RPOP", waitKey)
        if not jobId then
            break
        end
        local entry = activateJob(jobId)
        if entry then
            table.insert(jobs, entry)
        end
    end
end

if #jobs == 0 then
    return nil
end

-- Account consumed tokens against global rate limiter if configured
if rateMax and rateDur and rateMax > 0 and rateDur > 0 and limiterKey and limiterKey ~= "" then
    local newCount = rcall("INCRBY", limiterKey, #jobs)
    if newCount == #jobs then
        rcall("PEXPIRE", limiterKey, rateDur)
    end
end

return jobs
