--[[
  Pops a batch of jobs with strict Group Affinity (homogeneous tenant batch).
  All jobs in the returned batch belong to the exact same virtual group.
  Respects queue pause/concurrency, delayed group promotion, windowed maxJobs rate limits,
  canonical BullMQ fields (ats/pb), active event emission with MAXLEN ~ trimming,
  and wait hints when all remaining groups are limited or delayed.

  KEYS:
    1: groupsWaitingKey      (bull:<queue>:groups:waiting)
    2: groupsActiveCountKey  (bull:<queue>:groups:active:count)
    3: groupsPausedKey       (bull:<queue>:groups:paused)
    4: groupsLimitedKey      (bull:<queue>:groups:limited)
    5: groupsMaxedKey        (bull:<queue>:groups:maxed)
    6: activeKey             (bull:<queue>:active)
    7: eventsKey             (bull:<queue>:events)
    8: metaKey               (bull:<queue>:meta)

  ARGV:
    1: prefixKey             (bull:<queue>:)
    2: workerId              (worker lock token)
    3: lockDurationMs        (lock TTL in ms)
    4: maxBatchSize          (max jobs to include in the batch)
    5: maxGroupConcurrency   (0 = unlimited, > 0 = cap per group)
    6: nowTimestamp          (current time in ms)
    7: maxLenEvents          (optional MAXLEN ~ trim for events stream, 0 = disabled)
]]

local rcall = redis.call

local groupsWaitingKey     = KEYS[1]
local groupsActiveCountKey = KEYS[2]
local groupsPausedKey      = KEYS[3]
local groupsLimitedKey     = KEYS[4]
local groupsMaxedKey       = KEYS[5]
local activeKey            = KEYS[6]
local eventsKey            = KEYS[7]
local metaKey              = KEYS[8]

local prefixKey            = ARGV[1]
local workerId             = ARGV[2]
local lockDurationMs       = tonumber(ARGV[3]) or 30000
local maxBatchSize         = tonumber(ARGV[4]) or 10
local maxGroupConcurrency  = tonumber(ARGV[5]) or 0
local nowTimestamp         = tonumber(ARGV[6]) or 0
local maxLenEvents         = tonumber(ARGV[7]) or 0

if maxBatchSize <= 0 then
    return nil
end

-- 0. Respect queue-level pause and global concurrency
if metaKey and metaKey ~= "" then
    local metaVals = rcall("HMGET", metaKey, "paused", "concurrency")
    if metaVals[1] then
        return nil
    end
    local queueConcurrency = tonumber(metaVals[2])
    if queueConcurrency and queueConcurrency > 0 then
        local available = queueConcurrency - rcall("LLEN", activeKey)
        if available <= 0 then
            return nil
        end
        if available < maxBatchSize then
            maxBatchSize = available
        end
    end
end

-- 1. Promote due delayed group jobs (if any)
local groupsDelayedKey = prefixKey .. "groups:delayed"
local dueDelayed = rcall("ZRANGEBYSCORE", groupsDelayedKey, 0, nowTimestamp, "LIMIT", 0, 100)
if dueDelayed and #dueDelayed > 0 then
    for _, jid in ipairs(dueDelayed) do
        rcall("ZREM", groupsDelayedKey, jid)
        local jobKey = prefixKey .. jid
        if rcall("EXISTS", jobKey) == 1 then
            local attrs = rcall("HMGET", jobKey, "groupKey", "priority")
            local gid = attrs[1]
            if gid and gid ~= "" then
                local prio = tonumber(attrs[2]) or 0
                if prio > 0 then
                    local pc = rcall("INCR", prefixKey .. "pc")
                    rcall("ZADD", prefixKey .. "groups:" .. gid .. ":prioritized", prio * 0x100000000 + (pc % 0x100000000), jid)
                else
                    rcall("LPUSH", prefixKey .. "groups:" .. gid, jid)
                end
                rcall("HDEL", jobKey, "delay")
                local isPaused = rcall("SISMEMBER", groupsPausedKey, gid)
                local isMaxed = rcall("SISMEMBER", groupsMaxedKey, gid)
                local exp = rcall("ZSCORE", groupsLimitedKey, gid)
                local isLim = exp and tonumber(exp) > nowTimestamp
                if isPaused == 0 and isMaxed == 0 and not isLim then
                    if not rcall("LPOS", groupsWaitingKey, gid) then
                        rcall("LPUSH", groupsWaitingKey, gid)
                    end
                end
            end
        end
    end
end

-- 2. Promote expired limited groups back to waiting
local expiredGroups = rcall("ZRANGEBYSCORE", groupsLimitedKey, 0, nowTimestamp)
if expiredGroups and #expiredGroups > 0 then
    for _, gid in ipairs(expiredGroups) do
        rcall("ZREM", groupsLimitedKey, gid)
        local remaining = rcall("LLEN", prefixKey .. "groups:" .. gid) + rcall("ZCARD", prefixKey .. "groups:" .. gid .. ":prioritized")
        if remaining > 0 and rcall("SISMEMBER", groupsPausedKey, gid) == 0 and rcall("SISMEMBER", groupsMaxedKey, gid) == 0 then
            if not rcall("LPOS", groupsWaitingKey, gid) then
                rcall("LPUSH", groupsWaitingKey, gid)
            end
        end
    end
end

local function computeWaitHint()
    local minDelay = 0
    local nextLimited = rcall("ZRANGE", groupsLimitedKey, 0, 0, "WITHSCORES")
    if nextLimited and #nextLimited >= 2 then
        local nextTs = tonumber(nextLimited[2])
        if nextTs and nextTs > nowTimestamp then
            minDelay = nextTs - nowTimestamp
        end
    end
    local nextDelayed = rcall("ZRANGE", groupsDelayedKey, 0, 0, "WITHSCORES")
    if nextDelayed and #nextDelayed >= 2 then
        local nextDelayTs = tonumber(nextDelayed[2])
        if nextDelayTs and nextDelayTs > nowTimestamp then
            local diff = nextDelayTs - nowTimestamp
            if minDelay == 0 or diff < minDelay then
                minDelay = diff
            end
        end
    end
    if minDelay > 0 then
        return {0, 0, minDelay}
    end
    return nil
end

local numWaitingGroups = rcall("LLEN", groupsWaitingKey)
if numWaitingGroups == 0 then
    return computeWaitHint()
end

local groupConcurrencyKey = prefixKey .. "groups:concurrency"

for _ = 1, numWaitingGroups do
    local groupId = rcall("RPOPLPUSH", groupsWaitingKey, groupsWaitingKey)
    if not groupId then
        break
    end

    if rcall("SISMEMBER", groupsPausedKey, groupId) == 1 then
        rcall("LREM", groupsWaitingKey, 1, groupId)
    else
        local expireTs = rcall("ZSCORE", groupsLimitedKey, groupId)
        local isLimited = false
        if expireTs then
            if tonumber(expireTs) > nowTimestamp then
                isLimited = true
                rcall("LREM", groupsWaitingKey, 1, groupId)
            else
                rcall("ZREM", groupsLimitedKey, groupId)
            end
        end

        local ruleMax, ruleDur, ruleCur = nil, nil, 0
        local groupLimitKey = prefixKey .. "groups:" .. groupId .. ":limit"
        local groupCountKey = groupLimitKey .. ":count"
        if not isLimited then
            local rule = rcall("GET", groupLimitKey)
            if rule then
                local mStr, dStr = string.match(rule, "^(%d+):(%d+)$")
                ruleMax = tonumber(mStr)
                ruleDur = tonumber(dStr)
                if ruleMax and ruleDur and ruleMax > 0 and ruleDur > 0 then
                    ruleCur = tonumber(rcall("GET", groupCountKey) or 0)
                    if ruleCur >= ruleMax then
                        local pttl = rcall("PTTL", groupCountKey)
                        if pttl < 1 then pttl = ruleDur end
                        rcall("ZADD", groupsLimitedKey, nowTimestamp + pttl, groupId)
                        rcall("LREM", groupsWaitingKey, 1, groupId)
                        isLimited = true
                    end
                end
            end
        end

        if not isLimited then
            local groupConcurrencyOverride = tonumber(rcall("HGET", groupConcurrencyKey, groupId))
            local effectiveConcurrency = groupConcurrencyOverride or maxGroupConcurrency
            local activeCount = tonumber(rcall("HGET", groupsActiveCountKey, groupId) or 0)

            if effectiveConcurrency > 0 and activeCount >= effectiveConcurrency then
                rcall("SADD", groupsMaxedKey, groupId)
                rcall("LREM", groupsWaitingKey, 1, groupId)
            else
                local groupPrioritizedKey = prefixKey .. "groups:" .. groupId .. ":prioritized"
                local groupWaitKey = prefixKey .. "groups:" .. groupId

                local allowedSlots = maxBatchSize
                if effectiveConcurrency > 0 then
                    allowedSlots = math.min(allowedSlots, effectiveConcurrency - activeCount)
                end
                if ruleMax and ruleDur and ruleMax > 0 and ruleDur > 0 then
                    allowedSlots = math.min(allowedSlots, ruleMax - ruleCur)
                end

                local jobs = {}
                while #jobs < allowedSlots do
                    local pJobs = rcall("ZPOPMIN", groupPrioritizedKey, 1)
                    local jobId = nil
                    if pJobs and #pJobs > 0 then
                        jobId = pJobs[1]
                    else
                        jobId = rcall("RPOP", groupWaitKey)
                    end

                    if not jobId then
                        break
                    end

                    local jobKey = prefixKey .. jobId
                    if rcall("EXISTS", jobKey) == 1 then
                        local lockKey = jobKey .. ":lock"
                        rcall("SET", lockKey, workerId, "PX", lockDurationMs)
                        rcall("LPUSH", activeKey, jobId)
                        rcall("HINCRBY", jobKey, "ats", 1)
                        rcall("HSET", jobKey, "processedOn", tostring(nowTimestamp), "pb", workerId)

                        if eventsKey and eventsKey ~= "" then
                            if maxLenEvents > 0 then
                                rcall("XADD", eventsKey, "MAXLEN", "~", maxLenEvents, "*", "event", "active", "jobId", jobId, "group", groupId)
                            else
                                rcall("XADD", eventsKey, "*", "event", "active", "jobId", jobId, "group", groupId)
                            end
                        end

                        table.insert(jobs, { rcall("HGETALL", jobKey), jobId })
                    end
                end

                if #jobs > 0 then
                    rcall("HINCRBY", groupsActiveCountKey, groupId, #jobs)

                    local newlyLimited = false
                    if ruleMax and ruleDur and ruleMax > 0 and ruleDur > 0 then
                        local newCount = rcall("INCRBY", groupCountKey, #jobs)
                        if newCount == #jobs then
                            rcall("PEXPIRE", groupCountKey, ruleDur)
                        end
                        if newCount >= ruleMax then
                            local pttl = rcall("PTTL", groupCountKey)
                            if pttl < 1 then pttl = ruleDur end
                            rcall("ZADD", groupsLimitedKey, nowTimestamp + pttl, groupId)
                            rcall("LREM", groupsWaitingKey, 0, groupId)
                            newlyLimited = true
                        end
                    end

                    local remaining = rcall("LLEN", groupWaitKey) + rcall("ZCARD", groupPrioritizedKey)
                    if remaining == 0 then
                        rcall("LREM", groupsWaitingKey, 1, groupId)
                    elseif not newlyLimited and effectiveConcurrency > 0 and (activeCount + #jobs) >= effectiveConcurrency then
                        rcall("SADD", groupsMaxedKey, groupId)
                        rcall("LREM", groupsWaitingKey, 1, groupId)
                    end

                    return jobs
                else
                    rcall("LREM", groupsWaitingKey, 1, groupId)
                end
            end
        end
    end
end

return computeWaitHint()
