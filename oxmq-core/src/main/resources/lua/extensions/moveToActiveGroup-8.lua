--[[
  Pops the next available job across virtual groups using fair circular round-robin scheduling.
  Respects queue pause/concurrency, expired group rate limits, per-group windowed maxJobs rules,
  delayed group job promotion, canonical BullMQ hash fields (ats/pb), and event stream trimming.

  KEYS:
    1: groupsWaitingKey     (bull:<queue>:groups:waiting)
    2: groupsActiveCountKey (bull:<queue>:groups:active:count)
    3: groupsPausedKey      (bull:<queue>:groups:paused)
    4: groupsLimitedKey     (bull:<queue>:groups:limited)
    5: groupsMaxedKey       (bull:<queue>:groups:maxed)
    6: activeKey            (bull:<queue>:active)
    7: eventsKey            (bull:<queue>:events)
    8: metaKey              (bull:<queue>:meta)

  ARGV:
    1: prefixKey            (bull:<queue>:)
    2: workerId             (worker lock token)
    3: lockDurationMs       (lock TTL in ms)
    4: maxGroupConcurrency  (0 = unlimited, > 0 = cap per group)
    5: nowTimestamp         (current time in ms)
    6: maxLenEvents         (optional MAXLEN ~ trim for events stream, 0 = disabled)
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
local maxGroupConcurrency  = tonumber(ARGV[4]) or 0
local nowTimestamp         = tonumber(ARGV[5]) or 0
local maxLenEvents         = tonumber(ARGV[6]) or 0

-- 0. Respect queue-level pause and global concurrency
if metaKey and metaKey ~= "" then
    local metaVals = rcall("HMGET", metaKey, "paused", "concurrency")
    if metaVals[1] then
        return nil
    end
    local queueConcurrency = tonumber(metaVals[2])
    if queueConcurrency and queueConcurrency > 0 then
        if rcall("LLEN", activeKey) >= queueConcurrency then
            return nil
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

    -- Check paused
    if rcall("SISMEMBER", groupsPausedKey, groupId) == 1 then
        rcall("LREM", groupsWaitingKey, 1, groupId)
    else
        -- Check active rate-limit cooldown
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

        -- Check persistent per-group windowed rate-limit rule (maxJobs:durationMs)
        local ruleMax, ruleDur = nil, nil
        local groupLimitKey = prefixKey .. "groups:" .. groupId .. ":limit"
        local groupCountKey = groupLimitKey .. ":count"
        if not isLimited then
            local rule = rcall("GET", groupLimitKey)
            if rule then
                local mStr, dStr = string.match(rule, "^(%d+):(%d+)$")
                ruleMax = tonumber(mStr)
                ruleDur = tonumber(dStr)
                if ruleMax and ruleDur and ruleMax > 0 and ruleDur > 0 then
                    local curCount = tonumber(rcall("GET", groupCountKey) or 0)
                    if curCount >= ruleMax then
                        local pttl = rcall("PTTL", groupCountKey)
                        if pttl < 1 then
                            pttl = ruleDur
                        end
                        rcall("ZADD", groupsLimitedKey, nowTimestamp + pttl, groupId)
                        rcall("LREM", groupsWaitingKey, 1, groupId)
                        isLimited = true
                    end
                end
            end
        end

        if not isLimited then
            -- Check group concurrency cap (with dynamic per-group override)
            local groupConcurrencyOverride = tonumber(rcall("HGET", groupConcurrencyKey, groupId))
            local effectiveConcurrency = groupConcurrencyOverride or maxGroupConcurrency
            local activeCount = tonumber(rcall("HGET", groupsActiveCountKey, groupId) or 0)

            if effectiveConcurrency > 0 and activeCount >= effectiveConcurrency then
                rcall("SADD", groupsMaxedKey, groupId)
                rcall("LREM", groupsWaitingKey, 1, groupId)
            else
                local groupPrioritizedKey = prefixKey .. "groups:" .. groupId .. ":prioritized"
                local groupWaitKey = prefixKey .. "groups:" .. groupId

                -- Skip stale/deleted job IDs cleanly without creating ghost hashes
                local jobId = nil
                local jobKey = nil
                while true do
                    local pJobs = rcall("ZPOPMIN", groupPrioritizedKey, 1)
                    if pJobs and #pJobs > 0 then
                        jobId = pJobs[1]
                    else
                        jobId = rcall("RPOP", groupWaitKey)
                    end
                    if not jobId then
                        break
                    end
                    jobKey = prefixKey .. jobId
                    if rcall("EXISTS", jobKey) == 1 then
                        break
                    end
                    jobId = nil
                    jobKey = nil
                end

                if not jobId then
                    rcall("LREM", groupsWaitingKey, 1, groupId)
                else
                    rcall("HINCRBY", groupsActiveCountKey, groupId, 1)

                    local lockKey = jobKey .. ":lock"
                    rcall("SET", lockKey, workerId, "PX", lockDurationMs)
                    rcall("LPUSH", activeKey, jobId)
                    rcall("HINCRBY", jobKey, "ats", 1)
                    rcall("HSET", jobKey, "processedOn", tostring(nowTimestamp), "pb", workerId)

                    -- Increment windowed quota counter if rule is configured
                    local newlyLimited = false
                    if ruleMax and ruleDur and ruleMax > 0 and ruleDur > 0 then
                        local newCount = rcall("INCR", groupCountKey)
                        if newCount == 1 then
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

                    -- Check if group is drained or maxed
                    local remainingJobs = rcall("LLEN", groupWaitKey) + rcall("ZCARD", groupPrioritizedKey)
                    if remainingJobs == 0 then
                        rcall("LREM", groupsWaitingKey, 1, groupId)
                    elseif not newlyLimited and effectiveConcurrency > 0 and (activeCount + 1) >= effectiveConcurrency then
                        rcall("SADD", groupsMaxedKey, groupId)
                        rcall("LREM", groupsWaitingKey, 1, groupId)
                    end

                    if eventsKey and eventsKey ~= "" then
                        if maxLenEvents > 0 then
                            rcall("XADD", eventsKey, "MAXLEN", "~", maxLenEvents, "*", "event", "active", "jobId", jobId, "group", groupId)
                        else
                            rcall("XADD", eventsKey, "*", "event", "active", "jobId", jobId, "group", groupId)
                        end
                    end

                    return { rcall("HGETALL", jobKey), jobId }
                end
            end
        end
    end
end

return computeWaitHint()
