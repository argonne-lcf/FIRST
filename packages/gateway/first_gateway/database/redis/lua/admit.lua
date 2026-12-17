-- Admission: quota checks once, then walk the ordered candidate list.
-- Commit atomically for the first backend with capacity.
--
-- KEYS[1]    quota:{model}:{user}:tokens     GCRA TAT
-- KEYS[2]    quota:{model}:{user}:rpm        GCRA TAT
-- KEYS[3]    rt:user-inflight:{model}:{user} ZSET request_id -> admit_ts
-- KEYS[4]    rt:model:{model}:inflight       ZSET request_id -> admit_ts
-- KEYS[5]    rt:model:{model}:rejects        HASH {capacity_rejects_total, last_reject_ts}
-- KEYS[6]    rt:deadlines                    ZSET request_id -> deadline_ts
-- KEYS[7]    rt:reserve:{request_id}         reservation blob
-- KEYS[8]    rt:sticky:...                   session's last backend_id (TTL)
-- KEYS[9..N] pairs per candidate: errors key, backend_inflight ZSET
--
-- ARGV[1]  request_id
-- ARGV[2]  model_name
-- ARGV[3]  user_id
-- ARGV[4]  est_tokens
-- ARGV[5]  max_user_concurrency
-- ARGV[6]  tokens_per_sec
-- ARGV[7]  burst_tokens
-- ARGV[8]  requests_per_sec
-- ARGV[9]  burst_requests
-- ARGV[10] lease_sec
-- ARGV[11] sticky_ttl_sec (0 disables sticky sessions; KEYS[8] is untouched)
-- ARGV[12..] candidate triples: backend_id, max_backend_concurrency, cooldown_threshold
--
-- Idempotent per request_id: if the reservation already exists, this is a
-- replay (the Redis client retries a call whose reply was lost to a dropped
-- connection), so the original admission is returned unchanged.  Re-running
-- would charge the quotas twice, or could reject the request on its own
-- inflight slot, or admit it to a second backend whose inflight ZSET member
-- would then leak until the orphan repair.  Callers settle a request before
-- re-admitting it to another backend, so a live reservation is always a replay.
--
-- Sticky sessions are best effort: the session's backend is tried first if it
-- is still a candidate, then the router order as usual.  Every admit points
-- the session at the chosen backend and renews its TTL.
--
-- Returns:
--   {1, backend_id, sticky}               ADMITTED; sticky is one of
--                                         off|new|hit|repinned
--   {2, reason, tostring(retry_after)}    REJECT_QUOTA
--   {3, reason}                           REJECT_CAPACITY

local quota_tokens_key    = KEYS[1]
local quota_rpm_key       = KEYS[2]
local user_inflight_key   = KEYS[3]
local model_inflight_key  = KEYS[4]
local model_rejects_key   = KEYS[5]
local deadlines_key       = KEYS[6]
local reservation_key     = KEYS[7]
local sticky_key          = KEYS[8]

local NUM_FIXED_KEYS = 8
local NUM_FIXED_ARGS = 11

local request_id           = ARGV[1]
local model_name           = ARGV[2]
local user_id              = ARGV[3]
local est_tokens           = tonumber(ARGV[4])
local max_user_concurrency = tonumber(ARGV[5])
local tokens_per_sec       = tonumber(ARGV[6])
local burst_tokens         = tonumber(ARGV[7])
local requests_per_sec     = tonumber(ARGV[8])
local burst_requests       = tonumber(ARGV[9])
local lease_sec            = tonumber(ARGV[10])
local sticky_ttl_sec       = tonumber(ARGV[11])

local existing = redis.call('GET', reservation_key)
if existing then
  local ok, prev = pcall(cjson.decode, existing)
  if ok and type(prev) == 'table' and prev.backend_id then
    return {1, prev.backend_id, prev.sticky or 'off'}
  end
end

local time = redis.call('TIME')
local now = tonumber(time[1]) + tonumber(time[2]) / 1e6

-- GRCA: return allow, new_tat, retry_after_sec, tat_ttl
local function gcra_eval(key, rate, burst, cost)
  if rate <= 0 then
    return true, nil, nil, nil
  end
  local tat_raw = redis.call('GET', key)
  local tat = tat_raw and tonumber(tat_raw) or now
  if tat < now then tat = now end
  local new_tat = tat + cost / rate
  local tau = burst / rate
  local allow_at = new_tat - tau
  if allow_at > now then
    return false, nil, allow_at - now, nil
  end
  return true, new_tat, nil, math.ceil((new_tat - now) + tau) + 1
end

-- ---- quota ----------------------------------------------------------------

if redis.call('ZCARD', user_inflight_key) >= max_user_concurrency then
  return {2, 'user_concurrency', tostring(-1)}
end

local ok_r, tat_r, wait_r, ttl_r = gcra_eval(quota_rpm_key, requests_per_sec, burst_requests, 1)
if not ok_r then
  return {2, 'user_rpm', tostring(wait_r)}
end

local ok_t, tat_t, wait_t, ttl_t = gcra_eval(quota_tokens_key, tokens_per_sec, burst_tokens, est_tokens)
if not ok_t then
  return {2, 'user_tpm', tostring(wait_t)}
end

-- ---- capacity: sticky backend first, then router-chosen order ------------

local num_benched = 0
local trailing = #KEYS - NUM_FIXED_KEYS
if trailing % 2 ~= 0 then
  return redis.error_reply('admit: odd number of candidate keys (' .. trailing .. ')')
end
local num_candidates = trailing / 2

-- 1 = has capacity, 0 = full, -1 = benched
local function probe(ci)
  local argv_i = NUM_FIXED_ARGS + 3*ci - 2
  local cooldown_threshold = tonumber(ARGV[argv_i + 2])
  if cooldown_threshold > 0 then
    local errs = tonumber(redis.call('GET', KEYS[NUM_FIXED_KEYS + 2*ci - 1]) or '0')
    if errs >= cooldown_threshold then
      return -1
    end
  end
  if redis.call('ZCARD', KEYS[NUM_FIXED_KEYS + 2*ci]) < tonumber(ARGV[argv_i + 1]) then
    return 1
  end
  return 0
end

local chosen_ci = nil
local sticky_ci = nil
local sticky = 'off'

if sticky_ttl_sec > 0 then
  local sticky_backend_id = redis.call('GET', sticky_key)
  if sticky_backend_id then
    sticky = 'repinned'
    for ci = 1, num_candidates do
      if ARGV[NUM_FIXED_ARGS + 3*ci - 2] == sticky_backend_id then
        sticky_ci = ci
        break
      end
    end
    if sticky_ci then
      local p = probe(sticky_ci)
      if p == 1 then
        chosen_ci = sticky_ci
        sticky = 'hit'
      elseif p < 0 then
        num_benched = 1
      end
    end
  else
    sticky = 'new'
  end
end

if not chosen_ci then
  for ci = 1, num_candidates do
    if ci ~= sticky_ci then
      local p = probe(ci)
      if p == 1 then
        chosen_ci = ci
        break
      elseif p < 0 then
        num_benched = num_benched + 1
      end
    end
  end
end

-- ---- capacity reject ------------------------------------------------------

if not chosen_ci then
  redis.call('HINCRBY', model_rejects_key, 'capacity_rejects_total', 1)
  redis.call('HSET', model_rejects_key, 'last_reject_ts', tostring(now))

  local reason = 'saturated'
  if num_candidates == 0 then
    reason = 'no_candidates'
  elseif num_benched >= num_candidates then
    reason = 'all_benched'
  end

  return {3, reason}
end

-- ---- commit ---------------------------------------------------------------

local chosen_backend_id = ARGV[NUM_FIXED_ARGS + 3*chosen_ci - 2]
local chosen_inflight_key = KEYS[NUM_FIXED_KEYS + 2*chosen_ci]

if tat_r then redis.call('SET', quota_rpm_key, tostring(tat_r), 'EX', ttl_r) end
if tat_t then redis.call('SET', quota_tokens_key, tostring(tat_t), 'EX', ttl_t) end

redis.call('ZADD', user_inflight_key,   now, request_id)
redis.call('ZADD', chosen_inflight_key, now, request_id)
redis.call('ZADD', model_inflight_key,  now, request_id)

local row = cjson.encode({
  request_id     = request_id,
  model_name     = model_name,
  user_id        = user_id,
  backend_id     = chosen_backend_id,
  est_tokens     = est_tokens,
  admit_ts       = now,
  tokens_per_sec = tokens_per_sec,
  burst_tokens   = burst_tokens,
  sticky         = sticky,
})
redis.call('SET', reservation_key, row)
redis.call('ZADD', deadlines_key, now + lease_sec, request_id)
if sticky_ttl_sec > 0 then
  redis.call('SET', sticky_key, chosen_backend_id, 'EX', sticky_ttl_sec)
end
return {1, chosen_backend_id, sticky}
