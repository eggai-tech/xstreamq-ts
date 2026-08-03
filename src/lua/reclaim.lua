-- Atomically reclaim one stuck PEL entry: move it to the retry (or DLQ) stream
-- and ack it on the source, in a single server-side step.
--
-- Done as two round-trips — XADD to the destination, then XACK on the source —
-- there is a crash window between them: the message lands in the retry stream
-- but stays in the PEL, so a restarted reclaimer moves it a second time. Redis
-- runs a script atomically with no interleaving, so the XADD(dest) +
-- XACK(source) here cannot be torn apart: there is no "copied but not acked"
-- gap, hence no duplicate-on-reclaimer-restart.
--
-- The script also re-verifies the idle threshold under the same atomic step, so
-- it is safe against the race where the live consumer acks a message late,
-- between the reclaimer's scan and this call: a no-longer-pending (or
-- not-yet-idle-enough) entry returns 'skip' and is left untouched.
--
-- We never decode the user body. We only read/rewrite the `rc` (retry count)
-- field and stamp `oid` (original id), copying every other field verbatim — so
-- this works for any body without cjson touching it.
--
-- `parse_rc` below must accept exactly what the codec's parseRetryCount accepts.
-- The envelope is an open contract, so both sides read foreign values, and any
-- disagreement between them is a routing bug (see envelope.ts).
--
-- KEYS[1] = source stream key
-- KEYS[2] = retry stream key
-- KEYS[3] = dlq stream key ("" when no DLQ is configured)
-- ARGV[1] = consumer group
-- ARGV[2] = message id to reclaim
-- ARGV[3] = effective idle threshold in ms (base, escalated by backoff, etc.)
-- ARGV[4] = max_retries (-1 = unlimited; route to retry forever)
-- ARGV[5] = retry stream MAXLEN (~) cap (-1 = no trim). NEVER applied to the DLQ.
--
-- Returns {action, new_retry_count} where action is one of:
--   'retry'       moved to the retry stream (new_retry_count = bumped count)
--   'dlq'         exceeded max_retries, moved to the DLQ
--   'poison_dlq'  no body field, moved to the DLQ (count not tracked → 0)
--   'poison_drop' no body field, no DLQ → acked and dropped (0)
--   'skip'        not pending or not idle enough → left untouched (0)
--   'gone'        no longer in the stream (trimmed) → acked to clear PEL (0)

local source = KEYS[1]
local retry  = KEYS[2]
local dlq    = KEYS[3]

local group       = ARGV[1]
local id          = ARGV[2]
local min_idle    = tonumber(ARGV[3])
local max_retries = tonumber(ARGV[4])
local retry_max   = tonumber(ARGV[5])

-- 1. Re-verify the entry is still pending AND idle enough, atomically. The
--    extended XPENDING form (start end count) returns per-entry idle and works
--    on Redis 5+ (no IDLE filter needed). If it was acked since the scan, or its
--    idle was reset by a redelivery, bail out.
local pend = redis.call('XPENDING', source, group, id, id, 1)
if (not pend) or (#pend == 0) then
  return {'skip', 0}
end
local idle = tonumber(pend[1][3])
if idle < min_idle then
  return {'skip', 0}
end

-- 2. Read the entry. XACK does not delete from the stream, so it is still here.
local entries = redis.call('XRANGE', source, id, id)
if (not entries) or (#entries == 0) then
  -- Trimmed away (e.g. publisher MAXLEN) while pending: clear the dangling PEL ref.
  redis.call('XACK', source, group, id)
  return {'gone', 0}
end

-- `rc` is a non-negative integer string, or it is nothing.
--
-- This must accept EXACTLY what the codec's parseRetryCount accepts (/^\d+$/) —
-- Lua's %d is [0-9], the same class. A bare tonumber() would be wrong in both
-- directions: it accepts negatives, hex, exponents and whitespace that the codec
-- turns into 0, and every one of those disagreements is a routing bug. A
-- negative is the dangerous one: rc + 1 climbs from below zero, never crosses
-- max_retries, and the message retries forever instead of dead-lettering.
local function parse_rc(raw)
  if raw ~= nil and string.match(raw, '^%d+$') ~= nil then
    return tonumber(raw)
  end
  return 0
end

-- entries[1] = { id, { field1, value1, field2, value2, ... } }
local fields = entries[1][2]
local rc, has_rc, has_oid, has_body = 0, false, false, false
local i = 1
while i <= #fields do
  local k = fields[i]
  if     k == 'rc'  then has_rc = true; rc = parse_rc(fields[i + 1])
  elseif k == 'oid' then has_oid = true
  elseif k == 'b'   then has_body = true end
  i = i + 2
end

-- Build the XADD argv: copy every field, bumping rc and stamping oid.
local function build_xadd(dest, cap, new_rc)
  local args = {dest}
  if cap >= 0 then
    args[#args + 1] = 'MAXLEN'
    args[#args + 1] = '~'
    args[#args + 1] = tostring(cap)
  end
  args[#args + 1] = '*'
  local j = 1
  while j <= #fields do
    local k, v = fields[j], fields[j + 1]
    if k == 'rc' and new_rc ~= nil then v = tostring(new_rc) end
    args[#args + 1] = k
    args[#args + 1] = v
    j = j + 2
  end
  if (not has_rc) and (new_rc ~= nil) then
    args[#args + 1] = 'rc'
    args[#args + 1] = tostring(new_rc)
  end
  if not has_oid then
    args[#args + 1] = 'oid'
    args[#args + 1] = id
  end
  return args
end

-- 3. Poison: no body field — nothing a handler could ever process. DLQ it
--    (unbounded) or, with no DLQ, drop it (ack) loudly rather than spin forever.
--    An unusable rc is NOT poison: the envelope is documented as open, a foreign
--    producer may publish bare {b=...} entries, and the envelope codec defaults
--    rc to 0 — so the consumer happily processes them. The Lua must agree, or the
--    first handler failure would skip every retry (straight to DLQ) or, with
--    max_retries unlimited, ack-and-drop the message. parse_rc treats it as 0;
--    the rewrite above repairs the field on the copy.
if not has_body then
  if dlq ~= '' then
    redis.call('XADD', unpack(build_xadd(dlq, -1, nil)))
    redis.call('XACK', source, group, id)
    return {'poison_dlq', 0}
  else
    redis.call('XACK', source, group, id)
    return {'poison_drop', 0}
  end
end

-- 4. Route: DLQ once the bumped count exceeds max_retries, else the retry stream.
--    The DLQ is written WITHOUT a MAXLEN cap — a dead letter must never be
--    silently trimmed away, and here that is true by construction.
local new_rc = rc + 1
if (max_retries >= 0) and (dlq ~= '') and (new_rc > max_retries) then
  redis.call('XADD', unpack(build_xadd(dlq, -1, new_rc)))
  redis.call('XACK', source, group, id)
  return {'dlq', new_rc}
else
  redis.call('XADD', unpack(build_xadd(retry, retry_max, new_rc)))
  redis.call('XACK', source, group, id)
  return {'retry', new_rc}
end
