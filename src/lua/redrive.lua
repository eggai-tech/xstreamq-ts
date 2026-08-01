-- Atomically redrive one DLQ entry back to its source stream: re-publish the
-- body (+ headers) as a fresh message and delete it from the DLQ, in a single
-- server-side step.
--
-- This is the engine behind the public redrive API. Doing it server-side closes
-- the crash window the manual, client-side redrive warns about: a publish() then
-- a separate xdel() can crash in between and redrive the same message twice. Here
-- the XADD(source) + XDEL(dlq) run atomically with no interleaving, so a dead
-- letter is moved exactly once.
--
-- The redriven message is a FRESH publish — retry count reset to 0 and no `oid`
-- stamp — exactly like calling publish() with the body + headers. We copy only
-- the `b` (body) and `h` (headers) fields verbatim; the body is never decoded.
--
-- KEYS[1] = dlq stream key
-- KEYS[2] = source stream key
-- ARGV[1] = message id in the DLQ to redrive
--
-- Returns a status array:
--   {'ok', new_id}  redriven — re-published on the source, removed from the DLQ
--   {'gone'}        the DLQ entry is no longer there (already redriven/purged),
--                   making redrive an idempotent no-op
--   {'poison'}      the entry has no body to republish (a poison dead letter —
--                   the reclaimer's own poison path writes these) and is LEFT in
--                   the DLQ untouched

local dlq    = KEYS[1]
local source = KEYS[2]
local id     = ARGV[1]

local entries = redis.call('XRANGE', dlq, id, id)
if (not entries) or (#entries == 0) then
  return {'gone'}
end

-- entries[1] = { id, { field1, value1, field2, value2, ... } }
local fields = entries[1][2]
local body, headers = nil, nil
local i = 1
while i <= #fields do
  local k = fields[i]
  if     k == 'b' then body = fields[i + 1]
  elseif k == 'h' then headers = fields[i + 1] end
  i = i + 2
end

-- A DLQ entry with no body can't be re-published. Leave it exactly where it is:
-- poison dead letters are the entries a human most needs to triage, and the DLQ
-- is never trimmed — deleting one here would silently destroy the evidence.
-- Purge it explicitly once triaged.
if body == nil then
  return {'poison'}
end

-- Validate-first, write-last: reads and checks are done; now the two writes.
local args = {source, '*', 'b', body, 'rc', '0'}
if headers ~= nil then
  args[#args + 1] = 'h'
  args[#args + 1] = headers
end
local new_id = redis.call('XADD', unpack(args))
redis.call('XDEL', dlq, id)
return {'ok', new_id}
