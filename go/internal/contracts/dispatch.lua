-- JobLoom Redis 0004: EVALSHA sha 1 prefix operation request_json.
-- Standalone only. See ../redis-model.md for layout, wire types and limits.
-- Validate application inputs before writes: Redis scripts do not roll back.
local call, encode, decode = redis.call, cjson.encode, cjson.decode
local op, raw = ARGV[1], ARGV[2]
local p, req, now, revision, writing
local handlers = {}
local layout = '0004'
local max_time, max_int = 99999999999999, 2147483647
local max_token = '9223372036854775807'

local function check(condition, code)
    if not condition then error({code = code or 'invalid_argument'}, 0) end
end

local function object(t)
    check(type(t) == 'table')
    -- Optional fields sent as JSON null have the same meaning as omission.
    for k, v in pairs(t) do
        check(type(k) == 'string')
        if v == cjson.null then t[k] = nil end
    end
    return t
end

local function array(t, min, max)
    check(type(t) == 'table' and #t >= min and #t <= max)
    for k in pairs(t) do check(type(k) == 'number' and k >= 1 and k <= #t) end
    return t
end

local function text(v, default)
    if v == nil then v = default end
    check(type(v) == 'string' and v ~= '')
    return v
end

local function optional(v)
    if v == nil or v == '' then return nil end
    return text(v)
end

local function filter_text(v)
    if v ~= nil then return text(v) end
end

local function id(v)
    check(not string.find(text(v), '[^!-~]'))
    return v
end

local function number(v, low, high, default)
    if v == nil then v = default end
    check(type(v) == 'number' and v >= low and v <= high and math.floor(v) == v)
    return v
end

local function instant(v)
    if v == nil then return nil end
    return number(v, 0, max_time)
end

local function deadline()
    return now + number(req.lease_duration_ms, 1, max_time - now, 30000)
end

-- Never route an int64 through floating-point arithmetic or cjson numbers.
local function token(s)
    check(type(s) == 'string' and (s == '0' or string.match(s, '^[1-9]%d*$'))
        and (#s < 19 or (#s == 19 and s <= max_token)))
    return s
end

local function increment(s)
    check(token(s) ~= max_token, 'invalid_state_transition')
    local i = #s
    while i > 0 and s:sub(i,i) == '9' do i = i - 1 end
    if i == 0 then return '1' .. string.rep('0', #s) end
    return s:sub(1, i - 1) .. string.char(s:byte(i) + 1) .. string.rep('0', #s - i)
end

local function begin_write()
    if not writing then
        writing = true
        -- Keep evidence of initialization even for a cache-only namespace.
        if not revision then call('MSET', p .. 'initialized', '1', p .. 'version', layout) end
    end
end

local function fetch(kind, key)
    local row = call('HGET', p .. kind, key)
    if row then return decode(row) end
end

local function get(kind, key)
    local row = fetch(kind, text(key))
    check(row, 'not_found')
    return row
end

local function put(kind, row)
    call('HSET', p .. kind, row.id, encode(row))
end

local function part(value)
    if not value then return '-' end
    return #value .. ':' .. value
end

local function member(ms, key)
    return string.format('%014.0f', ms) .. key
end

local function row_id(entry)
    return entry:sub(15)
end

local function page()
    check((req.before_ms == nil) == (req.before_id == nil))
    local before = req.before_ms and member(instant(req.before_ms), text(req.before_id))
    return number(req.limit, 1, 201, 50), before
end

local function list(kind, index, filter, lower, upper)
    local limit, before = page()
    if upper and (not before or upper < before) then before = upper end
    -- A residual predicate is used only on bounded Run membership.
    local rows = call('ZREVRANGEBYLEX', index, before and '(' .. before or '+',
                      lower and '[' .. lower or '-', 'LIMIT', 0, filter and 1024 or limit)
    local out = {}
    for _, entry in ipairs(rows) do
        local row = get(kind, row_id(entry))
        if not filter or filter(row) then out[#out + 1] = row end
        if #out == limit then break end
    end
    return out, true
end

function handlers.time() return now end

local function pause_index(queue)
    return p .. 'pauses:' .. part(queue)
end

local function pause_id(queue, kind)
    return call('HGET', p .. 'pauses:scope', part(queue) .. part(kind))
end

local function set_pause(typed, paused)
    local queue, kind = text(req.queue), typed and text(req.job_type) or nil
    check(typed or req.job_type == nil)
    local key = paused and id(req.id)
    local old = pause_id(queue, kind)
    local scope = part(queue) .. part(kind)
    if paused and not old then
        check(call('HEXISTS', p .. 'pauses', key) == 0, 'already_exists')
        local entry = member(now, key)
        begin_write()
        put('pauses', {id=key, queue=queue, job_type=kind, paused_at=now})
        call('HSET', p .. 'pauses:scope', scope, key)
        call('ZADD', pause_index(), 0, entry)
        call('ZADD', pause_index(queue), 0, entry)
    elseif not paused and old then
        local row = get('pauses', old)
        local entry = member(row.paused_at, old)
        begin_write()
        call('HDEL', p .. 'pauses', old)
        call('HDEL', p .. 'pauses:scope', scope)
        call('ZREM', pause_index(), entry)
        call('ZREM', pause_index(queue), entry)
    end
    return {queue=queue, job_type=kind, paused=paused}
end

function handlers.pause_queue() return set_pause(false, true) end
function handlers.resume_queue() return set_pause(false, false) end
function handlers.pause_job_type() return set_pause(true, true) end
function handlers.resume_job_type() return set_pause(true, false) end
function handlers.list_queue_pauses()
    return list('pauses', pause_index(filter_text(req.queue)))
end

-- Run summaries and ready-set representation. Only the first ready Job of
-- each active, unsaturated Run is published in the two outer queue indexes.
local function qkey(queue)
    return p .. 'q:' .. part(queue)
end

local function run_jobs(rid)
    return p .. 'run:members:' .. rid
end

local function run_ready(rid)
    return p .. 'run:ready:' .. rid
end

local function ready(queue, job_type)
    return qkey(queue) .. ':ready:' .. part(job_type)
end

-- At most one deferred inner head per skipped Run and outer stream.
local function frontier(key)
    return p .. 'frontier:' .. key
end

local function publish_head(queue, job_type, entry, score)
    local all, typed = ready(queue), ready(queue, job_type)
    if call('HDEL', p .. 'blocked', all, typed) > 0 then
        call('UNLINK', frontier(all), frontier(typed))
    end
    if score then
        call('ZADD', all, score, entry)
        call('ZADD', typed, score, entry)
    else
        call('ZREM', all, entry)
        call('ZREM', typed, entry)
    end
end

local function head(run, show)
    if not run then return end
    if show and (run.control_status ~= 'active' or run.running_items >= run.run_concurrency) then
        return
    end
    local top = call('ZRANGE', run_ready(run.id), 0, 0, 'WITHSCORES')
    if top[1] then publish_head(run.queue, run.task_type, top[1], show and top[2]) end
end

local function save_run(run, previous)
    local entry = member(run.created_at, run.id)
    if not previous then call('ZADD', p .. 'runs:all', 0, entry) end
    if run.status ~= previous then
        if previous then call('ZREM', p .. 'runs:' .. previous, entry) end
        call('ZADD', p .. 'runs:' .. run.status, 0, entry)
    end
    run.updated_at = now
    put('runs', run)
end

local counter = {running='running_items', completed='completed_items',
                 dead='failed_items', cancelled='cancelled_items'}

local function count_run(run, old, new)
    if counter[old] then run[counter[old]] = run[counter[old]] - 1 end
    if counter[new] then run[counter[new]] = run[counter[new]] + 1 end
    if new == 'running' and not run.started_at then run.started_at = now end
    if run.completed_items + run.failed_items + run.cancelled_items == run.total_items then
        if op == 'cancel_run' then run.status, run.control_status = 'cancelled', 'cancelled'
        elseif run.completed_items == run.total_items then run.status = 'completed'
        elseif run.completed_items == 0 then run.status = 'failed'
        else run.status = 'partial_failed' end
        run.finished_at = run.finished_at or now
    else
        run.status = run.started_at and 'running' or 'pending'
        run.finished_at = nil
    end
end

local function waiting(state)
    return state == 'pending' or state == 'retry_wait'
end

local function add_waiting(j)
    if j.expires_at then call('ZADD', p .. 'expiry', j.expires_at, j.id) end
    if j.run_at > now then
        call('ZADD', qkey(j.queue) .. ':delayed', j.run_at, j.id)
    elseif j.run_id then
        call('ZADD', run_ready(j.run_id), -j.priority, member(j.run_at, j.id))
    else
        publish_head(j.queue, j.job_type, member(j.run_at, j.id), -j.priority)
    end
end

local function remove_waiting(j)
    if j.expires_at then call('ZREM', p .. 'expiry', j.id) end
    call('ZREM', qkey(j.queue) .. ':delayed', j.id)
    if j.run_id then
        call('ZREM', run_ready(j.run_id), member(j.run_at, j.id))
    else
        publish_head(j.queue, j.job_type, member(j.run_at, j.id))
    end
end

local function reposition(j, priority, at)
    local run = j.run_id and get('runs', j.run_id)
    head(run, false)
    remove_waiting(j)
    j.priority, j.run_at, j.updated_at = priority, at, now
    add_waiting(j)
    head(run, true)
    put('jobs', j)
end

-- Composite indexes cover every combination of queue, job_type and status.
-- No scan through unrelated tenants or terminal rows on filtered reads.
local function job_index(queue, kind, status)
    return p .. 'list:' .. part(queue) .. part(kind) .. part(status)
end

local function dead_index(queue, kind, code)
    return p .. 'dead:' .. part(queue) .. part(kind) .. part(code)
end

local function index_four(j, index, field, entry, add)
    local function change(key)
        if add then call('ZADD', key, 0, entry) else call('ZREM', key, entry) end
    end
    change(index(nil, nil, field))
    change(index(j.queue, nil, field))
    change(index(nil, j.job_type, field))
    change(index(j.queue, j.job_type, field))
end

local function index_job(j, status, add)
    index_four(j, job_index, status, member(j.created_at, j.id), add)
end

local function index_dead(j, add)
    if j.run_id then return end
    local entry = member(j.finished_at, j.id)
    index_four(j, dead_index, nil, entry, add)
    if j.last_error_code then index_four(j, dead_index, j.last_error_code, entry, add) end
end

function handlers.preview_dead_jobs()
    local lower, upper = instant(req.finished_from), instant(req.finished_before)
    check(not lower or not upper or lower < upper)
    local index = dead_index(filter_text(req.queue), filter_text(req.job_type), filter_text(req.error_code))
    return list('jobs', index, nil, lower and member(lower, ''), upper and member(upper, ''))
end

local function insert(j)
    local q = qkey(j.queue)
    call('ZADD', p .. 'queues', 0, j.queue)
    if j.dedup_key then call('HSET', q .. ':dedup', j.dedup_key, j.id) end
    if j.submission_id then call('HSET', q .. ':receipts', j.submission_id, j.id) end
    if j.run_id then call('ZADD', run_jobs(j.run_id), 0, member(j.created_at, j.id)) end
    call('HINCRBY', q .. ':counts', j.status, 1)
    index_job(j, nil, true)
    index_job(j, j.status, true)
    add_waiting(j)
    put('jobs', j)
end

local function prepare_job(item, key, run, budget)
    local queue, kind, at
    if run then
        queue, kind, at = run.queue, run.task_type, now
    else
        check(item.run_id == nil, 'invalid_state_transition')
        queue, kind, at = text(item.queue, 'default'), text(item.job_type), instant(item.run_at) or now
    end
    return {id=id(key), queue=queue, job_type=kind, run_id=run and run.id,
            item_key=optional(item.item_key), dedup_key=optional(item.dedup_key),
            concurrency_key=optional(item.concurrency_key),
            execution_timeout_ms=item.execution_timeout_ms ~= nil and number(item.execution_timeout_ms, 1, 86400000) or nil,
            expires_at=instant(item.expires_at),
            submission_id=optional(item.submission_id), cache_key=optional(item.cache_key),
            trace_parent=optional(item.trace_parent), priority=number(item.priority, -2147483648, max_int, 0),
            payload_json=text(item.payload_json, '{}'), max_attempts=number(budget, 1, max_int, 3),
            attempts=0, fencing_token='0', status='pending', run_at=at, created_at=now, updated_at=now}
end

-- The last member can be one of many in a rescue, expiry or cancellation.
-- Project every affected group on detached rows before the first write.
-- A conflict in the last group must not leave the first group settled.
local projections, finishes, admissions = {}, {}, {}
local function reserve_job(j)
    check(call('HEXISTS', p .. 'jobs', j.id) == 0, 'already_exists')
    local n = admissions[j.queue] or tonumber(call('HGET', qkey(j.queue) .. ':counts', 'pending') or '0')
    check(n and n >= 0 and n < max_time, 'invalid_state_transition')
    admissions[j.queue] = n + 1
end

local function target_fields(input, finish)
    local t = object(input)
    for k in pairs(t) do
        check(k == 'queue' or k == 'job_type' or k == 'payload_json' or k == 'concurrency_key'
              or (finish and k == 'when') or (not finish and k == 'dedup_key'))
    end
    check(text(t.queue):find('%S') and text(t.job_type):find('%S'))
    t.payload_json = text(t.payload_json, '{}')
    check(#t.payload_json <= 16384)
    for _, key in ipairs({'concurrency_key','dedup_key'}) do
        if t[key] ~= nil then check(text(t[key]):find('%S')) end
    end
    if t.when ~= nil then
        local seen = {}
        for _, state in ipairs(array(t.when, 1, 4)) do
            check(not seen[state] and (state == 'completed' or state == 'failed'
                  or state == 'partial_failed' or state == 'cancelled'))
            seen[state] = true
        end
    end
    return t
end

local function plan_settlement(j, target)
    if not j.run_id then return end
    local r = projections[j.run_id] or get('runs', j.run_id)
    projections[j.run_id] = r
    if not r.on_finish then return end
    check(not r.finished_at, 'invalid_state_transition')
    count_run(r, j.status, target)
    if not r.finished_at then return end
    local generation = increment(r.terminal_generation)
    local snapshot = {run_id=r.id, terminal_generation=generation, status=r.status,
                      total_items=r.total_items, completed_items=r.completed_items,
                      failed_items=r.failed_items, cancelled_items=r.cancelled_items, finished_at_ms=now}
    local policy = target_fields(r.on_finish, true)
    local selected = not policy.when
    for _, state in ipairs(policy.when or {}) do
        if state == r.status then selected = true end
    end
    local job
    if selected then
        job = prepare_job(policy, 'fin_' .. r.id .. '_' .. generation)
        reserve_job(job)
        -- payload_json is prevalidated JSON text, never a cjson number/table.
        job.payload_json = '{"input":' .. policy.payload_json .. ',"run":' .. encode(snapshot) .. '}'
        snapshot.job_id = job.id
    end
    snapshot.finished_at_ms, snapshot.finished_at = nil, now
    snapshot.outcome = selected and 'enqueued' or 'skipped'
    finishes[r.id] = {generation=generation, summary=encode(snapshot), job=job}
end

local function plan_failure(j, retry)
    if not retry or j.attempts >= j.max_attempts then plan_settlement(j, 'dead')
    elseif j.expires_at and j.expires_at <= now then plan_settlement(j, 'cancelled') end
end

local function run_history(rid)
    return p .. 'run:finishes:' .. rid
end

local function update_run(run, old, new)
    if not run then return end
    local previous = run.status
    count_run(run, old, new)
    local plan = run.finished_at and finishes[run.id]
    if plan then
        run.terminal_generation = plan.generation
        local index = run_history(run.id)
        call('LPUSH', index, plan.summary)
        call('LTRIM', index, 0, 15)
        if plan.job then insert(plan.job) end
    end
    save_run(run, previous)
    head(run, true)
end

local function job_status(jid)
    local j = fetch('jobs', jid)
    return j and j.status or cjson.null
end

function handlers.list_run_finishes()
    local r = get('runs', req.run_id)
    local out = {}
    for i, value in ipairs(call('LRANGE', run_history(r.id), 0, 15)) do
        local row = decode(value)
        if row.job_id then row.job_status = job_status(row.job_id) end
        out[i] = row
    end
    return out, true
end

-- Caller has already updated the execution-specific fields of the Job.
-- Move all secondary indexes, revoke or reserve a slot and update the Run.
local function transition(j, target)
    local q, old = qkey(j.queue), j.status
    local run = j.run_id and get('runs', j.run_id)
    head(run, false)
    if waiting(old) then remove_waiting(j)
    elseif old == 'running' then
        call('ZREM', p .. 'leases', j.id)
        if j.concurrency_key then call('SREM', p .. 'conc:' .. j.concurrency_key, j.id) end
    elseif old == 'dead' then call('ZREM', q .. ':dlq', j.id) end
    if waiting(target) then add_waiting(j)
    elseif target == 'running' then
        call('ZADD', p .. 'leases', j.locked_until, j.id)
        if j.concurrency_key then call('SADD', p .. 'conc:' .. j.concurrency_key, j.id) end
    elseif target == 'dead' then
        call('ZADD', q .. ':dlq', now, j.id)
        index_dead(j, true)
    end
    if j.dedup_key then
        if waiting(target) or target == 'running' then
            call('HSET', q .. ':dedup', j.dedup_key, j.id)
        elseif call('HGET', q .. ':dedup', j.dedup_key) == j.id then
            call('HDEL', q .. ':dedup', j.dedup_key)
        end
    end
    index_job(j, old, false)
    index_job(j, target, true)
    call('HINCRBY', q .. ':counts', old, -1)
    call('HINCRBY', q .. ':counts', target, 1)
    j.status, j.updated_at = target, now
    put('jobs', j)
    update_run(run, old, target)
    return j
end

local function valid_start(j, clone)
    check(not j.expires_at or j.expires_at > math.max(now, j.run_at),
          clone and 'invalid_state_transition' or 'invalid_argument')
end

local function outcome(j, dedup, bump)
    return {job=j, deduplicated=dedup, priority_bumped=bump}
end

function handlers.enqueue()
    local j = prepare_job(req, req.id, nil, req.max_attempts)
    local q = qkey(j.queue)
    local receipt = j.submission_id and call('HGET', q .. ':receipts', j.submission_id)
    if receipt then return outcome(get('jobs', receipt), true, false) end
    valid_start(j)
    local current = j.dedup_key and call('HGET', q .. ':dedup', j.dedup_key)
    if current then
        check(not j.submission_id, 'already_exists')
        local found = get('jobs', current)
        local bump = waiting(found.status) and j.priority > found.priority
            and (not found.expires_at or found.expires_at > now)
        if bump then
            begin_write()
            local at = found.status == 'pending' and math.min(found.run_at, j.run_at) or found.run_at
            reposition(found, j.priority, at)
        end
        return outcome(found, true, bump)
    end
    check(call('HEXISTS', p .. 'jobs', j.id) == 0, 'already_exists')
    begin_write()
    insert(j)
    return outcome(j, false, false)
end

local function preflight(jobs, clone)
    local seen = {}
    local function reserve(index, key)
        if not key then return end
        local key_id = part(index) .. key
        check(not seen[key_id] and call('HEXISTS', index, key) == 0, 'already_exists')
        seen[key_id] = true
    end
    for _, j in ipairs(jobs) do
        valid_start(j, clone)
        local q = qkey(j.queue)
        reserve(p .. 'jobs', j.id)
        reserve(q .. ':dedup', j.dedup_key)
        reserve(q .. ':receipts', j.submission_id)
    end
end

function handlers.enqueue_batch()
    local jobs = {}
    for i, item in ipairs(array(req.items, 1, 1024)) do
        object(item)
        jobs[i] = prepare_job(item, item.id, nil, item.max_attempts)
    end
    preflight(jobs)
    begin_write()
    for _, j in ipairs(jobs) do insert(j) end
    return jobs, true
end

-- Promote a bounded prefix before looking at priorities. If there is more,
-- the client must repeat; not even one low-priority row may leapfrog it.
local function promote(queue)
    local delayed = qkey(queue) .. ':delayed'
    local rows = call('ZRANGEBYSCORE', delayed, '-inf', now, 'LIMIT', 0, 513)
    if #rows == 0 then return false end
    begin_write()
    for i = 1, math.min(#rows, 512) do
        local j = get('jobs', rows[i])
        local run = j.run_id and get('runs', j.run_id)
        head(run, false)
        call('ZREM', delayed, j.id)
        if waiting(j.status) then add_waiting(j) end
        head(run, true)
    end
    return #rows > 512
end

-- K-way merge of one stream per accepted type (or the whole queue) and
-- one stream per selected Run. Read all selected tokens BEFORE any claim.
local function select_jobs(queue, accepted, limit)
    local streams, chosen, prefixes = {}, {}, {}
    local scan_cap, scanned = math.min(4096, math.max(limit * 16, 256)), 0
    local run_free, paused = {}, {}
    local limits, running, key_next = {}, {}, {}
    local function type_paused(kind)
        if paused[kind] == nil then paused[kind] = pause_id(queue, kind) end
        return paused[kind]
    end
    local function key_blocked(key)
        if not key then return false end
        if limits[key] == nil then limits[key] = fetch('resource_limits', key) or false end
        local rl = limits[key]
        if not rl then return false end
        if (rl.cooldown_until or 0) > now or (key_next[key] or rl.next_allowed_at or 0) > now then
            return true
        end
        if rl.max_concurrency then
            running[key] = running[key] or call('SCARD', p .. 'conc:' .. key)
            return running[key] >= rl.max_concurrency
        end
        return false
    end

    -- Only a contiguous prefix with proven, still-closed gates can be skipped.
    -- Every change to stream membership or order drops its proof. A skipped
    -- Run head is NOT proof of a blocked tail: merge its first unproven
    -- member with the remaining outer heads on the next call.
    local function advance(s)
        local first = call('ZRANGE', s.key, s.offset, s.offset, 'WITHSCORES')
        s.entry = first[1]
        if s.entry then
            s.score = tonumber(first[2])
            streams[#streams + 1] = s
        end
    end
    local function closed(old)
        if old.kind then return type_paused(old.kind) end
        if old.elapsed then return old.elapsed <= now end
        -- Accept an old single-key hint, but never let an older reader
        -- mistake one closed gate for proof of an entire mixed prefix.
        if old.resource then old.resources = {old.resource} end
        if not old.resources or #old.resources == 0 or #old.resources > 16 then return false end
        for _, resource in ipairs(old.resources) do
            if not key_blocked(resource) then return false end
        end
        return true
    end
    local function open(key)
        local old = fetch('blocked', key)
        local s = {key=key, offset=0, moves={}}
        if old and closed(old) then
            s.offset, s.resources, s.kind, s.elapsed = old.offset, old.resources, old.kind, old.elapsed
            s.continuing = true
            advance({key=frontier(key), root=s, offset=0})
        end
        s.proven, s.start = s.offset, s.offset
        prefixes[#prefixes + 1] = s
        advance(s)
    end
    local function prove(s, j, by_type, by_key, tail)
        local root = s.root or s
        if (not s.root or s.inner) and s.proven ~= s.offset then return end
        if by_type then
            if root.resources or root.elapsed or (root.kind and root.kind ~= j.job_type) then return end
            root.kind = j.job_type
        elseif by_key and not root.kind and not root.elapsed then
            root.resources = root.resources or {}
            local seen = false
            for _, key in ipairs(root.resources) do
                if key == j.concurrency_key then seen = true; break end
            end
            if not seen then
                if #root.resources == 16 then return end
                root.resources[#root.resources + 1] = j.concurrency_key
            end
        elseif j.expires_at and j.expires_at <= now and not root.kind and not root.resources then
            root.elapsed = math.max(root.elapsed or 0, j.expires_at)
        else
            return
        end
        if not s.root or s.inner then s.proven = s.offset + 1 end
        if not s.inner and (s.root or tail) then
            if tail then tail.proven = tail.offset end
            root.moves[#root.moves + 1] = {drop=s.root and s.entry, tail=tail}
        end
    end
    if accepted then
        for kind in pairs(accepted) do
            if not type_paused(kind) then open(ready(queue, kind)) end
        end
    else
        open(ready(queue))
    end
    while #chosen < limit and #streams > 0 and scanned < scan_cap do
        scanned = scanned + 1
        local best, idx = streams[1], 1
        for i = 2, #streams do
            local s = streams[i]
            if s.score < best.score or (s.score == best.score and s.entry < best.entry) then
                best, idx = s, i
            end
        end
        streams[idx] = streams[#streams]
        streams[#streams] = nil
        local j = get('jobs', row_id(best.entry))
        check(waiting(j.status) and j.queue == queue and (not accepted or accepted[j.job_type]),
              'invalid_state_transition')
        if j.run_at > now then  -- backwards server clock: defer without claiming
            begin_write()
            reposition(j, j.priority, j.run_at)
            return nil
        end
        local by_type = type_paused(j.job_type)
        local by_key = not by_type and key_blocked(j.concurrency_key)
        local tail
        if not best.inner and j.run_id and not by_type then
            local run = get('runs', j.run_id)
            local free = run.run_concurrency - run.running_items
            check(free > 0 and run.control_status == 'active', 'invalid_state_transition')
            run_free[j.run_id] = free
            local key = run_ready(j.run_id)
            local rank = 0
            if best.root then
                rank = call('ZRANK', key, best.entry)
                check(rank, 'invalid_state_transition')
            end
            tail = {key=key, inner=true, root=best.root or best, offset=rank + 1}
            advance(tail)
        end
        if by_type or by_key or (j.expires_at and j.expires_at <= now) then
            prove(best, j, by_type, by_key, tail)
        elseif not j.run_id or run_free[j.run_id] > 0 then
            check(j.attempts < j.max_attempts, 'invalid_state_transition')
            check(not j.execution_timeout_ms or j.execution_timeout_ms <= max_time - now)
            j.fencing_token = increment(j.fencing_token)
            if j.run_id then run_free[j.run_id] = run_free[j.run_id] - 1 end
            local ck = j.concurrency_key
            local rl = ck and limits[ck]
            if rl then
                if rl.max_concurrency then running[ck] = running[ck] + 1 end
                if rl.min_interval_ms and rl.min_interval_ms > 0 then
                    check(rl.min_interval_ms <= max_time - now)
                    key_next[ck] = now + rl.min_interval_ms
                end
            end
            chosen[#chosen + 1] = j
        end
        best.offset = best.offset + 1
        if not best.inner or run_free[j.run_id] > 0 then advance(best) end
    end
    -- Delay even optimization writes until all selected tokens and deadline
    -- arithmetic have passed. Do not use 'again' to spin on a blocked prefix.
    if scanned == scan_cap and #chosen == 0 then
        for _, s in ipairs(prefixes) do
            if s.proven > s.start or #s.moves > 0 then
                begin_write()
                local index = frontier(s.key)
                -- Publish the proof last; an incomplete frontier is never trusted.
                call('HDEL', p .. 'blocked', s.key)
                if not s.continuing then call('UNLINK', index) end
                for _, move in ipairs(s.moves) do
                    if move.drop then call('ZREM', index, move.drop) end
                    local t = move.tail
                    if t then
                        local first = call('ZRANGE', t.key, t.proven, t.proven, 'WITHSCORES')
                        if first[1] then call('ZADD', index, first[2], first[1]) end
                    end
                end
                call('HSET', p .. 'blocked', s.key, encode({offset=s.proven, resources=s.resources,
                                                            kind=s.kind, elapsed=s.elapsed}))
            end
        end
    end
    return chosen, key_next
end

local function attempts(jid)
    return p .. 'attempts:' .. jid
end

local function runtime_global_limit(scope_type, scope_id)
    local row = fetch('configs', 'runtime\0' .. scope_type .. '\0' .. scope_id)
    if not row or type(row.config_json) ~= 'string' then return nil end
    local ok, parsed = pcall(decode, row.config_json)
    if not ok or type(parsed) ~= 'table' then return nil end
    local lim = parsed.global_limit
    if type(lim) == 'number' and lim >= 1 and lim == math.floor(lim) then return lim end
    return nil
end

local function clamp_global_limit(queue, limit)
    local q_lim = runtime_global_limit('queue', queue)
    if q_lim then
        local running = tonumber(call('HGET', qkey(queue) .. ':counts', 'running') or 0)
        local rem = q_lim - running
        if rem <= 0 then return 0 end
        if rem < limit then limit = rem end
    end
    local g_lim = runtime_global_limit('global', 'default')
    if g_lim then
        -- transition() already maintains this index for every queue.
        local total = call('ZCARD', job_index(nil, nil, 'running'))
        local rem = g_lim - total
        if rem <= 0 then return 0 end
        if rem < limit then limit = rem end
    end
    return limit
end

function handlers.claim()
    local queue, worker, due = text(req.queue, 'default'), text(req.worker_id), deadline()
    local limit = number(req.limit, 1, 256, 1)
    local cap = number(req.attempt_limit, 1, 1000, 20)
    local accepted
    if req.accepted_job_types ~= nil then
        accepted = {}
        for _, kind in ipairs(array(req.accepted_job_types, 0, 1024)) do accepted[text(kind)] = true end
        if not next(accepted) then return {}, true end
    end
    if pause_id(queue) then return {}, true end
    if promote(queue) then return {}, true, true end
    limit = clamp_global_limit(queue, limit)
    if limit <= 0 then return {}, true end
    local chosen, key_next = select_jobs(queue, accepted, limit)
    if not chosen then return {}, true, true end
    local out = {}
    if #chosen > 0 then begin_write() end
    for i, j in ipairs(chosen) do
        local a = {id='att_' .. j.id .. '_' .. j.fencing_token, job_id=j.id,
                   attempt_no=j.fencing_token, fencing_token=j.fencing_token,
                   worker_id=worker, status='running', started_at=now,
                   execution_deadline=j.execution_timeout_ms and now + j.execution_timeout_ms}
        j.attempts, j.active_attempt_id = j.attempts + 1, a.id
        j.started_at, j.locked_by, j.phase = j.started_at or now, worker, nil
        j.locked_until = math.min(due, a.execution_deadline or due)
        call('LPUSH', attempts(j.id), encode(a))
        call('LTRIM', attempts(j.id), 0, cap - 1)
        transition(j, 'running')
        out[i] = {job=j, attempt=a}
    end
    if key_next then
        for ck, next_at in pairs(key_next) do
            local rl = fetch('resource_limits', ck)
            if rl then
                rl.next_allowed_at, rl.updated_at = next_at, now
                call('HSET', p .. 'resource_limits', ck, encode(rl))
            end
        end
    end
    return out, true
end

local function current(j)
    local row = call('LINDEX', attempts(j.id), 0)
    local a = row and decode(row)
    check(a and a.status == 'running' and a.id == j.active_attempt_id
          and a.fencing_token == j.fencing_token, 'fencing_mismatch')
    return a
end

local function owner()
    local j = get('jobs', req.job_id)
    local expected = token(req.fencing_token)
    check(j.status == 'running' and j.locked_until > now and j.fencing_token == expected
          and j.active_attempt_id == req.attempt_id, 'fencing_mismatch')
    return j, current(j)
end

-- One bounded hash per participating Job. Keep the result as text so
-- neither cjson's numeric precision nor its empty-array encoding can leak
-- into the application codec. The SDK checks portable JSON before EVAL.
do
    local conflict = 'invalid_state_transition'

    local function step_owner()
        local key = text(req.step_key)
        local name, version = key:match('^([A-Za-z][A-Za-z0-9_.-]*)@v([1-9][0-9]*)$')
        check(name and #name <= 48 and #version <= 9)
        local j, a = owner()
        check(a.job_id == j.id and (not a.execution_deadline or a.execution_deadline > now),
              'fencing_mismatch')
        check(token(a.attempt_no) ~= '0', conflict)
        return 'steps:' .. j.id, key, a.attempt_no
    end

    local function entries(kind)
        check(call('HLEN', p .. kind) <= 32, conflict)
        return call('HVALS', p .. kind)
    end

    local function save(kind, key, row)
        local data = encode(row)
        begin_write()
        call('HSET', p .. kind, key, data)
        return true
    end

    function handlers.load_step()
        local kind, key, attempt = step_owner()
        local row = fetch(kind, key)
        if not row then return cjson.null end
        check(type(row.result_json) == 'string' and #row.result_json == row.size_bytes
              and row.size_bytes <= 4096 and pcall(decode, row.result_json), conflict)
        local previous = row.reused_attempt or row.committed_attempt
        if previous ~= attempt then
            check(#previous < #attempt or (#previous == #attempt and previous < attempt), conflict)
            row.reused_attempt, row.reused_at = attempt, now
            save(kind, key, row)
        end
        return row.result_json
    end

    function handlers.commit_step()
        local kind, key, attempt = step_owner()
        local raw_result, label = text(req.result_json), req.label
        check(#raw_result <= 4096 and pcall(decode, raw_result))
        if label ~= nil then
            -- Full Unicode label validation is also required in each SDK.
            check(#text(label) <= 256 and label ~= key and not label:find('%c')
                  and not label:find('^%s') and not label:find('%s$'))
            local _, length = label:gsub('[^\128-\191]', '')
            check(length >= 1 and length <= 64)
        end
        local previous = fetch(kind, key)
        if previous then
            check(previous.result_json == raw_result and previous.label == label, conflict)
            return true
        end
        local rows, used = entries(kind), #raw_result
        check(#rows < 32, conflict)
        for _, row in ipairs(rows) do used = used + decode(row).size_bytes end
        check(used <= 16384, conflict)
        return save(kind, key, {ordinal=#rows+1, result_json=raw_result, label=label,
                    size_bytes=#raw_result, committed_attempt=attempt, committed_at=now})
    end

    function handlers.list_job_steps()
        local job = text(req.job_id)
        if call('HEXISTS', p .. 'jobs', job) == 0 then return cjson.null end
        local out = {}
        for i, data in ipairs(entries('steps:' .. job)) do
            local row = decode(data)
            out[i] = {ordinal=row.ordinal, label=row.label, size_bytes=row.size_bytes,
                      committed_attempt=row.committed_attempt, committed_at=row.committed_at,
                      reused_attempt=row.reused_attempt, reused_at=row.reused_at}
        end
        table.sort(out, function(a, b) return a.ordinal < b.ordinal end)
        return out, true
    end
end

function handlers.heartbeat()
    local j, a = owner()
    local phase = optional(req.phase)
    j.locked_until = math.min(math.max(j.locked_until, deadline()), a.execution_deadline or max_time)
    j.updated_at = now
    if phase then j.phase, a.phase = phase, phase end
    begin_write()
    call('LSET', attempts(j.id), 0, encode(a))
    call('ZADD', p .. 'leases', j.locked_until, j.id)
    put('jobs', j)
    return true
end

local function end_attempt(j, a, status)
    a.status, a.finished_at = status, now
    call('LSET', attempts(j.id), 0, encode(a))
    j.active_attempt_id, j.locked_by, j.locked_until = nil, nil, nil
end

function handlers.complete()
    local j, a = owner()
    local result = optional(req.result_json)
    plan_settlement(j, 'completed')
    j.result_json, j.finished_at, a.result_json = result, now, result
    begin_write()
    end_attempt(j, a, 'completed')
    return transition(j, 'completed')
end

local function expire_job(j)
    j.last_error_code, j.last_error_message, j.finished_at = 'job_expired', nil, now
    return transition(j, 'cancelled')
end

function handlers.expire_jobs()
    local limit = number(req.limit, 1, 64, 16)
    local keys = call('ZRANGEBYSCORE', p .. 'expiry', '-inf', now, 'LIMIT', 0, limit)
    local expired_rows, repairs = {}, {}
    for _, key in ipairs(keys) do
        local j = fetch('jobs', key)
        if j and waiting(j.status) and j.expires_at and j.expires_at <= now then
            plan_settlement(j, 'cancelled')
            expired_rows[#expired_rows + 1] = j
        else
            repairs[key] = j and waiting(j.status) and j.expires_at or false
        end
    end
    if #keys > 0 then begin_write() end
    for _, j in ipairs(expired_rows) do expire_job(j) end
    for key, expiry in pairs(repairs) do
        if expiry then call('ZADD', p .. 'expiry', expiry, key)
        else call('ZREM', p .. 'expiry', key) end
    end
    return #expired_rows
end

local function fail(j, a, code, message, retry, lost)
    local allowed = retry ~= nil and j.attempts < j.max_attempts
    local expired_start = allowed and j.expires_at and j.expires_at <= now
    j.last_error_code, j.last_error_message = code, message
    a.error_code, a.error_message = code, message
    end_attempt(j, a, lost and 'lost' or (allowed and not expired_start and 'retry' or 'failed'))
    if expired_start then return expire_job(j) end
    if allowed then
        j.run_at = retry
        return transition(j, 'retry_wait')
    end
    j.finished_at = now
    return transition(j, 'dead')
end

function handlers.fail_or_retry()
    local j, a = owner()
    local code, message, retry = optional(req.error_code), text(req.error_message), instant(req.retry_at)
    plan_failure(j, retry)
    begin_write()
    return fail(j, a, code, message, retry, false)
end

local function expired(index)
    return call('ZRANGEBYSCORE', p .. index, '-inf', now, 'LIMIT', 0, number(req.limit, 1, 1024, 256))
end

function handlers.rescue_expired_leases()
    local rows, victims, out = expired('leases'), {}, {}
    for _, key in ipairs(rows) do
        local j = get('jobs', key)
        if j.status == 'running' and j.locked_until <= now then
            plan_failure(j, now)
            victims[key] = {job=j, attempt=current(j)}
        end
    end
    if #rows > 0 then begin_write() end
    for _, key in ipairs(rows) do
        local v = victims[key]
        if v then
            if v.attempt.execution_deadline == v.job.locked_until then
                fail(v.job, v.attempt, 'execution_timeout', 'execution timed out', now, true)
            else
                fail(v.job, v.attempt, 'lease_expired', 'worker lease expired', now, true)
            end
            out[#out + 1] = key
        else
            -- A stale secondary entry is not evidence of ownership loss.
            local j = get('jobs', key)
            if j.status == 'running' then call('ZADD', p .. 'leases', j.locked_until, key)
            else call('ZREM', p .. 'leases', key) end
        end
    end
    return out, true
end

function handlers.retry_dead_job()
    local j = get('jobs', req.job_id)
    check(j.status == 'dead' and (not j.expires_at or j.expires_at > now), 'invalid_state_transition')
    if req.expected_fencing_token ~= nil then
        check(not j.run_id and token(req.expected_fencing_token) == j.fencing_token, 'invalid_state_transition')
    end
    if j.run_id then
        local r = get('runs', j.run_id)
        check(r.control_status ~= 'cancelled' and r.terminal_generation ~= max_token, 'invalid_state_transition')
    end
    if j.dedup_key then
        check(call('HEXISTS', qkey(j.queue) .. ':dedup', j.dedup_key) == 0, 'already_exists')
    end
    begin_write()
    index_dead(j, false)
    j.attempts, j.run_at, j.finished_at, j.phase = 0, now, nil, nil
    j.last_error_code, j.last_error_message = nil, nil
    return transition(j, 'pending')
end

local function prepare_cancel(j)
    check(waiting(j.status) or j.status == 'running', 'invalid_state_transition')
    -- Unlike acquisition, revocation needs no new proof. At the ceiling the
    -- terminal state and cleared owner already invalidate the old Attempt.
    plan_settlement(j, 'cancelled')
    local next_token = j.fencing_token == max_token and max_token or increment(j.fencing_token)
    return {job=j, attempt=j.status == 'running' and current(j), next_token=next_token}
end

local function cancel(plan)
    local j = plan.job
    if plan.attempt then end_attempt(j, plan.attempt, 'lost') end
    j.finished_at, j.fencing_token = now, plan.next_token
    return transition(j, 'cancelled')
end

function handlers.cancel_job()
    local plan = prepare_cancel(get('jobs', req.job_id))
    begin_write()
    return cancel(plan)
end

local function bound_job()
    local q, key = text(req.queue), text(req.dedup_key)
    local jid = call('HGET', qkey(q) .. ':dedup', key)
    if not jid then return nil end
    local j = get('jobs', jid)
    check(j.queue == q and j.dedup_key == key and (waiting(j.status) or j.status == 'running'),
          'invalid_state_transition')
    return j
end

function handlers.get_job_by_dedup_key()
    return bound_job() or cjson.null
end

function handlers.cancel_by_dedup_key()
    local expected, proof = id(req.expected_job_id), token(req.expected_fencing_token)
    local j = bound_job()
    check(j, 'not_found')
    check(j.id == expected and j.fencing_token == proof, 'invalid_state_transition')
    local plan = prepare_cancel(j)
    begin_write()
    return cancel(plan)
end

function handlers.get_job() return get('jobs', req.job_id) end

function handlers.list_jobs()
    local queue, kind = optional(req.queue), optional(req.job_type)
    local run, state = optional(req.run_id), optional(req.status)
    if state then check(waiting(state) or counter[state]) end
    if run then
        return list('jobs', run_jobs(run), function(j)
            return (not queue or j.queue == queue) and (not kind or j.job_type == kind)
                and (not state or j.status == state)
        end)
    end
    return list('jobs', job_index(queue, kind, state))
end

function handlers.list_attempts()
    local j = get('jobs', req.job_id)
    local limit, before = page()
    local out = {}
    for _, row in ipairs(call('LRANGE', attempts(j.id), 0, -1)) do
        local a = decode(row)
        if not before or member(a.started_at, a.id) < before then out[#out + 1] = a end
    end
    table.sort(out, function(a,b)
        return a.started_at > b.started_at or (a.started_at == b.started_at and a.id > b.id)
    end)
    for i = #out, limit + 1, -1 do out[i] = nil end
    return out, true
end

function handlers.queue_stats()
    local out = {}
    for _, queue in ipairs(call('ZRANGE', p .. 'queues', 0, -1)) do
        local stats = {queue=queue, pending=0, retry_wait=0, running=0, completed=0, dead=0, cancelled=0}
        local fields = call('HGETALL', qkey(queue) .. ':counts')
        for i = 1, #fields, 2 do stats[fields[i]] = tonumber(fields[i + 1]) end
        out[#out + 1] = stats
    end
    return out, true
end

-- A Run is bounded by the atomic submission size. Clone and cancellation
-- preflight every member; no cross-Run reuse of an active Job.
local function members(rid)
    return call('ZRANGE', run_jobs(rid), 0, -1)
end

local function new_run(key, kind, queue, concurrency, metadata)
    check(call('HEXISTS', p .. 'runs', id(key)) == 0, 'already_exists')
    return {id=key, task_type=text(kind), queue=text(queue, 'default'),
            status='pending', control_status='active', metadata_json=optional(metadata),
            run_concurrency=number(concurrency, 1, max_int, 1), running_items=0,
            total_items=0, completed_items=0, failed_items=0, cancelled_items=0, created_at=now}
end

local function commit_run(run, items, clone)
    local jobs = {}
    for i, item in ipairs(array(items, 1, 1024)) do
        object(item)
        if not clone then check(item.submission_id == nil and item.run_id == nil) end
        local budget = clone and item.max_attempts or req.max_attempts
        jobs[i] = prepare_job(item, run.id .. '_j_' .. string.format('%04d', i), run, budget)
        jobs[i].submission_id = nil
    end
    preflight(jobs, clone)
    begin_write()
    run.total_items = #jobs
    save_run(run)
    for _, j in ipairs(jobs) do insert(j) end
    head(run, true)
    return run
end

function handlers.submit_run()
    local run = new_run(req.id, req.task_type, req.queue, req.run_concurrency, req.metadata_json)
    if req.on_finish ~= nil then
        run.on_finish, run.terminal_generation = target_fields(req.on_finish, true), '0'
    end
    return commit_run(run, req.items, false)
end

local function clone(failed)
    local old = get('runs', req.source_run_id)
    local run = new_run(req.id, old.task_type, old.queue, old.run_concurrency, old.metadata_json)
    run.parent_run_id, run.rerun_reason = old.id, optional(req.reason)
    run.rerun_kind = failed and 'failed' or 'clone'
    local inputs = {}
    for _, entry in ipairs(members(old.id)) do
        local j = get('jobs', row_id(entry))
        if not failed or j.status == 'dead' then inputs[#inputs + 1] = j end
    end
    return commit_run(run, inputs, true)
end

function handlers.clone_run() return clone(false) end
function handlers.rerun_failed() return clone(true) end

function handlers.get_run() return get('runs', req.run_id) end

function handlers.list_runs()
    local state = optional(req.status)
    if state then
        check(state == 'pending' or state == 'running' or state == 'completed'
              or state == 'partial_failed' or state == 'failed' or state == 'cancelled')
    end
    return list('runs', p .. 'runs:' .. (state or 'all'))
end

local function mutable_run()
    local run = get('runs', req.run_id)
    check(run.status == 'pending' or run.status == 'running', 'invalid_state_transition')
    return run
end

local function control(expected, target)
    local run = mutable_run()
    check(run.control_status == expected, 'invalid_state_transition')
    begin_write()
    head(run, false)
    run.control_status = target
    save_run(run, run.status)
    head(run, true)
    return run
end

function handlers.pause_run() return control('active', 'paused') end
function handlers.resume_run() return control('paused', 'active') end

function handlers.cancel_run()
    local run, plans = mutable_run(), {}
    for _, entry in ipairs(members(run.id)) do
        local j = get('jobs', row_id(entry))
        if waiting(j.status) or j.status == 'running' then
            plans[#plans + 1] = prepare_cancel(j)
        end
    end
    check(#plans > 0 and #plans + run.completed_items + run.failed_items + run.cancelled_items == run.total_items,
          'invalid_state_transition')
    begin_write()
    for _, plan in ipairs(plans) do cancel(plan) end
    return get('runs', run.id)
end

function handlers.cache_get()
    local key = p .. 'cache:' .. text(req.key)
    -- Redis may return the value for the last millisecond (PTTL == 0).
    -- Do not extend the contract by a tick or mutate the read-only path.
    local expiry = call('PEXPIRETIME', key)
    if expiry == -2 or (expiry >= 0 and expiry <= now) then return cjson.null end
    return call('GET', key) or cjson.null
end

function handlers.cache_set()
    local key, value, expiry = p .. 'cache:' .. text(req.key), text(req.value_json), instant(req.expires_at)
    begin_write()
    if not expiry then call('SET', key, value)
    elseif expiry <= now then call('DEL', key)
    else call('SET', key, value, 'PXAT', expiry) end
    return true
end

-- Keep generation separately from the expiring authority to reject ABA
-- even when an instance reuses its holder_id after a disconnect.
local function guard(name)
    local value = call('GET', p .. 'leader:' .. name)
    local g = value and decode(value)
    if g and g.expires_at > now then return g end
end

local function matches(name, holder, generation)
    local g = guard(name)
    return g and g.holder_id == holder and g.generation == generation
end

local function grant(name, holder, generation, expiry)
    local g = {lock_name=name, holder_id=holder, generation=generation, expires_at=expiry}
    call('SET', p .. 'leader:' .. name, encode(g), 'PXAT', expiry)
    return g
end

function handlers.try_acquire()
    local name, holder = text(req.lock_name), text(req.holder_id)
    local expiry = now + number(req.ttl_ms, 1, max_time - now)
    if guard(name) then return cjson.null end
    local generation = increment(call('HGET', p .. 'generations', name) or '0')
    begin_write()
    call('HSET', p .. 'generations', name, generation)
    return grant(name, holder, generation, expiry)
end

function handlers.renew()
    local name, holder, generation = text(req.lock_name), text(req.holder_id), token(req.generation)
    local expiry = now + number(req.ttl_ms, 1, max_time - now)
    if not matches(name, holder, generation) then return cjson.null end
    begin_write()
    return grant(name, holder, generation, expiry)
end

function handlers.release()
    local name, holder, generation = text(req.lock_name), text(req.holder_id), token(req.generation)
    if not matches(name, holder, generation) then return false end
    begin_write()
    call('DEL', p .. 'leader:' .. name)
    return true
end

-- schedule_ids includes retired definitions for history GC. Only active
-- definitions are visible to the ordinary inventory. Due discovery never
-- reads either inventory, even when all schedules are in the future.
local function index_schedule(s)
    if s.deleted then
        call('ZREM', p .. 'schedule_ids:active', s.id)
    else
        call('ZADD', p .. 'schedule_ids:active', 0, s.id)
        if s.enabled and not s.paused and s.next_run_at then
            call('ZADD', p .. 'schedules:due', 0, member(s.next_run_at, s.id))
        end
    end
end

local function save_schedule(s)
    local old = fetch('schedules', s.id)
    if old and old.next_run_at then
        call('ZREM', p .. 'schedules:due', member(old.next_run_at, s.id))
    end
    if not old then call('ZADD', p .. 'schedule_ids', 0, s.id) end
    s.updated_at = now
    put('schedules', s)
    index_schedule(s)
end

local function bump_revision(s)
    check(s.revision < max_int, 'invalid_state_transition')
    s.revision = s.revision + 1
end

-- Canonicalize under the same write as registration, not in an SDK
-- read-before-write. Never load the alias map on an ordinary Job claim.
local zone_names
local function schedule_zone(value)
    if value == 'UTC' then return value end
    if type(value) ~= 'string' or value:find('[^%w_+%./%-]') then return nil end
    if not zone_names then
        -- Generated by build-timezones.py from timezone-names.json.
        zone_names = decode([=[{"africa/abidjan":"Africa/Abidjan","africa/accra":"Africa/Abidjan","africa/addis_ababa":"Africa/Nairobi","africa/algiers":"Africa/Algiers","africa/asmara":"Africa/Nairobi","africa/asmera":"Africa/Nairobi","africa/bamako":"Africa/Abidjan","africa/bangui":"Africa/Lagos","africa/banjul":"Africa/Abidjan","africa/bissau":"Africa/Bissau","africa/blantyre":"Africa/Maputo","africa/brazzaville":"Africa/Lagos","africa/bujumbura":"Africa/Maputo","africa/cairo":"Africa/Cairo","africa/casablanca":"Africa/Casablanca","africa/ceuta":"Africa/Ceuta","africa/conakry":"Africa/Abidjan","africa/dakar":"Africa/Abidjan","africa/dar_es_salaam":"Africa/Nairobi","africa/djibouti":"Africa/Nairobi","africa/douala":"Africa/Lagos","africa/el_aaiun":"Africa/El_Aaiun","africa/freetown":"Africa/Abidjan","africa/gaborone":"Africa/Maputo","africa/harare":"Africa/Maputo","africa/johannesburg":"Africa/Johannesburg","africa/juba":"Africa/Juba","africa/kampala":"Africa/Nairobi","africa/khartoum":"Africa/Khartoum","africa/kigali":"Africa/Maputo","africa/kinshasa":"Africa/Lagos","africa/lagos":"Africa/Lagos","africa/libreville":"Africa/Lagos","africa/lome":"Africa/Abidjan","africa/luanda":"Africa/Lagos","africa/lubumbashi":"Africa/Maputo","africa/lusaka":"Africa/Maputo","africa/malabo":"Africa/Lagos","africa/maputo":"Africa/Maputo","africa/maseru":"Africa/Johannesburg","africa/mbabane":"Africa/Johannesburg","africa/mogadishu":"Africa/Nairobi","africa/monrovia":"Africa/Monrovia","africa/nairobi":"Africa/Nairobi","africa/ndjamena":"Africa/Ndjamena","africa/niamey":"Africa/Lagos","africa/nouakchott":"Africa/Abidjan","africa/ouagadougou":"Africa/Abidjan","africa/porto-novo":"Africa/Lagos","africa/sao_tome":"Africa/Sao_Tome","africa/timbuktu":"Africa/Abidjan","africa/tripoli":"Africa/Tripoli","africa/tunis":"Africa/Tunis","africa/windhoek":"Africa/Windhoek","america/adak":"America/Adak","america/anchorage":"America/Anchorage","america/anguilla":"America/Puerto_Rico","america/antigua":"America/Puerto_Rico","america/araguaina":"America/Araguaina","america/argentina/buenos_aires":"America/Argentina/Buenos_Aires","america/argentina/catamarca":"America/Argentina/Catamarca","america/argentina/comodrivadavia":"America/Argentina/Catamarca","america/argentina/cordoba":"America/Argentina/Cordoba","america/argentina/jujuy":"America/Argentina/Jujuy","america/argentina/la_rioja":"America/Argentina/La_Rioja","america/argentina/mendoza":"America/Argentina/Mendoza","america/argentina/rio_gallegos":"America/Argentina/Rio_Gallegos","america/argentina/salta":"America/Argentina/Salta","america/argentina/san_juan":"America/Argentina/San_Juan","america/argentina/san_luis":"America/Argentina/San_Luis","america/argentina/tucuman":"America/Argentina/Tucuman","america/argentina/ushuaia":"America/Argentina/Ushuaia","america/aruba":"America/Puerto_Rico","america/asuncion":"America/Asuncion","america/atikokan":"America/Panama","america/atka":"America/Adak","america/bahia":"America/Bahia","america/bahia_banderas":"America/Bahia_Banderas","america/barbados":"America/Barbados","america/belem":"America/Belem","america/belize":"America/Belize","america/blanc-sablon":"America/Puerto_Rico","america/boa_vista":"America/Boa_Vista","america/bogota":"America/Bogota","america/boise":"America/Boise","america/buenos_aires":"America/Argentina/Buenos_Aires","america/cambridge_bay":"America/Cambridge_Bay","america/campo_grande":"America/Campo_Grande","america/cancun":"America/Cancun","america/caracas":"America/Caracas","america/catamarca":"America/Argentina/Catamarca","america/cayenne":"America/Cayenne","america/cayman":"America/Panama","america/chicago":"America/Chicago","america/chihuahua":"America/Chihuahua","america/ciudad_juarez":"America/Ciudad_Juarez","america/coral_harbour":"America/Panama","america/cordoba":"America/Argentina/Cordoba","america/costa_rica":"America/Costa_Rica","america/coyhaique":"America/Coyhaique","america/creston":"America/Phoenix","america/cuiaba":"America/Cuiaba","america/curacao":"America/Puerto_Rico","america/danmarkshavn":"America/Danmarkshavn","america/dawson":"America/Dawson","america/dawson_creek":"America/Dawson_Creek","america/denver":"America/Denver","america/detroit":"America/Detroit","america/dominica":"America/Puerto_Rico","america/edmonton":"America/Edmonton","america/eirunepe":"America/Eirunepe","america/el_salvador":"America/El_Salvador","america/ensenada":"America/Tijuana","america/fort_nelson":"America/Fort_Nelson","america/fort_wayne":"America/Indiana/Indianapolis","america/fortaleza":"America/Fortaleza","america/glace_bay":"America/Glace_Bay","america/godthab":"America/Nuuk","america/goose_bay":"America/Goose_Bay","america/grand_turk":"America/Grand_Turk","america/grenada":"America/Puerto_Rico","america/guadeloupe":"America/Puerto_Rico","america/guatemala":"America/Guatemala","america/guayaquil":"America/Guayaquil","america/guyana":"America/Guyana","america/halifax":"America/Halifax","america/havana":"America/Havana","america/hermosillo":"America/Hermosillo","america/indiana/indianapolis":"America/Indiana/Indianapolis","america/indiana/knox":"America/Indiana/Knox","america/indiana/marengo":"America/Indiana/Marengo","america/indiana/petersburg":"America/Indiana/Petersburg","america/indiana/tell_city":"America/Indiana/Tell_City","america/indiana/vevay":"America/Indiana/Vevay","america/indiana/vincennes":"America/Indiana/Vincennes","america/indiana/winamac":"America/Indiana/Winamac","america/indianapolis":"America/Indiana/Indianapolis","america/inuvik":"America/Inuvik","america/iqaluit":"America/Iqaluit","america/jamaica":"America/Jamaica","america/jujuy":"America/Argentina/Jujuy","america/juneau":"America/Juneau","america/kentucky/louisville":"America/Kentucky/Louisville","america/kentucky/monticello":"America/Kentucky/Monticello","america/knox_in":"America/Indiana/Knox","america/kralendijk":"America/Puerto_Rico","america/la_paz":"America/La_Paz","america/lima":"America/Lima","america/los_angeles":"America/Los_Angeles","america/louisville":"America/Kentucky/Louisville","america/lower_princes":"America/Puerto_Rico","america/maceio":"America/Maceio","america/managua":"America/Managua","america/manaus":"America/Manaus","america/marigot":"America/Puerto_Rico","america/martinique":"America/Martinique","america/matamoros":"America/Matamoros","america/mazatlan":"America/Mazatlan","america/mendoza":"America/Argentina/Mendoza","america/menominee":"America/Menominee","america/merida":"America/Merida","america/metlakatla":"America/Metlakatla","america/mexico_city":"America/Mexico_City","america/miquelon":"America/Miquelon","america/moncton":"America/Moncton","america/monterrey":"America/Monterrey","america/montevideo":"America/Montevideo","america/montreal":"America/Toronto","america/montserrat":"America/Puerto_Rico","america/nassau":"America/Toronto","america/new_york":"America/New_York","america/nipigon":"America/Toronto","america/nome":"America/Nome","america/noronha":"America/Noronha","america/north_dakota/beulah":"America/North_Dakota/Beulah","america/north_dakota/center":"America/North_Dakota/Center","america/north_dakota/new_salem":"America/North_Dakota/New_Salem","america/nuuk":"America/Nuuk","america/ojinaga":"America/Ojinaga","america/panama":"America/Panama","america/pangnirtung":"America/Iqaluit","america/paramaribo":"America/Paramaribo","america/phoenix":"America/Phoenix","america/port-au-prince":"America/Port-au-Prince","america/port_of_spain":"America/Puerto_Rico","america/porto_acre":"America/Rio_Branco","america/porto_velho":"America/Porto_Velho","america/puerto_rico":"America/Puerto_Rico","america/punta_arenas":"America/Punta_Arenas","america/rainy_river":"America/Winnipeg","america/rankin_inlet":"America/Rankin_Inlet","america/recife":"America/Recife","america/regina":"America/Regina","america/resolute":"America/Resolute","america/rio_branco":"America/Rio_Branco","america/rosario":"America/Argentina/Cordoba","america/santa_isabel":"America/Tijuana","america/santarem":"America/Santarem","america/santiago":"America/Santiago","america/santo_domingo":"America/Santo_Domingo","america/sao_paulo":"America/Sao_Paulo","america/scoresbysund":"America/Scoresbysund","america/shiprock":"America/Denver","america/sitka":"America/Sitka","america/st_barthelemy":"America/Puerto_Rico","america/st_johns":"America/St_Johns","america/st_kitts":"America/Puerto_Rico","america/st_lucia":"America/Puerto_Rico","america/st_thomas":"America/Puerto_Rico","america/st_vincent":"America/Puerto_Rico","america/swift_current":"America/Swift_Current","america/tegucigalpa":"America/Tegucigalpa","america/thule":"America/Thule","america/thunder_bay":"America/Toronto","america/tijuana":"America/Tijuana","america/toronto":"America/Toronto","america/tortola":"America/Puerto_Rico","america/vancouver":"America/Vancouver","america/virgin":"America/Puerto_Rico","america/whitehorse":"America/Whitehorse","america/winnipeg":"America/Winnipeg","america/yakutat":"America/Yakutat","america/yellowknife":"America/Edmonton","antarctica/casey":"Antarctica/Casey","antarctica/davis":"Antarctica/Davis","antarctica/dumontdurville":"Pacific/Port_Moresby","antarctica/macquarie":"Antarctica/Macquarie","antarctica/mawson":"Antarctica/Mawson","antarctica/mcmurdo":"Pacific/Auckland","antarctica/palmer":"Antarctica/Palmer","antarctica/rothera":"Antarctica/Rothera","antarctica/south_pole":"Pacific/Auckland","antarctica/syowa":"Asia/Riyadh","antarctica/troll":"Antarctica/Troll","antarctica/vostok":"Antarctica/Vostok","arctic/longyearbyen":"Europe/Berlin","asia/aden":"Asia/Riyadh","asia/almaty":"Asia/Almaty","asia/amman":"Asia/Amman","asia/anadyr":"Asia/Anadyr","asia/aqtau":"Asia/Aqtau","asia/aqtobe":"Asia/Aqtobe","asia/ashgabat":"Asia/Ashgabat","asia/ashkhabad":"Asia/Ashgabat","asia/atyrau":"Asia/Atyrau","asia/baghdad":"Asia/Baghdad","asia/bahrain":"Asia/Qatar","asia/baku":"Asia/Baku","asia/bangkok":"Asia/Bangkok","asia/barnaul":"Asia/Barnaul","asia/beirut":"Asia/Beirut","asia/bishkek":"Asia/Bishkek","asia/brunei":"Asia/Kuching","asia/calcutta":"Asia/Kolkata","asia/chita":"Asia/Chita","asia/choibalsan":"Asia/Ulaanbaatar","asia/chongqing":"Asia/Shanghai","asia/chungking":"Asia/Shanghai","asia/colombo":"Asia/Colombo","asia/dacca":"Asia/Dhaka","asia/damascus":"Asia/Damascus","asia/dhaka":"Asia/Dhaka","asia/dili":"Asia/Dili","asia/dubai":"Asia/Dubai","asia/dushanbe":"Asia/Dushanbe","asia/famagusta":"Asia/Famagusta","asia/gaza":"Asia/Gaza","asia/harbin":"Asia/Shanghai","asia/hebron":"Asia/Hebron","asia/ho_chi_minh":"Asia/Ho_Chi_Minh","asia/hong_kong":"Asia/Hong_Kong","asia/hovd":"Asia/Hovd","asia/irkutsk":"Asia/Irkutsk","asia/istanbul":"Europe/Istanbul","asia/jakarta":"Asia/Jakarta","asia/jayapura":"Asia/Jayapura","asia/jerusalem":"Asia/Jerusalem","asia/kabul":"Asia/Kabul","asia/kamchatka":"Asia/Kamchatka","asia/karachi":"Asia/Karachi","asia/kashgar":"Asia/Urumqi","asia/kathmandu":"Asia/Kathmandu","asia/katmandu":"Asia/Kathmandu","asia/khandyga":"Asia/Khandyga","asia/kolkata":"Asia/Kolkata","asia/krasnoyarsk":"Asia/Krasnoyarsk","asia/kuala_lumpur":"Asia/Singapore","asia/kuching":"Asia/Kuching","asia/kuwait":"Asia/Riyadh","asia/macao":"Asia/Macau","asia/macau":"Asia/Macau","asia/magadan":"Asia/Magadan","asia/makassar":"Asia/Makassar","asia/manila":"Asia/Manila","asia/muscat":"Asia/Dubai","asia/nicosia":"Asia/Nicosia","asia/novokuznetsk":"Asia/Novokuznetsk","asia/novosibirsk":"Asia/Novosibirsk","asia/omsk":"Asia/Omsk","asia/oral":"Asia/Oral","asia/phnom_penh":"Asia/Bangkok","asia/pontianak":"Asia/Pontianak","asia/pyongyang":"Asia/Pyongyang","asia/qatar":"Asia/Qatar","asia/qostanay":"Asia/Qostanay","asia/qyzylorda":"Asia/Qyzylorda","asia/rangoon":"Asia/Yangon","asia/riyadh":"Asia/Riyadh","asia/saigon":"Asia/Ho_Chi_Minh","asia/sakhalin":"Asia/Sakhalin","asia/samarkand":"Asia/Samarkand","asia/seoul":"Asia/Seoul","asia/shanghai":"Asia/Shanghai","asia/singapore":"Asia/Singapore","asia/srednekolymsk":"Asia/Srednekolymsk","asia/taipei":"Asia/Taipei","asia/tashkent":"Asia/Tashkent","asia/tbilisi":"Asia/Tbilisi","asia/tehran":"Asia/Tehran","asia/tel_aviv":"Asia/Jerusalem","asia/thimbu":"Asia/Thimphu","asia/thimphu":"Asia/Thimphu","asia/tokyo":"Asia/Tokyo","asia/tomsk":"Asia/Tomsk","asia/ujung_pandang":"Asia/Makassar","asia/ulaanbaatar":"Asia/Ulaanbaatar","asia/ulan_bator":"Asia/Ulaanbaatar","asia/urumqi":"Asia/Urumqi","asia/ust-nera":"Asia/Ust-Nera","asia/vientiane":"Asia/Bangkok","asia/vladivostok":"Asia/Vladivostok","asia/yakutsk":"Asia/Yakutsk","asia/yangon":"Asia/Yangon","asia/yekaterinburg":"Asia/Yekaterinburg","asia/yerevan":"Asia/Yerevan","atlantic/azores":"Atlantic/Azores","atlantic/bermuda":"Atlantic/Bermuda","atlantic/canary":"Atlantic/Canary","atlantic/cape_verde":"Atlantic/Cape_Verde","atlantic/faeroe":"Atlantic/Faroe","atlantic/faroe":"Atlantic/Faroe","atlantic/jan_mayen":"Europe/Berlin","atlantic/madeira":"Atlantic/Madeira","atlantic/reykjavik":"Africa/Abidjan","atlantic/south_georgia":"Atlantic/South_Georgia","atlantic/st_helena":"Africa/Abidjan","atlantic/stanley":"Atlantic/Stanley","australia/act":"Australia/Sydney","australia/adelaide":"Australia/Adelaide","australia/brisbane":"Australia/Brisbane","australia/broken_hill":"Australia/Broken_Hill","australia/canberra":"Australia/Sydney","australia/currie":"Australia/Hobart","australia/darwin":"Australia/Darwin","australia/eucla":"Australia/Eucla","australia/hobart":"Australia/Hobart","australia/lhi":"Australia/Lord_Howe","australia/lindeman":"Australia/Lindeman","australia/lord_howe":"Australia/Lord_Howe","australia/melbourne":"Australia/Melbourne","australia/north":"Australia/Darwin","australia/nsw":"Australia/Sydney","australia/perth":"Australia/Perth","australia/queensland":"Australia/Brisbane","australia/south":"Australia/Adelaide","australia/sydney":"Australia/Sydney","australia/tasmania":"Australia/Hobart","australia/victoria":"Australia/Melbourne","australia/west":"Australia/Perth","australia/yancowinna":"Australia/Broken_Hill","brazil/acre":"America/Rio_Branco","brazil/denoronha":"America/Noronha","brazil/east":"America/Sao_Paulo","brazil/west":"America/Manaus","canada/atlantic":"America/Halifax","canada/central":"America/Winnipeg","canada/eastern":"America/Toronto","canada/mountain":"America/Edmonton","canada/newfoundland":"America/St_Johns","canada/pacific":"America/Vancouver","canada/saskatchewan":"America/Regina","canada/yukon":"America/Whitehorse","chile/continental":"America/Santiago","chile/easterisland":"Pacific/Easter","etc/gmt":"UTC","etc/gmt+0":"UTC","etc/gmt+1":"Etc/GMT+1","etc/gmt+10":"Etc/GMT+10","etc/gmt+11":"Etc/GMT+11","etc/gmt+12":"Etc/GMT+12","etc/gmt+2":"Etc/GMT+2","etc/gmt+3":"Etc/GMT+3","etc/gmt+4":"Etc/GMT+4","etc/gmt+5":"Etc/GMT+5","etc/gmt+6":"Etc/GMT+6","etc/gmt+7":"Etc/GMT+7","etc/gmt+8":"Etc/GMT+8","etc/gmt+9":"Etc/GMT+9","etc/gmt-0":"UTC","etc/gmt-1":"Etc/GMT-1","etc/gmt-10":"Etc/GMT-10","etc/gmt-11":"Etc/GMT-11","etc/gmt-12":"Etc/GMT-12","etc/gmt-13":"Etc/GMT-13","etc/gmt-14":"Etc/GMT-14","etc/gmt-2":"Etc/GMT-2","etc/gmt-3":"Etc/GMT-3","etc/gmt-4":"Etc/GMT-4","etc/gmt-5":"Etc/GMT-5","etc/gmt-6":"Etc/GMT-6","etc/gmt-7":"Etc/GMT-7","etc/gmt-8":"Etc/GMT-8","etc/gmt-9":"Etc/GMT-9","etc/gmt0":"UTC","etc/greenwich":"UTC","etc/uct":"UTC","etc/universal":"UTC","etc/utc":"UTC","etc/zulu":"UTC","europe/amsterdam":"Europe/Brussels","europe/andorra":"Europe/Andorra","europe/astrakhan":"Europe/Astrakhan","europe/athens":"Europe/Athens","europe/belfast":"Europe/London","europe/belgrade":"Europe/Belgrade","europe/berlin":"Europe/Berlin","europe/bratislava":"Europe/Prague","europe/brussels":"Europe/Brussels","europe/bucharest":"Europe/Bucharest","europe/budapest":"Europe/Budapest","europe/busingen":"Europe/Zurich","europe/chisinau":"Europe/Chisinau","europe/copenhagen":"Europe/Berlin","europe/dublin":"Europe/Dublin","europe/gibraltar":"Europe/Gibraltar","europe/guernsey":"Europe/London","europe/helsinki":"Europe/Helsinki","europe/isle_of_man":"Europe/London","europe/istanbul":"Europe/Istanbul","europe/jersey":"Europe/London","europe/kaliningrad":"Europe/Kaliningrad","europe/kiev":"Europe/Kyiv","europe/kirov":"Europe/Kirov","europe/kyiv":"Europe/Kyiv","europe/lisbon":"Europe/Lisbon","europe/ljubljana":"Europe/Belgrade","europe/london":"Europe/London","europe/luxembourg":"Europe/Brussels","europe/madrid":"Europe/Madrid","europe/malta":"Europe/Malta","europe/mariehamn":"Europe/Helsinki","europe/minsk":"Europe/Minsk","europe/monaco":"Europe/Paris","europe/moscow":"Europe/Moscow","europe/nicosia":"Asia/Nicosia","europe/oslo":"Europe/Berlin","europe/paris":"Europe/Paris","europe/podgorica":"Europe/Belgrade","europe/prague":"Europe/Prague","europe/riga":"Europe/Riga","europe/rome":"Europe/Rome","europe/samara":"Europe/Samara","europe/san_marino":"Europe/Rome","europe/sarajevo":"Europe/Belgrade","europe/saratov":"Europe/Saratov","europe/simferopol":"Europe/Simferopol","europe/skopje":"Europe/Belgrade","europe/sofia":"Europe/Sofia","europe/stockholm":"Europe/Berlin","europe/tallinn":"Europe/Tallinn","europe/tirane":"Europe/Tirane","europe/tiraspol":"Europe/Chisinau","europe/ulyanovsk":"Europe/Ulyanovsk","europe/uzhgorod":"Europe/Kyiv","europe/vaduz":"Europe/Zurich","europe/vatican":"Europe/Rome","europe/vienna":"Europe/Vienna","europe/vilnius":"Europe/Vilnius","europe/volgograd":"Europe/Volgograd","europe/warsaw":"Europe/Warsaw","europe/zagreb":"Europe/Belgrade","europe/zaporozhye":"Europe/Kyiv","europe/zurich":"Europe/Zurich","gmt":"UTC","indian/antananarivo":"Africa/Nairobi","indian/chagos":"Indian/Chagos","indian/christmas":"Asia/Bangkok","indian/cocos":"Asia/Yangon","indian/comoro":"Africa/Nairobi","indian/kerguelen":"Indian/Maldives","indian/mahe":"Asia/Dubai","indian/maldives":"Indian/Maldives","indian/mauritius":"Indian/Mauritius","indian/mayotte":"Africa/Nairobi","indian/reunion":"Asia/Dubai","mexico/bajanorte":"America/Tijuana","mexico/bajasur":"America/Mazatlan","mexico/general":"America/Mexico_City","pacific/apia":"Pacific/Apia","pacific/auckland":"Pacific/Auckland","pacific/bougainville":"Pacific/Bougainville","pacific/chatham":"Pacific/Chatham","pacific/chuuk":"Pacific/Port_Moresby","pacific/easter":"Pacific/Easter","pacific/efate":"Pacific/Efate","pacific/enderbury":"Pacific/Kanton","pacific/fakaofo":"Pacific/Fakaofo","pacific/fiji":"Pacific/Fiji","pacific/funafuti":"Pacific/Tarawa","pacific/galapagos":"Pacific/Galapagos","pacific/gambier":"Pacific/Gambier","pacific/guadalcanal":"Pacific/Guadalcanal","pacific/guam":"Pacific/Guam","pacific/honolulu":"Pacific/Honolulu","pacific/johnston":"Pacific/Honolulu","pacific/kanton":"Pacific/Kanton","pacific/kiritimati":"Pacific/Kiritimati","pacific/kosrae":"Pacific/Kosrae","pacific/kwajalein":"Pacific/Kwajalein","pacific/majuro":"Pacific/Tarawa","pacific/marquesas":"Pacific/Marquesas","pacific/midway":"Pacific/Pago_Pago","pacific/nauru":"Pacific/Nauru","pacific/niue":"Pacific/Niue","pacific/norfolk":"Pacific/Norfolk","pacific/noumea":"Pacific/Noumea","pacific/pago_pago":"Pacific/Pago_Pago","pacific/palau":"Pacific/Palau","pacific/pitcairn":"Pacific/Pitcairn","pacific/pohnpei":"Pacific/Guadalcanal","pacific/ponape":"Pacific/Guadalcanal","pacific/port_moresby":"Pacific/Port_Moresby","pacific/rarotonga":"Pacific/Rarotonga","pacific/saipan":"Pacific/Guam","pacific/samoa":"Pacific/Pago_Pago","pacific/tahiti":"Pacific/Tahiti","pacific/tarawa":"Pacific/Tarawa","pacific/tongatapu":"Pacific/Tongatapu","pacific/truk":"Pacific/Port_Moresby","pacific/wake":"Pacific/Tarawa","pacific/wallis":"Pacific/Tarawa","pacific/yap":"Pacific/Port_Moresby","us/alaska":"America/Anchorage","us/aleutian":"America/Adak","us/arizona":"America/Phoenix","us/central":"America/Chicago","us/east-indiana":"America/Indiana/Indianapolis","us/eastern":"America/New_York","us/hawaii":"Pacific/Honolulu","us/indiana-starke":"America/Indiana/Knox","us/michigan":"America/Detroit","us/mountain":"America/Denver","us/pacific":"America/Los_Angeles","us/samoa":"Pacific/Pago_Pago","utc":"UTC"}]=])
    end
    return zone_names[string.lower(value)]
end

-- Mirror the numeric profile at the write boundary and when spending a
-- stored occurrence. Calendar arithmetic remains outside Redis.
local function portable_cron(expr)
    if type(expr) ~= 'string' or #expr > 4096 or expr:find('[^0-9 */,%-]') then return false end
    local fields, widths = {}, {60, 60, 24, 31, 12, 7}
    for field in expr:gmatch('[^ ]+') do
        if #fields == 6 then return false end
        fields[#fields + 1] = field
    end
    if #fields ~= 5 and #fields ~= 6 then return false end
    for i, field in ipairs(fields) do
        local pos = i + 6 - #fields
        local lo = (pos == 4 or pos == 5) and 1 or 0
        for part in (field .. ','):gmatch('([^,]*),') do
            local base, stride = part:match('^([^/]+)/(%d+)$')
            local step = tonumber(stride)
            if step and (step < 1 or step > widths[pos]) then return false end
            base = base or part
            if base == '*' then
                if part ~= field or (step == 1 and (pos == 4 or pos == 6)) then return false end
            else
                local a, b = base:match('^(%d+)%-(%d+)$')
                if not step and base:match('^%d+$') then a, b = base, base end
                if not a then return false end
                a, b = tonumber(a), tonumber(b)
                if a < lo or a > b or b >= lo + widths[pos] then return false end
            end
        end
    end
    return true
end

local function require_calendar(s)
    check(schedule_zone(s.timezone) and (not s.cron_expr or portable_cron(s.cron_expr)),
          'invalid_state_transition')
end

local function write_schedule(enqueue)
    local key = text(req.id)
    local kind = enqueue and 'enqueue' or 'callback'
    local def = {id=key, name=text(req.name, key), description=optional(req.description),
                 cron_expr=optional(req.cron_expr), timezone=text(req.timezone, 'UTC'),
                 mode=text(req.mode, 'cas'), allow_concurrent=req.allow_concurrent, target_kind=kind}
    def.timezone = schedule_zone(def.timezone)
    check(def.timezone)
    if def.allow_concurrent == nil then def.allow_concurrent = false end
    check(type(def.allow_concurrent) == 'boolean' and not (enqueue and def.allow_concurrent))
    check(def.mode == 'cas' or def.mode == 'leader')
    if def.cron_expr then
        check(req.interval_seconds == nil and portable_cron(def.cron_expr))
    else
        def.interval_seconds = number(req.interval_seconds, 1, max_int)
    end
    local initial = instant(req.initial_next_run_at)
    local s = fetch('schedules', key)
    if enqueue or req.expected_revision ~= nil or (s and s.retired_once) then
        check(req.expected_revision ~= nil, 'invalid_state_transition')
        check(number(req.expected_revision, 0, max_int) == (s and s.revision or 0), 'invalid_state_transition')
    end
    if enqueue then
        def.target = target_fields(req.target, false)
        check(initial)
        check(initial > now and (not s or not s.last_scheduled_for or initial > s.last_scheduled_for),
              'invalid_state_transition')
    else
        check(req.target == nil)
    end
    if s then
        check(s.target_kind == kind, 'invalid_state_transition')
        local changed = enqueue or s.deleted
        s.timezone = schedule_zone(s.timezone) or s.timezone
        for _, field in ipairs({'name','description','cron_expr','interval_seconds','timezone',
                                'mode','allow_concurrent'}) do
            if def[field] ~= s[field] then changed = true end
            s[field] = def[field]
        end
        if not changed then return s end
        if s.deleted then s.enabled, s.paused, s.deleted = true, false, false end
        bump_revision(s)
        s.target = def.target
    else
        s = def
        s.enabled, s.paused, s.revision, s.consecutive_failures = true, false, 1, 0
        s.retired_once, s.deleted = false, false
    end
    s.next_run_at = initial
    begin_write()
    save_schedule(s)
    return s
end

function handlers.upsert_schedule() return write_schedule(false) end
function handlers.declare_schedule() return write_schedule(true) end
function handlers.get_schedule() return get('schedules', req.schedule_id) end

function handlers.list_schedules()
    local out = {}
    for i, key in ipairs(call('ZRANGE', p .. 'schedule_ids:active', 0, -1)) do
        out[i] = get('schedules', key)
    end
    return out, true
end

function handlers.list_schedule_definitions()
    local rows
    if req.schedule_id then rows = {fetch('schedules', text(req.schedule_id))}
    else rows = handlers.list_schedules() end
    local out = {}
    for i, s in ipairs(rows) do
        local view = {id=s.id, kind=s.target_kind, deleted=s.deleted, revision=s.revision}
        if not s.deleted then
            view.schedule = {}
            for _, k in ipairs({'id','name','cron_expr','interval_seconds','timezone','mode',
                               'allow_concurrent','enabled','paused','running_run_id','next_run_at',
                               'last_run_at','last_status','last_duration_ms','consecutive_failures'}) do
                view.schedule[k] = s[k]
            end
            if s.target then view.queue, view.job_type = s.target.queue, s.target.job_type end
        end
        out[i] = view
    end
    return out, true
end

function handlers.list_due_schedules()
    local limit = number(req.limit, 1, 64, 64)
    local cutoff = number(req.cutoff, 0, max_time)
    check((req.after_ms == nil) == (req.after_id == nil))
    local after = req.after_ms and '(' .. member(instant(req.after_ms), text(req.after_id)) or '-'
    local high = math.min(cutoff, now)
    local upper = high == max_time and '+' or '(' .. member(high + 1, '')
    local out = {}
    for i, entry in ipairs(call('ZRANGEBYLEX', p .. 'schedules:due', after, upper, 'LIMIT', 0, limit)) do
        out[i] = get('schedules', row_id(entry))
    end
    return out, true
end

local function pause_schedule(value)
    local s = get('schedules', req.schedule_id)
    check(not s.deleted and s.target_kind == 'callback', 'invalid_state_transition')
    begin_write()
    s.paused = value
    save_schedule(s)
    return s
end

function handlers.pause_schedule() return pause_schedule(true) end
function handlers.resume_schedule() return pause_schedule(false) end

local function active(sid)
    return p .. 'schedule:active:' .. sid
end

local function observed_schedule()
    local s = get('schedules', req.schedule_id)
    local seen = number(req.expected_revision, 1, max_int)
    check(not s.deleted and s.revision == seen, 'invalid_state_transition')
    return s
end

function handlers.set_schedule_paused()
    local s = observed_schedule()
    check(s.target_kind == 'enqueue', 'invalid_state_transition')
    check(type(req.paused) == 'boolean')
    if s.paused == req.paused then return s end
    bump_revision(s)
    s.paused = req.paused
    begin_write()
    save_schedule(s)
    return s
end

function handlers.unregister_schedule()
    local s = observed_schedule()
    check(call('SCARD', active(s.id)) == 0, 'schedule_already_running')
    bump_revision(s)
    s.deleted, s.retired_once, s.enabled, s.paused = true, true, false, false
    s.target, s.next_run_at, s.running_run_id = nil, nil, nil
    begin_write()
    save_schedule(s)
    return s
end

local function history(sid)
    return p .. 'schedule:history:' .. sid
end

local function finished(sid)
    return p .. 'schedule:finished:' .. sid
end

local function reserve_tick(s, run)
    local scheduled, next_at = instant(req.scheduled_for), instant(req.next_run_at)
    local revision_seen = number(req.expected_revision, 1, max_int)
    check(scheduled and next_at)
    check(not s.paused and s.revision == revision_seen and s.next_run_at == scheduled
          and scheduled <= now and next_at > now, 'invalid_state_transition')
    local last = call('HGET', p .. 'last_tick', s.id)
    check(not last or scheduled > tonumber(last), 'invalid_state_transition')
    if s.mode == 'leader' then
        check(req.generation and matches('scheduler', run.instance_id, token(req.generation)), 'fencing_mismatch')
    end
    run.scheduled_for, s.next_run_at = scheduled, next_at
end

function handlers.claim_schedule_run()
    local s = get('schedules', req.schedule_id)
    require_calendar(s)
    local run = {id=id(req.run_id), schedule_id=s.id, instance_id=text(req.instance_id),
                 trigger_source=text(req.trigger_source), status='running',
                 locked_until=deadline(), started_at=now}
    check(s.enabled and not s.deleted and s.target_kind == 'callback', 'invalid_state_transition')
    if s.retired_once or req.expected_revision ~= nil then
        check(req.expected_revision == s.revision, 'invalid_state_transition')
    end
    if run.trigger_source == 'schedule' then
        reserve_tick(s, run)
    else
        check(run.trigger_source == 'manual' or run.trigger_source == 'event')
        check(req.scheduled_for == nil)
    end
    if not s.allow_concurrent then
        check(call('SCARD', active(s.id)) == 0, 'schedule_already_running')
        s.running_run_id = run.id
    end
    check(call('HEXISTS', p .. 'schedule_runs', run.id) == 0, 'already_exists')
    begin_write()
    if run.scheduled_for then call('HSET', p .. 'last_tick', s.id, run.scheduled_for) end
    call('SADD', active(s.id), run.id)
    call('ZADD', history(s.id), 0, member(now, run.id))
    call('ZADD', p .. 'schedule_leases', run.locked_until, run.id)
    put('schedule_runs', run)
    save_schedule(s)
    return run
end

local function live_execution()
    local run = get('schedule_runs', req.run_id)
    check(run.schedule_id == req.schedule_id and run.instance_id == req.instance_id
          and run.status == 'running' and run.locked_until > now, 'fencing_mismatch')
    return run
end

function handlers.heartbeat_schedule_run()
    local run = live_execution()
    run.locked_until = math.max(run.locked_until, deadline())
    begin_write()
    call('ZADD', p .. 'schedule_leases', run.locked_until, run.id)
    put('schedule_runs', run)
    return true
end

local function finish_schedule(run, state, summary, message, cap, schedule)
    local s = schedule or get('schedules', run.schedule_id)
    run.status, run.finished_at, run.locked_until = state, now, nil
    run.duration_ms = math.max(0, now - run.started_at)
    run.summary, run.error_message = summary, message
    if s.running_run_id == run.id then s.running_run_id = nil end
    s.last_run_at, s.last_duration_ms, s.last_status = now, run.duration_ms, state
    s.last_summary, s.last_error = summary, message
    if state == 'failed' then s.consecutive_failures = s.consecutive_failures + 1
    elseif state == 'completed' then s.consecutive_failures = 0 end
    save_schedule(s)
    put('schedule_runs', run)
    call('SREM', active(s.id), run.id)
    call('ZREM', p .. 'schedule_leases', run.id)
    -- Retention applies to completed executions only, never a live lease.
    local done = finished(s.id)
    call('ZADD', done, 0, member(run.started_at, run.id))
    local surplus = call('ZCARD', done) - cap
    if surplus > 0 then
        for _, entry in ipairs(call('ZRANGE', done, 0, surplus - 1)) do
            call('HDEL', p .. 'schedule_runs', row_id(entry))
            call('ZREM', done, entry)
            call('ZREM', history(s.id), entry)
        end
    end
    return run
end

local function delivery(r)
    return {id=r.id, schedule_id=r.schedule_id, revision=r.schedule_revision,
            trigger_source=r.trigger_source, scheduled_for=r.scheduled_for or cjson.null,
            started_at=r.started_at, outcome=r.delivery_outcome, job_id=r.job_id,
            job_status=job_status(r.job_id)}
end

function handlers.dispatch_schedule()
    local s = observed_schedule()
    require_calendar(s)
    check(s.enabled and s.target_kind == 'enqueue', 'invalid_state_transition')
    check(req.target == nil and req.payload_json == nil and req.job_type == nil and req.queue == nil)
    local cap = number(req.history_limit, 1, 1000, 100)
    local r = {instance_id=text(req.instance_id), schedule_id=s.id, schedule_revision=s.revision,
               trigger_source=text(req.trigger_source), started_at=now}
    if r.trigger_source == 'schedule' then
        check(not req.request_id)
        r.id = id(req.run_id)
        reserve_tick(s, r)
        s.last_scheduled_for = r.scheduled_for
    else
        check(r.trigger_source == 'manual' and not req.scheduled_for and not req.next_run_at and not req.run_id)
        local intent = text(req.request_id)
        check(#intent == 32 and not intent:find('[^0-9a-f]'))
        r.id = 'srun_' .. intent
    end
    local prior = fetch('schedule_runs', r.id)
    if prior then
        check(r.trigger_source == 'manual' and prior.trigger_source == 'manual'
              and prior.schedule_id == s.id and prior.schedule_revision == s.revision, 'already_exists')
        return delivery(prior)
    end
    local j = prepare_job(s.target, req.job_id)
    local other = j.dedup_key and call('HGET', qkey(j.queue) .. ':dedup', j.dedup_key)
    if other then
        local found = get('jobs', other)
        check(not found.run_id and found.queue == j.queue and found.job_type == j.job_type
              and found.dedup_key == j.dedup_key and (waiting(found.status) or found.status == 'running')
              and (not found.expires_at or found.expires_at > now), 'already_exists')
        r.job_id, r.delivery_outcome = found.id, 'deduplicated'
    else
        reserve_job(j)
        r.job_id, r.delivery_outcome = j.id, 'enqueued'
    end
    begin_write()
    if not other then insert(j) end
    if r.scheduled_for then call('HSET', p .. 'last_tick', s.id, r.scheduled_for) end
    call('ZADD', history(s.id), 0, member(now, r.id))
    finish_schedule(r, 'completed', nil, nil, cap, s)
    return delivery(r)
end

function handlers.list_schedule_deliveries()
    local s = get('schedules', req.schedule_id)
    -- An ID cannot change kind, even across retirement. Its existing
    -- history index is already the exact filtered delivery index.
    if s.target_kind ~= 'enqueue' then page(); return {}, true end
    local rows = list('schedule_runs', history(s.id))
    for i, r in ipairs(rows) do rows[i] = delivery(r) end
    return rows, true
end

function handlers.finish_schedule_run()
    local run, state = live_execution(), text(req.status)
    check(state == 'completed' or state == 'failed' or state == 'skipped')
    local summary, message = optional(req.summary), optional(req.error_message)
    local cap = number(req.history_limit, 1, 1000, 100)
    begin_write()
    return finish_schedule(run, state, summary, message, cap)
end

function handlers.rescue_schedule_leases()
    local cap = number(req.history_limit, 1, 1000, 100)
    local rows, out = expired('schedule_leases'), {}
    if #rows > 0 then begin_write() end
    for _, key in ipairs(rows) do
        local run = fetch('schedule_runs', key)
        if not run or run.status ~= 'running' then
            call('ZREM', p .. 'schedule_leases', key)
        elseif run.locked_until <= now then
            finish_schedule(run, 'failed', nil, 'lease_expired', cap)
            out[#out + 1] = key
        else
            call('ZADD', p .. 'schedule_leases', run.locked_until, key)
        end
    end
    return out, true
end

function handlers.list_schedule_runs()
    local s = get('schedules', req.schedule_id)
    return list('schedule_runs', history(s.id))
end

-- Walk existing score-zero indexes, including namespaces written by older
-- SDKs. The fixed high key prevents new arrivals from extending a sweep
-- forever. A false visitor result defers the *unconsumed* entry.
local function walk(index, cursor, budget, visit)
    local high = cursor and cursor.high or call('ZREVRANGE', index, 0, 0)[1]
    if not high then return nil end
    local after = cursor and cursor.after
    local rows = call('ZRANGEBYLEX', index, after and '(' .. after or '-', '[' .. high,
                      'LIMIT', 0, budget)
    for _, entry in ipairs(rows) do
        if not visit(entry) then return {high=high, after=after} end
        after = entry
    end
    if #rows == budget and after ~= high then return {high=high, after=after} end
end

local function elapsed(at, window, group)
    -- A member's window starts only once both it and its Run have finished.
    return window > 0 and type(at) == 'number' and at >= 0 and at == math.floor(at)
        and at <= now - window and (not group or group.finished_at <= now - window)
end

local function indexed(row, field, entry)
    return row and type(row.id) == 'string' and type(row[field]) == 'number'
        and member(row[field], row.id) == entry
end

-- Return just the keys needed to delete this row, not its payload/result.
local function removable(entry, policy, run)
    local j = fetch('jobs', row_id(entry))
    if not indexed(j, 'created_at', entry) or j.run_id ~= (run and run.id)
       or j.locked_until or j.active_attempt_id or j.locked_by or type(j.run_at) ~= 'number'
       or type(j.queue) ~= 'string' or type(j.job_type) ~= 'string' then return end
    if run and (j.queue ~= run.queue or j.job_type ~= run.task_type) then return end
    local window = j.status == 'dead' and policy.dead
        or (j.status == 'completed' or j.status == 'cancelled') and policy.jobs
    if not window or not elapsed(j.finished_at, window, run)
       or (j.submission_id and not elapsed(j.finished_at, policy.receipts, run)) then return end
    return {id=j.id, run_id=j.run_id, queue=j.queue, job_type=j.job_type, status=j.status,
            finished_at=j.finished_at, last_error_code=j.last_error_code,
            created_at=j.created_at, run_at=j.run_at, dedup_key=j.dedup_key,
            submission_id=j.submission_id}
end

local terminal_run = {completed=true, failed=true, partial_failed=true, cancelled=true}

local function collect_runs(plan, cursor)
    local budget = 1024
    return walk(p .. 'runs:all', cursor, 64, function(entry)
        if #plan.runs >= plan.limit or budget == 0 then return false end
        local r = fetch('runs', row_id(entry))
        if not indexed(r, 'created_at', entry) or not terminal_run[r.status] or r.running_items ~= 0
           or not elapsed(r.finished_at, plan.jobs) or type(r.total_items) ~= 'number'
           or r.total_items < 1 or r.total_items > 1024
           or call('ZCARD', run_jobs(r.id)) ~= r.total_items then return true end
        if r.total_items > budget then return false end
        -- Charge inspected members too, even if the very last one protects
        -- the group. Never repeatedly expand 64 full Runs in one pass.
        budget = budget - r.total_items
        local group, counts = {}, {completed=0, dead=0, cancelled=0}
        for _, key in ipairs(call('ZRANGE', run_jobs(r.id), 0, r.total_items - 1)) do
            local j = removable(key, plan, r)
            if not j then return true end
            group[#group + 1] = j
            counts[j.status] = counts[j.status] + 1
        end
        if #group ~= r.total_items or r.completed_items ~= counts.completed
           or r.failed_items ~= counts.dead or r.cancelled_items ~= counts.cancelled then return true end
        plan.runs[#plan.runs + 1] = {id=r.id, status=r.status, entry=entry}
        for _, j in ipairs(group) do plan.rows[#plan.rows + 1] = j end
        return true
    end)
end

-- Finished indexes are per Schedule in layout 0001. Resume a partially
-- walked history before advancing the outer cursor. Both budgets are global
-- to this pass, not 64 histories of 64 entries each.
local function collect_executions(plan, cursor)
    local remaining, schedules = 64, 64
    local ids, pending = cursor and cursor.ids, nil
    local function visit(sid, position)
        if pending or remaining == 0 or #plan.executions >= plan.limit then return false end
        local s = fetch('schedules', sid)
        if not s then return true end
        local next_page = walk(finished(sid), position, remaining, function(entry)
            if #plan.executions >= plan.limit then return false end
            remaining = remaining - 1
            local run = fetch('schedule_runs', row_id(entry))
            if indexed(run, 'started_at', entry) and run.schedule_id == sid
               and (run.status == 'completed' or run.status == 'failed' or run.status == 'skipped')
               and elapsed(run.finished_at, plan.history) and not run.locked_until
               and s.running_run_id ~= run.id and call('SISMEMBER', active(sid), run.id) == 0 then
                plan.executions[#plan.executions + 1] = {id=run.id, sid=sid, entry=entry}
            end
            return true
        end)
        if next_page then pending = {id=sid, position=next_page} end
        return true
    end
    if cursor and cursor.pending then
        schedules = schedules - 1
        visit(cursor.pending.id, cursor.pending.position)
        if pending or not ids then return pending and {ids=ids, pending=pending} end
    end
    ids = walk(p .. 'schedule_ids', ids, schedules, visit)
    if ids or pending then return {ids=ids, pending=pending} end
end

local function delete_job(j)
    local q = qkey(j.queue)
    -- A newer active Job may own the same dedup key.
    if j.dedup_key and call('HGET', q .. ':dedup', j.dedup_key) == j.id then
        call('HDEL', q .. ':dedup', j.dedup_key)
    end
    if j.submission_id and call('HGET', q .. ':receipts', j.submission_id) == j.id then
        call('HDEL', q .. ':receipts', j.submission_id)
    end
    index_job(j, nil, false)
    index_job(j, j.status, false)
    if j.status == 'dead' then index_dead(j, false) end
    publish_head(j.queue, j.job_type, member(j.run_at, j.id))
    call('ZREM', q .. ':delayed', j.id)
    call('ZREM', q .. ':dlq', j.id)
    call('ZREM', p .. 'leases', j.id)
    call('UNLINK', attempts(j.id), p .. 'steps:' .. j.id)
    call('HDEL', p .. 'jobs', j.id)
end

local function queue_deltas(rows)
    local deltas = {}
    for _, j in ipairs(rows) do
        local d = deltas[j.queue] or {dead=0, completed=0, cancelled=0}
        d[j.status] = d[j.status] + 1
        deltas[j.queue] = d
    end
    for queue, d in pairs(deltas) do
        local counts = call('HMGET', qkey(queue) .. ':counts',
                            'pending', 'running', 'retry_wait', 'dead', 'completed', 'cancelled')
        local total = 0
        for i, value in ipairs(counts) do
            counts[i] = tonumber(value or 0)
            total = total + counts[i]
        end
        check(counts[4] >= d.dead and counts[5] >= d.completed and counts[6] >= d.cancelled,
              'invalid_state_transition')
        d.empty = total == d.dead + d.completed + d.cancelled
    end
    return deltas
end

-- Discovery and the identity/heartbeat check are in this one script.
-- Never delete a refreshed worker because of a stale expiry score.
local function collect_workers(window, limit)
    local workers = {}
    if window == 0 then return workers end
    local rows = call('ZRANGEBYSCORE', p .. 'workers:expiry', '-inf', now - window,
                      'WITHSCORES', 'LIMIT', 0, limit)
    for i = 1, #rows, 2 do
        local wid, observed = rows[i], tonumber(rows[i + 1])
        local w = fetch('workers', wid)
        if not w then
            workers[wid] = {stale=true}
        else
            check(w.worker_id == wid and type(w.expires_at) == 'number'
                  and type(w.last_heartbeat_at) == 'number', 'invalid_state_transition')
            if w.expires_at ~= observed then
                workers[wid] = {repair=w.expires_at}
            elseif w.last_heartbeat_at <= observed and w.expires_at <= now - window then
                workers[wid] = {remove=true}
            end
        end
    end
    return workers
end

function handlers.cleanup()
    local function window(value) return number(value, 0, 315360000000, 0) end
    local plan = {jobs=window(req.jobs_ms), dead=window(req.dead_ms),
                  receipts=window(req.receipts_ms), history=window(req.schedule_runs_ms),
                  limit=number(req.limit, 1, 64, 16), rows={}, runs={}, executions={}}
    local workers_ms = window(req.workers_ms)
    local counts = {jobs=0, runs=0, schedule_runs=0, workers=0}
    if req.lock_name ~= nil or req.holder_id ~= nil or req.generation ~= nil then
        check(req.lock_name == 'maintenance' and matches('maintenance', text(req.holder_id),
              token(req.generation)), 'fencing_mismatch')
    else
        check(not guard('maintenance'), 'fencing_mismatch')
    end
    if not revision or (plan.jobs == 0 and plan.dead == 0 and plan.history == 0 and workers_ms == 0) then
        return counts
    end
    local workers = collect_workers(workers_ms, plan.limit)
    local key, positions = p .. 'cleanup:cursors', {}
    local function advance(field, collect)
        local old = call('HGET', key, field)
        local cursor = collect(plan, old and decode(old) or nil)
        if cursor then positions[field] = encode(cursor)
        elseif old then positions[field] = false end
    end
    if plan.jobs > 0 or plan.dead > 0 then
        advance('jobs', function(batch, cursor)
            return walk(job_index(nil, nil, nil), cursor, 64, function(entry)
                if #batch.rows >= batch.limit then return false end
                local j = removable(entry, batch)
                if j then batch.rows[#batch.rows + 1] = j end
                return true
            end)
        end)
    end
    if plan.jobs > 0 then advance('runs', collect_runs) end
    if plan.history > 0 then advance('schedule_runs', collect_executions) end
    counts.jobs, counts.runs, counts.schedule_runs = #plan.rows, #plan.runs, #plan.executions
    if counts.jobs == 0 and counts.schedule_runs == 0 and not next(positions) and not next(workers) then
        return counts
    end
    local deltas = queue_deltas(plan.rows)
    -- No policy/eligibility errors past this boundary: Lua isolates commands
    -- but cannot roll back a partial write after a server fault.
    begin_write()
    for wid, action in pairs(workers) do
        if action.repair then
            call('ZADD', p .. 'workers:expiry', action.repair, wid)
        else
            if action.remove then counts.workers = counts.workers + call('HDEL', p .. 'workers', wid) end
            call('ZREM', p .. 'workers:ids', wid)
            call('ZREM', p .. 'workers:expiry', wid)
        end
    end
    for _, j in ipairs(plan.rows) do delete_job(j) end
    for queue, d in pairs(deltas) do
        local stats = qkey(queue) .. ':counts'
        if d.empty then
            call('DEL', stats)
            call('ZREM', p .. 'queues', queue)
        else
            for _, state in ipairs({'dead', 'completed', 'cancelled'}) do
                if d[state] > 0 then call('HINCRBY', stats, state, -d[state]) end
            end
        end
    end
    for _, r in ipairs(plan.runs) do
        call('ZREM', p .. 'runs:all', r.entry)
        call('ZREM', p .. 'runs:' .. r.status, r.entry)
        call('UNLINK', run_jobs(r.id), run_ready(r.id), run_history(r.id))
        call('HDEL', p .. 'runs', r.id)
    end
    for _, run in ipairs(plan.executions) do
        call('ZREM', history(run.sid), run.entry)
        call('ZREM', finished(run.sid), run.entry)
        call('ZREM', p .. 'schedule_leases', run.id)
        call('HDEL', p .. 'schedule_runs', run.id)
    end
    for field, position in pairs(positions) do
        if position then call('HSET', key, field, position)
        else call('HDEL', key, field) end
    end
    return counts
end

local function encode_str_array(items, max_len)
    if items == nil then return '[]' end
    local arr = array(items, 0, max_len)
    if #arr == 0 then return '[]' end
    local clean = {}
    for i, item in ipairs(arr) do clean[i] = text(item) end
    return encode(clean)
end

local function has_item(json_list, target)
    local arr = decode(json_list or '[]')
    for _, v in ipairs(arr) do
        if v == target then return true end
    end
    return false
end

local function worker_status(s, default)
    local v = s == nil and default or text(s)
    check(v == 'online' or v == 'draining' or v == 'offline')
    return v
end

local function project_worker(w)
    local copy = {
        worker_id=w.worker_id, service_name=w.service_name,
        queues_json=w.queues_json, job_types_json=w.job_types_json,
        concurrency=w.concurrency, metadata_json=w.metadata_json,
        status=w.status, started_at=w.started_at,
        last_heartbeat_at=w.last_heartbeat_at, expires_at=w.expires_at,
        updated_at=w.updated_at,
    }
    if copy.status ~= 'offline' and copy.expires_at <= now then
        copy.status = 'offline'
    end
    return copy
end

local function save_worker(w)
    begin_write()
    call('HSET', p .. 'workers', w.worker_id, encode(w))
    call('ZADD', p .. 'workers:ids', 0, w.worker_id)
    call('ZADD', p .. 'workers:expiry', w.expires_at, w.worker_id)
    return w
end

function handlers.upsert_worker()
    local wid = id(req.worker_id)
    local svc = text(req.service_name, 'default')
    local queues_json = req.queues_json ~= nil and text(req.queues_json) or encode_str_array(req.queues, 64)
    local job_types_json = req.job_types_json ~= nil and text(req.job_types_json) or encode_str_array(req.job_types, 1024)
    local conc = number(req.concurrency, 1, 4096, 1)
    local status = worker_status(req.status, 'online')
    local ttl = number(req.ttl_ms, 1, max_time - now, 30000)
    local prev = fetch('workers', wid)
    local w = {
        worker_id=wid, service_name=svc, queues_json=queues_json, job_types_json=job_types_json,
        concurrency=conc, metadata_json=optional(req.metadata_json), status=status,
        started_at=prev and prev.started_at or now, last_heartbeat_at=now,
        expires_at=status == 'offline' and now or (now + ttl), updated_at=now,
    }
    return save_worker(w)
end

function handlers.heartbeat_worker()
    local wid = id(req.worker_id)
    local w = fetch('workers', wid)
    check(w, 'not_found')
    local status = req.status ~= nil and worker_status(req.status) or w.status
    local ttl = number(req.ttl_ms, 1, max_time - now, 30000)
    if req.queues_json ~= nil then w.queues_json = text(req.queues_json)
    elseif req.queues ~= nil then w.queues_json = encode_str_array(req.queues, 64) end
    if req.job_types_json ~= nil then w.job_types_json = text(req.job_types_json)
    elseif req.job_types ~= nil then w.job_types_json = encode_str_array(req.job_types, 1024) end
    if req.concurrency ~= nil then w.concurrency = number(req.concurrency, 1, 4096) end
    if req.metadata_json ~= nil then
        w.metadata_json = req.metadata_json ~= 'null' and optional(req.metadata_json) or nil
    end
    w.status = status
    w.last_heartbeat_at = now
    w.expires_at = status == 'offline' and now or (now + ttl)
    w.updated_at = now
    return save_worker(w)
end

function handlers.deregister_worker()
    local wid = id(req.worker_id)
    local w = fetch('workers', wid)
    if not w then return false end
    w.status, w.expires_at, w.updated_at = 'offline', now, now
    save_worker(w)
    return true
end

function handlers.list_workers()
    local st = optional(req.status)
    if st then worker_status(st) end
    local qf, tf = optional(req.queue), optional(req.job_type)
    local out = {}
    for _, wid in ipairs(call('ZRANGE', p .. 'workers:ids', 0, -1)) do
        local raw_w = fetch('workers', wid)
        if raw_w then
            local w = project_worker(raw_w)
            if (not st or w.status == st)
               and (not qf or has_item(w.queues_json, qf))
               and (not tf or has_item(w.job_types_json, tf)) then
                out[#out + 1] = w
            end
        end
    end
    return out, true
end

function handlers.upsert_resource_limit()
    local rk = text(req.resource_key)
    local mc = req.max_concurrency ~= nil and number(req.max_concurrency, 1, max_int) or nil
    local mi = req.min_interval_ms ~= nil and number(req.min_interval_ms, 0, max_time) or nil
    check(mc ~= nil or mi ~= nil)
    local prev = fetch('resource_limits', rk)
    local rl = {
        resource_key=rk, max_concurrency=mc, min_interval_ms=mi,
        next_allowed_at=mi and mi > 0 and prev and prev.next_allowed_at or nil,
        cooldown_until=prev and prev.cooldown_until or nil, updated_at=now,
    }
    begin_write()
    call('HSET', p .. 'resource_limits', rk, encode(rl))
    call('ZADD', p .. 'resource_limits:keys', 0, rk)
    return rl
end

function handlers.cooldown_resource()
    local rk, delay = text(req.resource_key), number(req.delay_ms, 1, 86400000)
    check(delay <= max_time - now)
    local rl = get('resource_limits', rk)
    if not rl.cooldown_until or rl.cooldown_until < now + delay then
        rl.cooldown_until, rl.updated_at = now + delay, now
        begin_write()
        call('HSET', p .. 'resource_limits', rk, encode(rl))
    end
    return rl.cooldown_until
end

function handlers.delete_resource_limit()
    local rk = text(req.resource_key)
    local rl = fetch('resource_limits', rk)
    if not rl then return false end
    check(not rl.cooldown_until or rl.cooldown_until <= now, 'invalid_state_transition')
    begin_write()
    call('HDEL', p .. 'resource_limits', rk)
    call('ZREM', p .. 'resource_limits:keys', rk)
    return true
end

function handlers.get_resource_limit()
    return fetch('resource_limits', text(req.resource_key)) or cjson.null
end

function handlers.list_resource_limits()
    local out = {}
    for _, rk in ipairs(call('ZRANGE', p .. 'resource_limits:keys', 0, -1)) do
        local rl = fetch('resource_limits', rk)
        if rl then out[#out + 1] = rl end
    end
    return out, true
end

local function config_scope_type(s)
    local v = text(s)
    check(v == 'global' or v == 'service' or v == 'queue' or v == 'worker')
    return v
end

local function config_key(ns, st, sid)
    return ns .. '\0' .. st .. '\0' .. sid
end

function handlers.upsert_config()
    local st = config_scope_type(req.scope_type)
    local sid = text(req.scope_id)
    local ns = text(req.namespace, 'runtime')
    local cfg_json = text(req.config_json, '{}')
    local updated_by = optional(req.updated_by)
    local key = config_key(ns, st, sid)
    local prev = fetch('configs', key)
    if req.expected_revision ~= nil then
        local exp = number(req.expected_revision, 0, max_time)
        local cur = prev and prev.revision or 0
        check(cur == exp, 'invalid_state_transition')
    end
    local rev = prev and (prev.revision + 1) or 1
    local entry = {
        scope_type=st, scope_id=sid, namespace=ns, config_json=cfg_json,
        revision=rev, updated_by=updated_by, updated_at=now,
    }
    begin_write()
    call('HSET', p .. 'configs', key, encode(entry))
    call('ZADD', p .. 'configs:keys', 0, key)
    return entry
end

function handlers.delete_config()
    local st = config_scope_type(req.scope_type)
    local sid = text(req.scope_id)
    local ns = text(req.namespace, 'runtime')
    local key = config_key(ns, st, sid)
    if call('HEXISTS', p .. 'configs', key) == 0 then return false end
    begin_write()
    call('HDEL', p .. 'configs', key)
    call('ZREM', p .. 'configs:keys', key)
    return true
end

function handlers.get_config()
    local st = config_scope_type(req.scope_type)
    local sid = text(req.scope_id)
    local ns = text(req.namespace, 'runtime')
    return fetch('configs', config_key(ns, st, sid)) or cjson.null
end

function handlers.list_configs()
    local nsf = optional(req.namespace)
    local stf = optional(req.scope_type)
    if stf then config_scope_type(stf) end
    local sidf = optional(req.scope_id)
    local out = {}
    for _, key in ipairs(call('ZRANGE', p .. 'configs:keys', 0, -1)) do
        local row = fetch('configs', key)
        if row and (not nsf or row.namespace == nsf)
           and (not stf or row.scope_type == stf)
           and (not sidf or row.scope_id == sidf) then
            out[#out + 1] = row
        end
    end
    return out, true
end

function handlers.upsert_config_schema()
    local ns = text(req.namespace)
    check(ns ~= 'runtime')
    local schema_json = text(req.schema_json)
    local desc = optional(req.description)
    local entry = {
        namespace=ns, schema_json=schema_json, description=desc, updated_at=now,
    }
    begin_write()
    call('HSET', p .. 'config_schemas', ns, encode(entry))
    call('ZADD', p .. 'config_schemas:keys', 0, ns)
    return entry
end

function handlers.get_config_schema()
    return fetch('config_schemas', text(req.namespace)) or cjson.null
end

function handlers.list_config_schemas()
    local out = {}
    for _, ns in ipairs(call('ZRANGE', p .. 'config_schemas:keys', 0, -1)) do
        local row = fetch('config_schemas', ns)
        if row then out[#out + 1] = row end
    end
    return out, true
end

local function finish_stage(version, inspected)
    begin_write()
    call('DEL', p .. 'upgrade')
    call('MSET', p .. 'initialized', '1', p .. 'version', version)
    return {version=version, done=version == layout, inspected=inspected}
end

-- Offline only. Walk one bounded page of an immutable 0001 index per call.
-- Rebuilding a page is idempotent, even after a lost response. All regular
-- operations reject 0001; the operator must have fenced old writers first.
local function upgrade_governance(limit)
    local state = call('GET', p .. 'upgrade')
    state = state and decode(state) or {stage=1}
    local indexes = {job_index(nil, nil, 'dead'), p .. 'workers:ids', p .. 'resource_limits:keys'}
    local stage, rows = state.stage, {}
    local index = indexes[stage]
    if stage > 1 then
        local source = stage == 2 and 'workers' or 'resource_limits'
        check(call('HLEN', p .. source) == call('ZCARD', index), 'invalid_state_transition')
    end
    local cursor = walk(index, state.cursor, limit, function(entry)
        local row
        if stage == 1 then
            row = fetch('jobs', row_id(entry))
            check(indexed(row, 'created_at', entry) and row.status == 'dead'
                  and type(row.finished_at) == 'number', 'invalid_state_transition')
        elseif stage == 2 then
            row = fetch('workers', entry)
            check(row and row.worker_id == entry and type(row.expires_at) == 'number',
                  'invalid_state_transition')
        else
            row = fetch('resource_limits', entry)
            check(row and row.resource_key == entry, 'invalid_state_transition')
        end
        rows[#rows + 1] = row
        return true
    end)
    begin_write()
    for _, row in ipairs(rows) do
        if stage == 1 then
            index_dead(row, true)
        elseif stage == 2 then
            call('ZADD', p .. 'workers:expiry', row.expires_at, row.worker_id)
        elseif row.next_allowed_at and (not row.min_interval_ms or row.min_interval_ms == 0) then
            row.next_allowed_at = nil
            call('HSET', p .. 'resource_limits', row.resource_key, encode(row))
        end
    end
    state.cursor = cursor
    if not cursor then state.stage = stage + 1 end
    if state.stage <= #indexes then
        call('SET', p .. 'upgrade', encode(state))
        return {version=revision, done=false, inspected=#rows}
    end
    return finish_stage('0002', #rows)
end

-- Version 0002 already has an ordered ID index. Backfill one immutable
-- page under the same offline barrier. Never infer completion from row count.
function handlers.upgrade_storage()
    for key in pairs(req) do check(key == 'limit') end
    local limit = number(req.limit, 1, 64, 16)
    if revision == layout then return {version=layout, done=true, inspected=0} end
    if revision == '0001' then return upgrade_governance(limit) end
    if revision == '0003' then return finish_stage(layout, 0) end
    check(revision == '0002', 'invalid_state_transition')
    local index = p .. 'schedule_ids'
    check(call('HLEN', p .. 'schedules') == call('ZCARD', index), 'invalid_state_transition')
    local state, batch = call('GET', p .. 'upgrade'), {}
    local cursor = walk(index, state and decode(state) or nil, limit, function(key)
        local s = get('schedules', key)
        check(s.id == key and (not s.target_kind or s.target_kind == 'callback')
              and not s.target and not s.deleted, 'invalid_state_transition')
        instant(s.next_run_at)
        s.target_kind, s.retired_once, s.deleted = 'callback', false, false
        batch[#batch+1] = s
        return true
    end)
    begin_write()
    for _, s in ipairs(batch) do
        put('schedules', s)
        index_schedule(s)
    end
    if cursor then
        call('SET', p .. 'upgrade', encode(cursor))
        return {version=revision, done=false, inspected=#batch}
    end
    return finish_stage(layout, #batch)
end

local function dispatch()
    check(#KEYS == 1 and #KEYS[1] <= 128 and KEYS[1]:match('^[%w_%.:%-]+$'))
    check(#ARGV == 2 and handlers[op] and #raw <= 8388608 and raw:match('^%s*{'))
    p = KEYS[1] .. ':v1/'
    revision = call('GET', p .. 'version')
    check(not revision or revision == layout or op == 'upgrade_storage',
          'invalid_state_transition')
    if not revision then
        -- A missing marker alongside persistent rows must not silently
        -- reset a namespace (in particular leadership generations).
        check(call('EXISTS', p .. 'initialized', p .. 'upgrade', p .. 'jobs', p .. 'runs',
                   p .. 'schedules', p .. 'schedule_runs', p .. 'generations', p .. 'workers',
                   p .. 'resource_limits', p .. 'configs', p .. 'config_schemas', p .. 'pauses',
                   p .. 'schedule_ids:active', p .. 'schedules:due', p .. 'schedule_ids',
                   p .. 'queues', p .. 'cleanup:cursors') == 0, 'invalid_state_transition')
    end
    local ok, decoded = pcall(decode, raw)
    check(ok)
    req = object(decoded)
    local clock = call('TIME')
    now = tonumber(clock[1]) * 1000 + math.floor(tonumber(clock[2]) / 1000)
    local data, is_list, again = handlers[op]()
    -- Redis' bundled cjson encodes an empty Lua table as {}, not [].
    if again then return '{"data":[],"again":true}' end
    if is_list and #data == 0 then return '{"data":[]}' end
    return encode({data=data})
end

local ok, result = pcall(dispatch)
if ok then return result end
if type(result) == 'table' and result.code then return encode({error=result.code}) end
-- A Redis/configuration fault after begin_write is NOT proof of rollback.
-- Do not send raw Lua or Redis messages (they may contain business data).
return encode({error=writing and 'outcome_unknown' or 'internal_error'})
