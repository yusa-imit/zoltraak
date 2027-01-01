-- What scripts see of Lua and of the server.
--
-- The engine runs this once for each state of Lua, with the functions that are written in Zig, and
-- keeps what it returns. Many scripts share the state, one after the other. So a script can change
-- nothing here that the next one would notice: what it gets instead of a table that is not its own
-- is an empty one that leads there and refuses to be changed.

local native = ...

local getinfo, sethook = debug.getinfo, debug.sethook
local own_source = getinfo(1, 'S').source

-- How many instructions a script runs before the server looks after the others.
local instructions_per_pause = 100000

-- Errors -----------------------------------------------------------------------------------------

-- Raise an error that says where the script has called the function of ours that now fails.
local function fail_here(message)
    local level = 2
    local info = getinfo(level, 'S')
    while info and info.source == own_source do
        level = level + 1
        info = getinfo(level, 'S')
    end
    error(message, level)
end

-- A function in Zig cannot raise an error. It returns the message first, or nil if all went well.
local function checked(f)
    local function answer(message, ...)
        if message then fail_here(message) end
        return ...
    end
    return function(...) return answer(f(...)) end
end

-- An error of the server, with the code in front and without a place.
local function fail(message)
    return error({ err = 'ERR ' .. message, ignore_error_stats_update = true })
end

-- Add to an error where in the script it came from.
local function explain(err)
    local level = 2
    local info = getinfo(level, 'Sl')
    while info and (info.what == 'C' or info.source == own_source) do
        level = level + 1
        info = getinfo(level, 'Sl')
    end
    local explained = {}
    if type(err) == 'table' then
        explained.err = rawget(err, 'err')
        explained.ignore_error_stats_update = rawget(err, 'ignore_error_stats_update')
    else
        explained.err = 'ERR ' .. tostring(err)
    end
    if info then
        explained.source, explained.line = info.source, info.currentline
    end
    return explained
end

-- Tables that scripts cannot change ----------------------------------------------------------------

local refusal = 'Attempt to modify a readonly table'
local originals = {} -- by the table that scripts get instead
local shown_tables = {} -- those that scripts get, one after the other

local function refuse() error(refusal, 2) end

local function protect(original)
    local shown = setmetatable({}, { __index = original, __newindex = refuse })
    originals[shown] = original
    shown_tables[#shown_tables + 1] = shown
    return shown
end

local string_shown = protect(string)
local string_metatable_shown = protect({ __index = string_shown })

-- Whether the script that runs has to end, and the error that it ends with.
local is_ending, end_message = false, nil

-- The global variables of what runs.
local environment

local basics = {
    getmetatable = function(value)
        if type(value) == 'string' then return string_metatable_shown end
        if type(value) == 'table' and originals[value] then return nil end
        return getmetatable(value)
    end,
    setmetatable = function(value, metatable)
        if type(value) == 'table' and originals[value] then error(refusal, 0) end
        return setmetatable(value, metatable)
    end,
    rawget = function(value, key)
        return rawget(type(value) == 'table' and originals[value] or value, key)
    end,
    rawset = function(value, key, new)
        if type(value) == 'table' and originals[value] then error(refusal, 0) end
        return rawset(value, key, new)
    end,
    next = function(value, key)
        return next(type(value) == 'table' and originals[value] or value, key)
    end,
    pairs = function(value)
        local original = type(value) == 'table' and originals[value]
        if not original then return pairs(value) end
        return function(_, key) return next(original, key) end, value, nil
    end,
    -- Bytecode is refused, because LuaJIT does not check whether it is sound
    load = function(chunk, name) return load(chunk, name, 't', environment) end,
    loadstring = function(chunk, name)
        return load(tostring(chunk), name or chunk, 't', environment)
    end,
    -- If the error is a table of the server, a script gets only the message
    pcall = (function()
        local function answer(is_good, ...)
            if is_good then return true, ... end
            local err = ...
            if type(err) == 'table' then
                local message = err.err
                if type(message) == 'string' or type(message) == 'number' then err = message end
            end
            return false, err
        end
        return function(...)
            if select('#', ...) == 0 then
                fail_here("bad argument #1 to 'pcall' (value expected)")
            end
            return answer(pcall(...))
        end
    end)(),
    -- LuaJIT looks after nothing while a handler runs for an error that `stop` has raised
    xpcall = function(f, handler, ...)
        if type(handler) ~= 'function' then return xpcall(f, handler, ...) end
        return xpcall(f, function(err) return is_ending and err or handler(err) end, ...)
    end,
}

-- Libraries --------------------------------------------------------------------------------------

-- What Lua 5.1 has and LuaJIT does not
string.gfind = string.gfind or string.gmatch
math.mod = math.mod or math.fmod
table.setn = table.setn or function() error("'setn' is obsolete", 2) end
-- What Lua 5.2 has. Redis does not, but scripts for this server may use it.
table.unpack = unpack

math.random = checked(native.math_random)
math.randomseed = checked(native.math_randomseed)

local struct = {
    pack = checked(native.struct_pack),
    unpack = checked(native.struct_unpack),
    size = checked(native.struct_size),
}

local cmsgpack = {
    pack = checked(native.cmsgpack_pack),
    unpack = checked(native.cmsgpack_unpack),
    unpack_one = checked(native.cmsgpack_unpack_one),
    unpack_limit = checked(native.cmsgpack_unpack_limit),
    _NAME = 'cmsgpack',
    _VERSION = 'lua-cmsgpack 0.4.0',
    _COPYRIGHT = 'Copyright (C) 2012, Salvatore Sanfilippo',
    _DESCRIPTION = 'MessagePack C implementation for Lua',
}

-- Problems with the arguments of cjson, which are the same for all functions
local function reject(index, name, problem)
    fail_here(("bad argument #%d to '%s' (%s)"):format(index, name, problem))
end

local function limit(count_max, name, ...)
    if select('#', ...) > count_max then
        reject(count_max + 1, name, 'found too many arguments')
    end
    return ...
end

-- What a setting is after a call with `value`: as it was if that is nil.
local function choose_flag(index, name, value, current)
    if value == nil then return current end
    if type(value) == 'boolean' then return value end
    if type(value) ~= 'string' and type(value) ~= 'number' then
        reject(index, name, 'string expected, got ' .. type(value))
    end
    if value == 'on' or value == 'off' then return value == 'on' end
    return reject(index, name, ("invalid option '%s'"):format(value))
end

local function choose_integer(index, name, value, current, least, most)
    if value == nil then return current end
    local number = tonumber(value)
    if not number then reject(index, name, 'number expected, got ' .. type(value)) end
    number = number < 0 and math.ceil(number) or math.floor(number)
    if number >= least and number <= most then return number end
    return reject(index, name, ('expected integer between %d and %d'):format(least, most))
end

local int_max = 2147483647

-- One instance of cjson, with settings of its own, and a function that resets them.
local function make_cjson()
    local settings
    local is_changed = true
    local function reset()
        if not is_changed then return end
        is_changed = false
        settings = {
            encode_sparse_array = { false, 2, 10 },
            encode_max_depth = 1000,
            decode_max_depth = 1000,
            encode_number_precision = 14,
            encode_keep_buffer = true,
            encode_invalid_numbers = false,
            decode_invalid_numbers = true,
        }
    end
    reset()

    local encode, decode = checked(native.cjson_encode), checked(native.cjson_decode)
    local cjson = { null = native.null, _NAME = 'cjson', _VERSION = '2.1.0' }

    -- A function that changes a setting if there is an argument, and returns it.
    local function add_setting(name, choose, least, most)
        cjson[name] = function(...)
            is_changed = true
            settings[name] = choose(1, name, limit(1, name, ...), settings[name], least, most)
            return settings[name]
        end
    end
    add_setting('encode_max_depth', choose_integer, 1, int_max)
    add_setting('decode_max_depth', choose_integer, 1, int_max)
    add_setting('encode_number_precision', choose_integer, 1, 14)
    add_setting('encode_keep_buffer', choose_flag)
    add_setting('decode_invalid_numbers', choose_flag)
    add_setting('encode_invalid_numbers', function(index, name, value, current)
        return value == 'null' and value or choose_flag(index, name, value, current)
    end)

    function cjson.encode_sparse_array(...)
        local name, sparse = 'encode_sparse_array', settings.encode_sparse_array
        local converts, ratio, safe = limit(3, name, ...)
        converts = choose_flag(1, name, converts, sparse[1])
        ratio = choose_integer(2, name, ratio, sparse[2], 0, int_max)
        safe = choose_integer(3, name, safe, sparse[3], 0, int_max)
        is_changed = true
        settings.encode_sparse_array = { converts, ratio, safe }
        return converts, ratio, safe
    end

    function cjson.encode(...)
        if select('#', ...) ~= 1 then reject(1, 'encode', 'expected 1 argument') end
        local converts, ratio, safe = unpack(settings.encode_sparse_array)
        local invalid = settings.encode_invalid_numbers
        return encode((...), converts, ratio, safe, settings.encode_max_depth,
            settings.encode_number_precision, invalid == 'null' and 2 or invalid and 1 or 0)
    end

    function cjson.decode(...)
        if select('#', ...) ~= 1 then reject(1, 'decode', 'expected 1 argument') end
        return decode((...), settings.decode_max_depth, settings.decode_invalid_numbers)
    end

    function cjson.new() return (make_cjson()) end

    return cjson, reset
end

local cjson, reset_cjson = make_cjson()

-- The server -------------------------------------------------------------------------------------

local function answer_or_fail(message, ...)
    if message then return fail(message) end
    return ...
end

-- Whether the answer of the server is an error, and the answer. An error is a table with a message.
local function call(...) return answer_or_fail(native.redis_call(...)) end

local wrong_use = 'wrong number or type of arguments'

local redis = {
    call = function(...)
        local is_error, answer = call(...)
        if is_error then return error(answer) end
        return answer
    end,
    pcall = function(...)
        local _, answer = call(...)
        return answer
    end,
    status_reply = function(...)
        if select('#', ...) ~= 1 or type((...)) ~= 'string' then
            return { err = 'ERR ' .. wrong_use }
        end
        return { ok = (...) }
    end,
    -- The first word is the code of the error, if there is more than one or a "-" in front
    error_reply = function(...)
        if select('#', ...) ~= 1 or type((...)) ~= 'string' then
            return { err = 'ERR ' .. wrong_use }
        end
        local message = (...):gsub('^%-', '')
        return { err = message:find(' ', 1, true) and message or 'ERR ' .. message }
    end,
    sha1hex = function(...)
        if select('#', ...) ~= 1 then fail('wrong number of arguments') end
        return answer_or_fail(native.redis_sha1hex(...))
    end,
    log = function(...)
        if select('#', ...) < 2 then fail('redis.log() requires two arguments or more.') end
        return answer_or_fail(native.redis_log(...))
    end,
    setresp = function(...)
        if select('#', ...) ~= 1 then fail('redis.setresp() requires one argument.') end
        return answer_or_fail(native.redis_setresp(...))
    end,
    acl_check_cmd = function(...) return answer_or_fail(native.redis_acl_check_cmd(...)) end,
    -- Whatever a script changes goes to the replicas and into the log. To leave that out would
    -- only bring them apart from this server.
    set_repl = function(...)
        if select('#', ...) ~= 1 then fail('redis.set_repl() requires two arguments.') end
        local flags = tonumber((...)) or 0
        if flags < 0 or flags >= 4 then
            fail('Invalid replication flags. Use REPL_AOF, REPL_REPLICA, REPL_ALL or REPL_NONE.')
        end
    end,
    replicate_commands = function() return true end,
    breakpoint = function() return false end,
    debug = function() end,
    LOG_DEBUG = 0,
    LOG_VERBOSE = 1,
    LOG_NOTICE = 2,
    LOG_WARNING = 3,
    REPL_NONE = 0,
    REPL_AOF = 1,
    REPL_SLAVE = 2,
    REPL_REPLICA = 2,
    REPL_ALL = 3,
    REDIS_VERSION = native.version,
    REDIS_VERSION_NUM = native.version_number,
}

-- What a script starts with ------------------------------------------------------------------------

local globals = {
    assert = assert,
    bit = protect(bit),
    cjson = protect(cjson),
    cmsgpack = protect(cmsgpack),
    collectgarbage = collectgarbage,
    coroutine = protect(coroutine),
    error = error,
    gcinfo = gcinfo,
    getmetatable = basics.getmetatable,
    ipairs = ipairs,
    load = basics.load,
    loadstring = basics.loadstring,
    math = protect(math),
    next = basics.next,
    pairs = basics.pairs,
    pcall = basics.pcall,
    rawequal = rawequal,
    rawget = basics.rawget,
    rawset = basics.rawset,
    redis = protect(redis),
    select = select,
    setmetatable = basics.setmetatable,
    string = string_shown,
    struct = protect(struct),
    table = protect(table),
    tonumber = tonumber,
    tostring = tostring,
    type = type,
    unpack = unpack,
    xpcall = basics.xpcall,
    _VERSION = _VERSION,
    __redis__err__handler = explain,
}
globals._G = protect(globals)

-- Redis has no `require`. Scripts for this server may use it for what they have already.
local libraries = {}
for _, name in ipairs({ 'bit', 'cjson', 'cmsgpack', 'math', 'string', 'struct', 'table' }) do
    libraries[name] = globals[name]
end
globals.require = function(name)
    return libraries[name] or fail_here(("there is no library '%s' for scripts"):format(name))
end

local strict = { __index = function(_, name)
    local message = "Script attempted to access nonexistent global variable '%s'"
    error(message:format(tostring(name)), 2)
end }
setmetatable(globals, strict)

-- What the code of a library sees while it is loaded, and what its functions see later. It is one
-- table for both, because functions keep the global variables that they were made with.

local function copy(original)
    local new = {}
    for name, value in next, original do new[name] = value end
    return new
end

local function_redis = copy(redis)
function_redis.replicate_commands = nil
function_redis.breakpoint = nil
function_redis.debug = nil

local function_globals = copy(globals)
function_globals.redis = protect(function_redis)
setmetatable(function_globals, strict)
local library_environment = protect(function_globals)
function_globals._G = library_environment

-- A function with names for its arguments: the name, the description, the callback and the flags
local function read_named(given)
    local name, description, callback, flags
    for key, value in next, given do
        if type(key) ~= 'string' and type(key) ~= 'number' then
            fail('named argument key given to redis.register_function is not a string')
        end
        local is_text = type(value) == 'string' or type(value) == 'number'
        if key == 'function_name' then
            if not is_text then
                fail('function_name argument given to redis.register_function must be a string')
            end
            name = value
        elseif key == 'description' then
            if not is_text then
                fail('description argument given to redis.register_function must be a string')
            end
            description = value
        elseif key == 'callback' then
            if type(value) ~= 'function' then
                fail('callback argument given to redis.register_function must be a function')
            end
            callback = value
        elseif key == 'flags' then
            if type(value) ~= 'table' then
                fail('flags argument to redis.register_function must be a table ' ..
                    'representing function flags')
            end
            flags = value
        else
            fail('unknown argument given to redis.register_function')
        end
    end
    if not name then fail('redis.register_function must get a function name argument') end
    if not callback then fail('redis.register_function must get a callback argument') end
    return name, description, callback, flags or {}
end

local function register_function(...)
    local count, name, callback = select('#', ...), ...
    if count < 1 or count > 2 then
        fail('wrong number of arguments to redis.register_function')
    end
    local description, flags = nil, {}
    if count == 1 then
        if type(name) ~= 'table' then
            fail('calling redis.register_function with a single argument is only applicable ' ..
                'to Lua table (representing named arguments).')
        end
        name, description, callback, flags = read_named(name)
    elseif type(name) ~= 'string' and type(name) ~= 'number' then
        fail('first argument to redis.register_function must be a string')
    elseif type(callback) ~= 'function' then
        fail('second argument to redis.register_function must be a function')
    end
    for _, flag in ipairs(flags) do
        if type(flag) ~= 'string' and type(flag) ~= 'number' then fail('unknown flag given') end
    end
    answer_or_fail(native.engine_register(name, description, callback, unpack(flags)))
end

local loading_globals = setmetatable({
    redis = protect(setmetatable({
        register_function = register_function,
        log = redis.log,
        LOG_DEBUG = redis.LOG_DEBUG,
        LOG_VERBOSE = redis.LOG_VERBOSE,
        LOG_NOTICE = redis.LOG_NOTICE,
        LOG_WARNING = redis.LOG_WARNING,
    }, strict)),
}, strict)

-- Decide which global variables libraries see.
local function show_to_libraries(original)
    getmetatable(library_environment).__index = original
    originals[library_environment] = original
end

-- Running a script -------------------------------------------------------------------------------

-- Once a script has to end, every instruction of it does. So it cannot catch that and go on. What
-- is ours goes on, because it still has to clear up.
local function stop()
    if getinfo(2, 'S').source ~= own_source then
        error({ err = end_message })
    end
end

local function pause()
    local _, has_to_end = native.engine_pause()
    if has_to_end then
        is_ending = true
        sethook(stop, '', 1)
    end
end

-- Call a function that can be stopped, and make all as it was before it.
local function guard(message, f, ...)
    is_ending, end_message = false, message
    sethook(pause, '', instructions_per_pause)
    local is_good, result = xpcall(f, explain, ...)
    sethook()
    globals.KEYS, globals.ARGV = nil, nil
    reset_cjson()
    -- Functions of Lua that do not look at metatables, like table.insert, can write there
    for index = 1, #shown_tables do
        local shown = shown_tables[index]
        while next(shown) ~= nil do shown[next(shown)] = nil end
    end
    return is_good, result
end

-- Returns whether the script has come to its end, and its result or what went wrong.
local function run(script, keys, arguments, is_function)
    -- Redis says this after FUNCTION KILL too
    local message = 'ERR Script killed by user with SCRIPT KILL...'
    if is_function then
        environment = library_environment
        return guard(message, script, keys, arguments)
    end
    environment = globals._G
    globals.KEYS, globals.ARGV = keys, arguments
    return guard(message, script)
end

-- Run the code of a library. Returns what went wrong, or nil.
local function load_library(code)
    setfenv(code, library_environment)
    environment = library_environment
    show_to_libraries(loading_globals)
    local is_good, result = guard('ERR FUNCTION LOAD timeout', code)
    show_to_libraries(function_globals)
    if not is_good then return result.err or 'ERR unknown error' end
end

return globals._G, run, load_library
