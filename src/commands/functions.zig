//! The commands to load libraries and to call their functions.
//!
//! A function runs like a script, see `scripting.zig`. It gets its keys and arguments when it is
//! called.

const std = @import("std");
const clock = @import("../utils/clock.zig");
const glob = @import("../utils/glob.zig");
const library_dump = @import("../scripting/library_dump.zig");
const scripting = @import("scripting.zig");
const Call = @import("call.zig").Call;
const Command = @import("call.zig").Command;
const Library = @import("../scripting/libraries.zig").Library;
const ListWriter = @import("../utils/list_writer.zig").ListWriter;
const Problem = @import("../scripting/libraries.zig").Problem;

pub const commands = [_]struct { []const u8, Command }{
    .{ "FCALL", fcall },
    .{ "FCALL_RO", fcallRo },
    .{ "FUNCTION", function },
};

/// FCALL function numkeys [key ...] [arg ...]
fn fcall(call: *Call) !void {
    try callFunction(call, false);
}

/// FCALL_RO function numkeys [key ...] [arg ...]: the function has to say that it changes nothing.
fn fcallRo(call: *Call) !void {
    try callFunction(call, true);
}

fn callFunction(call: *Call, is_read_only: bool) !void {
    const store = call.client.session.script_store;
    const found = store.libraries.functions.get(call.words[1]) orelse
        return call.fail("ERR Function not found", .{});
    const keys_count = call.integer(2) catch
        return call.fail("ERR Bad number of keys provided", .{});
    const arguments = call.words[3..];
    if (keys_count > arguments.len) {
        return call.fail("ERR Number of keys can't be greater than number of args", .{});
    }
    if (keys_count < 0) return call.fail("ERR Number of keys can't be negative", .{});
    try scripting.checkServer(call, found.flags, is_read_only);
    const count: usize = @intCast(keys_count);
    try scripting.run(call, .{
        .function = found.reference,
        .name = found.name,
        .is_function = true,
        .is_line = false,
        .keys = arguments[0..count],
        .arguments = arguments[count..],
    }, .{ .is_read_only = is_read_only or found.flags.contains(.@"no-writes") });
}

/// FUNCTION DELETE | DUMP | FLUSH | HELP | KILL | LIST | LOAD | RESTORE | STATS
fn function(call: *Call) !void {
    const any = std.math.maxInt(usize);
    return scripting.runSubcommand(call, "function", "FUNCTION", &.{
        .{ "DELETE", 3, 3, delete },
        .{ "DUMP", 2, 2, dump },
        .{ "FLUSH", 2, any, flush },
        .{ "HELP", 2, 2, help },
        .{ "KILL", 2, 2, kill },
        .{ "LIST", 2, any, list },
        .{ "LOAD", 3, any, load },
        .{ "RESTORE", 3, any, restore },
        .{ "STATS", 2, 2, stats },
    });
}

/// FUNCTION LOAD [REPLACE] code
fn load(call: *Call) !void {
    const last = call.words.len - 1;
    var replaces = false;
    for (call.words[2..last], 2..) |word, index| {
        if (replaces or !call.is(index, "REPLACE")) {
            return call.fail("ERR Unknown option given: {s}", .{word});
        }
        replaces = true;
    }
    const store = call.client.session.script_store;
    const engine = try store.getEngine();
    var problem: Problem = .{ .arena = call.arena };
    const io = call.storage.io;
    const code = call.words[last];
    const name = store.libraries.load(engine, io, code, replaces, &problem) catch |err|
        return refuse(call, err, &problem);
    call.has_changed = true;
    try call.reply.text(name);
}

fn refuse(call: *Call, err: Problem.Error, problem: *const Problem) Call.Error {
    return switch (err) {
        error.Refused => call.fail("ERR {s}", .{problem.text}),
        error.OutOfMemory => error.OutOfMemory,
    };
}

/// FUNCTION DELETE library
fn delete(call: *Call) !void {
    const store = call.client.session.script_store;
    // Without an engine there is no library
    const was_there = if (store.engine) |engine|
        store.libraries.remove(engine, call.words[2])
    else
        false;
    if (!was_there) return call.fail("ERR Library not found", .{});
    call.has_changed = true;
    try call.reply.ok();
}

/// FUNCTION FLUSH [ASYNC | SYNC]. Whether the memory is freed at once makes no difference here.
fn flush(call: *Call) !void {
    if (call.words.len > 3) return failForm(call, "FLUSH");
    if (call.words.len == 3 and !call.is(2, "SYNC") and !call.is(2, "ASYNC")) {
        return call.fail("ERR FUNCTION FLUSH only supports SYNC|ASYNC option", .{});
    }
    const store = call.client.session.script_store;
    if (store.engine) |engine| store.libraries.clear(engine);
    call.has_changed = true;
    try call.reply.ok();
}

fn failForm(call: *Call, comptime name: []const u8) Call.Error {
    return call.fail("ERR unknown subcommand or wrong number of arguments for '" ++ name ++
        "'. Try FUNCTION HELP.", .{});
}

/// FUNCTION LIST [LIBRARYNAME pattern] [WITHCODE]
fn list(call: *Call) !void {
    var has_code = false;
    var pattern: ?[]const u8 = null;
    var index: usize = 2;
    while (index < call.words.len) : (index += 1) {
        if (!has_code and call.is(index, "WITHCODE")) {
            has_code = true;
        } else if (pattern == null and call.is(index, "LIBRARYNAME")) {
            index += 1;
            if (index == call.words.len) {
                return call.fail("ERR library name argument was not given", .{});
            }
            pattern = call.words[index];
        } else return call.fail("ERR Unknown argument {s}", .{call.words[index]});
    }

    var found: std.ArrayList(*const Library) = .empty;
    for (call.client.session.script_store.libraries.libraries.values()) |library| {
        const is_meant = if (pattern) |text| glob.matchGlob(text, library.name) else true;
        if (is_meant) try found.append(call.arena, library);
    }
    try call.reply.array(found.items.len);
    for (found.items) |library| try writeLibrary(call, library, has_code);
}

fn writeLibrary(call: *Call, library: *const Library, has_code: bool) !void {
    const reply = &call.reply;
    try reply.map(if (has_code) 4 else 3);
    try reply.texts(&.{ "library_name", library.name, "engine", "LUA", "functions" });
    try reply.array(library.functions.len);
    for (library.functions) |found| {
        try reply.map(3);
        try reply.texts(&.{ "name", found.name, "description" });
        if (found.description) |text| try reply.text(text) else try reply.nothing();
        try reply.text("flags");
        try reply.set(found.flags.count());
        var flags = found.flags.iterator();
        while (flags.next()) |flag| try reply.word(@tagName(flag));
    }
    if (has_code) try reply.texts(&.{ "library_code", library.code });
}

/// FUNCTION DUMP: all libraries, for FUNCTION RESTORE here or in Redis.
fn dump(call: *Call) !void {
    var bytes: std.ArrayList(u8) = .empty;
    const writer = ListWriter.init(&bytes, call.arena);
    for (call.client.session.script_store.libraries.libraries.values()) |library| {
        try library_dump.writeLibrary(writer, library.code);
    }
    try library_dump.writeFooter(writer, &bytes);
    try call.reply.text(bytes.items);
}

/// FUNCTION RESTORE payload [FLUSH | APPEND | REPLACE]
fn restore(call: *Call) !void {
    if (call.words.len > 4) return failForm(call, "RESTORE");
    const has_policy = call.words.len == 4;
    const is_alone = has_policy and call.is(3, "FLUSH");
    const replaces = has_policy and call.is(3, "REPLACE");
    if (has_policy and !is_alone and !replaces and !call.is(3, "APPEND")) {
        const message = "ERR Wrong restore policy given, " ++
            "value should be either FLUSH, APPEND or REPLACE.";
        return call.fail(message, .{});
    }
    const codes = library_dump.read(call.arena, call.words[2]) catch |err| return switch (err) {
        error.WrongChecksum => call.fail("ERR DUMP payload version or checksum are wrong", .{}),
        error.NoLibrary => call.fail("ERR given type is not a function", .{}),
        error.Damaged => call.fail("ERR failed loading the given functions payload", .{}),
        error.OutOfMemory => error.OutOfMemory,
    };
    const store = call.client.session.script_store;
    const engine = try store.getEngine();
    var problem: Problem = .{ .arena = call.arena };
    store.libraries.loadAll(engine, codes, replaces, is_alone, &problem) catch |err|
        return refuse(call, err, &problem);
    call.has_changed = true;
    try call.reply.ok();
}

/// FUNCTION STATS: which function runs, and what there is.
fn stats(call: *Call) !void {
    const store = call.client.session.script_store;
    const called = if (store.running) |running| running.called orelse
        return call.fail("{s}", .{scripting.busyMessage(false)}) else null;
    const reply = &call.reply;
    try reply.map(2);
    try reply.text("running_script");
    if (called) |found| {
        try reply.map(3);
        try reply.texts(&.{ "name", found.name, "command" });
        try reply.array(found.words.len);
        try reply.texts(found.words);
        try reply.text("duration_ms");
        try reply.integer(clock.awake_ms(call.storage.io) - found.start_ms);
    } else try reply.nothing();
    try reply.text("engines");
    try reply.map(1);
    try reply.text("LUA");
    try reply.map(2);
    try reply.text("libraries_count");
    try reply.integer(store.libraries.libraries.count());
    try reply.text("functions_count");
    try reply.integer(store.libraries.functions.count());
}

fn kill(call: *Call) !void {
    try scripting.kill(call, true);
}

fn help(call: *Call) !void {
    const lines = [_][]const u8{
        "FUNCTION <subcommand> [<arg> [value] [opt] ...]. Subcommands are:",
        "LOAD [REPLACE] <FUNCTION CODE>",
        "    Create a new library with the given library name and code.",
        "DELETE <LIBRARY NAME>",
        "    Delete the given library.",
        "LIST [LIBRARYNAME PATTERN] [WITHCODE]",
        "    Return general information on all the libraries:",
        "    * Library name",
        "    * The engine used to run the Library",
        "    * Library description",
        "    * Functions list",
        "    * Library code (if WITHCODE is given)",
        "    It also possible to get only function that matches a pattern using LIBRARYNAME.",
        "STATS",
        "    Return information about the current function running:",
        "    * Function name",
        "    * Command used to run the function",
        "    * Duration in MS that the function is running",
        "    If no function is running, return nil",
        "    In addition, returns a list of available engines.",
        "KILL",
        "    Kill the current running function.",
        "FLUSH [ASYNC|SYNC]",
        "    Delete all the libraries.",
        "    When called without the optional mode argument, the behavior is determined by the",
        "    lazyfree-lazy-user-flush configuration directive. Valid modes are:",
        "    * ASYNC: Asynchronously flush the libraries.",
        "    * SYNC: Synchronously flush the libraries.",
        "DUMP",
        "    Return a serialized payload representing the current libraries, can be restored " ++
            "using FUNCTION RESTORE command",
        "RESTORE <PAYLOAD> [FLUSH|APPEND|REPLACE]",
        "    Restore the libraries represented by the given payload, it is possible to give a " ++
            "restore policy to",
        "    control how to handle existing libraries (default APPEND):",
        "    * FLUSH: delete all existing libraries.",
        "    * APPEND: appends the restored libraries to the existing libraries. On collision, " ++
            "abort.",
        "    * REPLACE: appends the restored libraries to the existing libraries, On collision, " ++
            "replace the old",
        "      libraries with the new libraries (notice that even on this option there is a " ++
            "chance of failure",
        "      in case of functions name conflict with another library).",
        "HELP",
        "    Prints this help.",
    };
    try call.reply.array(lines.len);
    for (lines) |line| try call.reply.word(line);
}
