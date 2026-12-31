//! Shows the keys of a server, and what is in the one that is selected.

const std = @import("std");
const sailor = @import("sailor");
const Connection = @import("connection.zig").Connection;
const Target = @import("connection.zig").Target;

const tui = sailor.tui;

pub fn run(
    gpa: std.mem.Allocator,
    io: std.Io,
    connection: *Connection,
    target: Target,
) !void {
    var terminal = try tui.Terminal.init(gpa);
    defer terminal.deinit();
    var arena_state: std.heap.ArenaAllocator = .init(gpa);
    defer arena_state.deinit();
    var keys = try fetchKeys(arena_state.allocator(), connection);
    var selected_index: usize = 0;

    const stdout_file = std.Io.File.stdout();
    try stdout_file.writeStreamingAll(io, "\x1b[?1049h\x1b[?25l"); // Alt screen, no cursor
    defer stdout_file.writeStreamingAll(io, "\x1b[?25h\x1b[?1049l") catch {};

    while (true) {
        terminal.clear();
        try renderFrame(gpa, &terminal, connection, target, keys, selected_index);
        try flushBuffer(io, &terminal.current, stdout_file);
        switch (try readKey(io)) {
            'q' => return,
            'r' => {
                _ = arena_state.reset(.retain_capacity);
                keys = try fetchKeys(arena_state.allocator(), connection);
                selected_index = 0;
            },
            'j' => selected_index = @min(selected_index + 1, keys.len -| 1),
            'k' => selected_index -|= 1,
            else => {},
        }
    }
}

fn renderFrame(
    gpa: std.mem.Allocator,
    terminal: *tui.Terminal,
    connection: *Connection,
    target: Target,
    keys: []const []const u8,
    selected_index: usize,
) !void {
    var arena_state: std.heap.ArenaAllocator = .init(gpa);
    defer arena_state.deinit();
    const arena = arena_state.allocator();
    const area = terminal.size();
    var frame: tui.Frame = .{ .buffer = &terminal.current, .area = area };
    const left = area.width / 3;
    const height = area.height - 1;
    const list_area: tui.Rect = .{ .x = 0, .y = 0, .width = left, .height = height };
    const right = area.width - left - 1;
    const details_area: tui.Rect = .{ .x = left + 1, .y = 0, .width = right, .height = height };

    try renderKeyList(&frame, list_area, keys, selected_index);
    if (selected_index < keys.len) {
        try renderKeyDetails(arena, &frame, details_area, connection, keys[selected_index]);
    }
    const status = try std.fmt.allocPrint(
        arena,
        "Connected to {s}:{} | Keys: {} | Press 'q' to quit, 'r' to refresh, j/k to navigate",
        .{ target.host, target.port, keys.len },
    );
    frame.setString(0, height, status, .{ .fg = .black, .bg = .white });
}

fn fetchKeys(arena: std.mem.Allocator, connection: *Connection) ![]const []const u8 {
    var keys: std.ArrayList([]const u8) = .empty;
    switch (try connection.ask(arena, &.{ "KEYS", "*" })) {
        .array => |replies| for (replies) |reply| switch (reply) {
            .text => |key| try keys.append(arena, key),
            else => {},
        },
        else => {},
    }
    return keys.items;
}

fn fetchText(
    arena: std.mem.Allocator,
    connection: *Connection,
    words: []const []const u8,
) ![]const u8 {
    var text: std.Io.Writer.Allocating = .init(arena);
    const reply = try connection.ask(arena, words);
    reply.write(&text.writer, .raw) catch return error.OutOfMemory;
    return std.mem.trimEnd(u8, text.written(), "\n");
}

fn fetchValue(
    arena: std.mem.Allocator,
    connection: *Connection,
    key: []const u8,
    key_type: []const u8,
) ![]const u8 {
    const commands: std.StaticStringMap([]const []const u8) = .initComptime(.{
        .{ "string", &.{"GET"} },
        .{ "list", &.{ "LRANGE", "0", "99" } },
        .{ "set", &.{"SMEMBERS"} },
        .{ "hash", &.{"HGETALL"} },
        .{ "zset", &.{ "ZRANGE", "0", "99", "WITHSCORES" } },
        .{ "stream", &.{ "XRANGE", "-", "+", "COUNT", "100" } },
    });
    const command = commands.get(key_type) orelse return "";
    var words: std.ArrayList([]const u8) = .empty;
    try words.append(arena, command[0]);
    try words.append(arena, key);
    try words.appendSlice(arena, command[1..]);
    return fetchText(arena, connection, words.items);
}

fn renderKeyList(
    frame: *tui.Frame,
    area: tui.Rect,
    keys: []const []const u8,
    selected: usize,
) !void {
    // Draw border
    const border_style = tui.Style{ .fg = tui.Color.cyan };
    frame.setString(0, 0, "┌", border_style);
    frame.setString(area.width - 1, 0, "┐", border_style);
    var x: u16 = 1;
    while (x < area.width - 1) : (x += 1) {
        frame.setString(x, 0, "─", border_style);
    }

    // Title
    const title = " Keys ";
    frame.setString(2, 0, title, .{ .fg = tui.Color.yellow, .bold = true });

    // List items
    var y: u16 = 1;
    const max_items = @min(keys.len, area.height - 2);
    for (keys[0..max_items], 0..) |key, idx| {
        const is_selected = (idx == selected);
        const style: tui.Style = if (is_selected)
            .{ .fg = tui.Color.black, .bg = tui.Color.cyan, .bold = true }
        else
            .{ .fg = tui.Color.white };

        var key_display: [64]u8 = undefined;
        const key_text = if (key.len > area.width - 3)
            try std.fmt.bufPrint(&key_display, "{s}...", .{key[0 .. area.width - 6]})
        else
            key;

        frame.setString(1, y, key_text, style);
        y += 1;
    }

    // Bottom border
    frame.setString(0, area.height - 1, "└", border_style);
    frame.setString(area.width - 1, area.height - 1, "┘", border_style);
    x = 1;
    while (x < area.width - 1) : (x += 1) {
        frame.setString(x, area.height - 1, "─", border_style);
    }

    // Side borders
    y = 1;
    while (y < area.height - 1) : (y += 1) {
        frame.setString(0, y, "│", border_style);
        frame.setString(area.width - 1, y, "│", border_style);
    }
}

fn renderKeyDetails(
    arena: std.mem.Allocator,
    frame: *tui.Frame,
    area: tui.Rect,
    connection: *Connection,
    key: []const u8,
) !void {
    // Draw border
    const border_style = tui.Style{ .fg = tui.Color.cyan };
    frame.setString(0, 0, "┌", border_style);
    frame.setString(area.width - 1, 0, "┐", border_style);
    var x: u16 = 1;
    while (x < area.width - 1) : (x += 1) {
        frame.setString(x, 0, "─", border_style);
    }

    // Title
    const title = " Details ";
    frame.setString(2, 0, title, .{ .fg = tui.Color.yellow, .bold = true });

    // Fetch and display key info
    var y: u16 = 1;

    // Key name
    frame.setString(1, y, "Key: ", .{ .fg = tui.Color.green, .bold = true });
    frame.setString(6, y, key, .{ .fg = tui.Color.white });
    y += 1;

    // Type
    const key_type = try fetchText(arena, connection, &.{ "TYPE", key });
    frame.setString(1, y, "Type: ", .{ .fg = tui.Color.green, .bold = true });
    frame.setString(7, y, key_type, .{ .fg = tui.Color.white });
    y += 1;

    // TTL
    const ttl = try fetchText(arena, connection, &.{ "TTL", key });
    frame.setString(1, y, "TTL: ", .{ .fg = tui.Color.green, .bold = true });
    frame.setString(6, y, ttl, .{ .fg = tui.Color.white });
    y += 1;

    // Value
    const value = try fetchValue(arena, connection, key, key_type);
    frame.setString(1, y, "Value: ", .{ .fg = tui.Color.green, .bold = true });
    y += 1;

    // Display value (potentially multi-line)
    var line_iter = std.mem.splitSequence(u8, value, "\n");
    while (line_iter.next()) |line| {
        if (y >= area.height - 1) break;
        const display_line = if (line.len > area.width - 3) line[0 .. area.width - 3] else line;
        frame.setString(2, y, display_line, .{ .fg = tui.Color.white });
        y += 1;
    }

    // Borders
    frame.setString(0, area.height - 1, "└", border_style);
    frame.setString(area.width - 1, area.height - 1, "┘", border_style);
    x = 1;
    while (x < area.width - 1) : (x += 1) {
        frame.setString(x, area.height - 1, "─", border_style);
    }
    y = 1;
    while (y < area.height - 1) : (y += 1) {
        frame.setString(0, y, "│", border_style);
        frame.setString(area.width - 1, y, "│", border_style);
    }
}

fn flushBuffer(io: std.Io, buffer: *const tui.Buffer, file: std.Io.File) !void {
    var part: [8192]u8 = undefined;
    var writer = file.writerStreaming(io, &part);
    try writeBuffer(&writer.interface, buffer);
    try writer.interface.flush();
}

fn writeBuffer(w: *std.Io.Writer, buffer: *const tui.Buffer) std.Io.Writer.Error!void {
    // Move cursor to top-left
    try w.writeAll("\x1b[H");

    // Write buffer content
    var y: u16 = 0;
    while (y < buffer.height) : (y += 1) {
        var x: u16 = 0;
        while (x < buffer.width) : (x += 1) {
            if (buffer.getConst(x, y)) |cell| {
                // Apply style
                if (cell.style.fg) |fg| {
                    const fg_code = @backingInt(fg);
                    try w.print("\x1b[38;5;{}m", .{fg_code});
                }
                if (cell.style.bg) |bg| {
                    const bg_code = @backingInt(bg);
                    try w.print("\x1b[48;5;{}m", .{bg_code});
                }
                if (cell.style.bold) try w.writeAll("\x1b[1m");

                // Write character
                var utf8_buf: [4]u8 = undefined;
                const len = std.unicode.utf8Encode(cell.char, &utf8_buf) catch 1;
                try w.writeAll(utf8_buf[0..len]);

                // Reset style
                try w.writeAll("\x1b[0m");
            }
        }
        if (y < buffer.height - 1) {
            try w.writeAll("\r\n");
        }
    }
}

fn readKey(io: std.Io) !u8 {
    var ch: [1]u8 = undefined;
    const n = std.Io.File.stdin().readStreaming(io, &.{&ch}) catch |err| switch (err) {
        error.EndOfStream => return 'q', // EOF
        else => return err,
    };
    if (n == 0) return 'q';
    return ch[0];
}
