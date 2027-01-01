//! A screen with the keys of a server, and with what is in the one that is selected.
//!
//! Allocation: an arena for the keys and one for the value. Both begin anew when others are read.

const std = @import("std");
const sailor = @import("sailor");
const Connection = @import("connection.zig").Connection;
const Reply = @import("reply.zig").Reply;

const Allocator = std.mem.Allocator;
const Text = []const u8;
const tui = sailor.tui;

/// Nobody looks through more of them. A pattern finds the others.
const keys_max = 10_000;

const label_style: tui.Style = .{ .fg = .cyan };
const problem_style: tui.Style = .{ .fg = .red };
const bar_style: tui.Style = .{ .reverse = true };

/// How a value of one type is read.
const Kind = struct {
    /// Null if it is as `TYPE` says it.
    name: ?Text = null,
    /// The command that counts, and what it counts: the word for one and for several.
    count: Text,
    units: [2]Text,
    /// The command that reads the first ones, without the key behind its name.
    read: []const Text,
    /// How the reply is made: elements, a label and then its value, a value and then its score, or
    /// entries of a stream.
    form: enum { text, elements, labeled, scored, entries },
    /// A SCAN has a cursor before its elements.
    is_scan: bool = false,

    fn of(name: Text) ?Kind {
        const kinds: std.StaticStringMap(Kind) = .initComptime(.{
            .{ "string", Kind{
                .count = "STRLEN",
                .units = .{ "byte", "bytes" },
                .read = &.{ "GETRANGE", "0", "65535" },
                .form = .text,
            } },
            .{ "list", Kind{
                .count = "LLEN",
                .units = .{ "element", "elements" },
                .read = &.{ "LRANGE", "0", "99" },
                .form = .elements,
            } },
            .{ "set", Kind{
                .count = "SCARD",
                .units = .{ "member", "members" },
                .read = &.{ "SSCAN", "0", "COUNT", "100" },
                .form = .elements,
                .is_scan = true,
            } },
            .{ "hash", Kind{
                .count = "HLEN",
                .units = .{ "field", "fields" },
                .read = &.{ "HSCAN", "0", "COUNT", "100" },
                .form = .labeled,
                .is_scan = true,
            } },
            .{ "zset", Kind{
                .count = "ZCARD",
                .units = .{ "member", "members" },
                .read = &.{ "ZRANGE", "0", "99", "WITHSCORES" },
                .form = .scored,
            } },
            .{ "stream", Kind{
                .count = "XLEN",
                .units = .{ "entry", "entries" },
                .read = &.{ "XRANGE", "-", "+", "COUNT", "100" },
                .form = .entries,
            } },
            .{ "ReJSON-RL", Kind{
                .name = "JSON",
                .count = "JSON.TYPE",
                .units = .{ "", "" },
                .read = &.{"JSON.GET"},
                .form = .text,
            } },
        });
        return kinds.get(name);
    }
};

/// What is shown of a key.
const Value = struct {
    about: Text = "",
    lines: []const tui.Line = &.{},

    fn read(arena: Allocator, connection: *Connection, key: Text) !Value {
        const type_name = textOf(try connection.ask(arena, &.{ "TYPE", key }));
        if (std.mem.eql(u8, type_name, "none")) return .{ .about = "is not there any more" };
        const kind = Kind.of(type_name) orelse return .{ .about = type_name };

        var words: std.ArrayList(Text) = .empty;
        try words.appendSlice(arena, &.{ kind.read[0], key });
        try words.appendSlice(arena, kind.read[1..]);
        const reply = try connection.ask(arena, words.items);
        const count = try connection.ask(arena, &.{ kind.count, key });
        const ttl_ms = try connection.ask(arena, &.{ "PTTL", key });
        return .{
            .about = try describe(arena, kind.name orelse type_name, kind, count, ttl_ms),
            .lines = try linesOf(arena, kind, reply),
        };
    }

    fn describe(arena: Allocator, name: Text, kind: Kind, count: Reply, ttl_ms: Reply) !Text {
        var about: std.ArrayList(u8) = .empty;
        try about.appendSlice(arena, name);
        if (count == .integer) {
            const unit = kind.units[@intFromBool(count.integer != 1)];
            try about.print(arena, ", {d} {s}", .{ count.integer, unit });
        }
        // Of a document it is said what it is.
        if (count == .text) try about.print(arena, " {s}", .{count.text});
        if (ttl_ms == .integer and ttl_ms.integer >= 0) {
            const seconds = @divFloor(ttl_ms.integer, 1000);
            try about.print(arena, ", expires in {d} s", .{seconds});
        }
        return about.items;
    }

    fn linesOf(arena: Allocator, kind: Kind, reply: Reply) ![]const tui.Line {
        var lines: std.ArrayList(tui.Line) = .empty;
        if (reply == .failure) {
            try addLine(arena, &lines, &.{.{ .content = reply.failure, .style = problem_style }});
            return lines.items;
        }
        if (kind.form == .text) {
            var rest = std.mem.splitScalar(u8, textOf(reply), '\n');
            while (rest.next()) |line| try addLine(arena, &lines, &.{.{ .content = line }});
            return lines.items;
        }
        const all = itemsOf(reply);
        const items = if (!kind.is_scan) all else if (all.len == 2) itemsOf(all[1]) else &.{};
        switch (kind.form) {
            .text => {},
            .elements => for (items) |item| {
                try addLine(arena, &lines, &.{.{ .content = textOf(item) }});
            },
            .labeled => for (0..items.len / 2) |index| {
                const label = textOf(items[index * 2]);
                try addPair(arena, &lines, label, textOf(items[index * 2 + 1]));
            },
            .scored => for (0..items.len / 2) |index| {
                const score = textOf(items[index * 2 + 1]);
                try addPair(arena, &lines, score, textOf(items[index * 2]));
            },
            .entries => for (items) |entry| {
                const parts = itemsOf(entry);
                if (parts.len != 2) continue;
                const fields = itemsOf(parts[1]);
                var texts: std.ArrayList(Text) = .empty;
                for (fields) |field| try texts.append(arena, textOf(field));
                const text = try std.mem.join(arena, " ", texts.items);
                try addPair(arena, &lines, textOf(parts[0]), text);
            },
        }
        return lines.items;
    }

    fn addPair(
        arena: Allocator,
        lines: *std.ArrayList(tui.Line),
        label: Text,
        text: Text,
    ) !void {
        try addLine(arena, lines, &.{
            .{ .content = label, .style = label_style }, .{ .content = "  " }, .{ .content = text },
        });
    }

    fn addLine(
        arena: Allocator,
        lines: *std.ArrayList(tui.Line),
        spans: []const tui.Span,
    ) !void {
        try lines.append(arena, .{ .spans = try arena.dupe(tui.Span, spans) });
    }
};

fn textOf(reply: Reply) Text {
    return switch (reply) {
        .status, .failure, .text, .verbatim, .double, .big_number => |text| text,
        else => "",
    };
}

fn itemsOf(reply: Reply) []const Reply {
    return switch (reply) {
        .array, .set, .push, .map => |replies| replies,
        else => &.{},
    };
}

const Browser = struct {
    gpa: Allocator,
    keys_arena: std.heap.ArenaAllocator,
    value_arena: std.heap.ArenaAllocator,

    /// In their order, each once.
    keys: []const Text = &.{},
    /// Whether there are more than `keys`.
    has_more: bool = false,
    /// What the server says if it does not show them.
    problem: ?Text = null,
    selected: usize = 0,
    value: Value = .{},
    /// The rows of the value above those that are shown.
    scroll: u16 = 0,
    /// Only keys that have this in their name, or that it fits if it has a `*` or a `?`.
    pattern: std.ArrayList(u8) = .empty,
    /// The next pattern, while somebody types it.
    typed: ?std.ArrayList(u8) = null,
    /// The rows that the lists have on the screen.
    height: u16 = 1,

    needs_keys: bool = true,
    needs_value: bool = true,
    is_done: bool = false,

    fn init(gpa: Allocator) Browser {
        return .{
            .gpa = gpa,
            .keys_arena = .init(gpa),
            .value_arena = .init(gpa),
        };
    }

    fn deinit(self: *Browser) void {
        self.keys_arena.deinit();
        self.value_arena.deinit();
        self.pattern.deinit(self.gpa);
        if (self.typed) |*typed| typed.deinit(self.gpa);
    }

    /// Changes what is selected and wanted, and asks the server nothing.
    fn handle(self: *Browser, event: tui.Event) !void {
        if (event != .key) return;
        const key = event.key;
        if (key.code == .char and key.code.char == 'c' and key.modifiers.ctrl) {
            self.is_done = true;
            return;
        }
        if (self.typed != null) return self.handleTyped(key.code);
        switch (key.code) {
            .up => self.select(self.selected -| 1),
            .down => self.select(self.selected + 1),
            .page_up => self.select(self.selected -| self.height),
            .page_down => self.select(self.selected + self.height),
            .home => self.select(0),
            .end => self.select(self.keys.len),
            .esc => self.is_done = true,
            .char => |char| switch (char) {
                'k' => self.select(self.selected -| 1),
                'j' => self.select(self.selected + 1),
                'g' => self.select(0),
                'G' => self.select(self.keys.len),
                ' ' => self.scroll +|= self.height,
                'b' => self.scroll -|= self.height,
                '/' => self.typed = .empty,
                'r' => self.needs_keys = true,
                'q' => self.is_done = true,
                else => {},
            },
            else => {},
        }
    }

    fn handleTyped(self: *Browser, code: tui.KeyCode) !void {
        const typed = &self.typed.?;
        switch (code) {
            .esc => {
                typed.deinit(self.gpa);
                self.typed = null;
            },
            .enter => {
                self.pattern.deinit(self.gpa);
                self.pattern = typed.*;
                self.typed = null;
                self.selected = 0;
                self.needs_keys = true;
            },
            .backspace => while (typed.pop()) |byte| {
                // A letter can have several bytes.
                if (byte & 0xc0 != 0x80) break;
            },
            .char => |char| {
                var bytes: [4]u8 = undefined;
                const length = std.unicode.utf8Encode(char, &bytes) catch return;
                try typed.appendSlice(self.gpa, bytes[0..length]);
            },
            else => {},
        }
    }

    fn select(self: *Browser, index: usize) void {
        const allowed = @min(index, self.keys.len -| 1);
        if (allowed == self.selected) return;
        self.selected = allowed;
        self.scroll = 0;
        self.needs_value = true;
    }

    /// Asks the server for what `handle` has found to be wanted.
    fn update(self: *Browser, connection: *Connection) !void {
        if (self.needs_keys) {
            var arena: std.heap.ArenaAllocator = .init(self.gpa);
            errdefer arena.deinit();
            const selected = if (self.selected < self.keys.len) self.keys[self.selected] else "";
            try self.readKeys(&arena, connection);
            // The same key as before, or the one that is in its place.
            self.selected = std.sort.lowerBound(Text, self.keys, selected, order);
            self.selected = @min(self.selected, self.keys.len -| 1);
            self.keys_arena.deinit();
            self.keys_arena = arena;
            self.needs_keys = false;
            self.needs_value = true;
        }
        if (self.needs_value) {
            _ = self.value_arena.reset(.retain_capacity);
            self.value = .{};
            if (self.keys.len > 0) {
                const key = self.keys[self.selected];
                self.value = try .read(self.value_arena.allocator(), connection, key);
            }
            self.needs_value = false;
        }
    }

    fn order(one: Text, other: Text) std.math.Order {
        return std.mem.order(u8, one, other);
    }

    fn readKeys(
        self: *Browser,
        arena_state: *std.heap.ArenaAllocator,
        connection: *Connection,
    ) !void {
        const arena = arena_state.allocator();
        const is_glob = std.mem.findAny(u8, self.pattern.items, "*?[") != null;
        const pattern = if (is_glob)
            try arena.dupe(u8, self.pattern.items)
        else
            try std.fmt.allocPrint(arena, "*{s}*", .{self.pattern.items});
        var keys: std.ArrayList(Text) = .empty;
        var cursor: Text = "0";
        self.problem = null;
        while (true) {
            const words = [_]Text{ "SCAN", cursor, "MATCH", pattern, "COUNT", "1000" };
            const reply = try connection.ask(arena, &words);
            if (reply == .failure) self.problem = reply.failure;
            const parts = itemsOf(reply);
            if (parts.len != 2) break;
            for (itemsOf(parts[1])) |key| try keys.append(arena, textOf(key));
            cursor = textOf(parts[0]);
            if (std.mem.eql(u8, cursor, "0") or keys.items.len >= keys_max) break;
        }
        self.has_more = !std.mem.eql(u8, cursor, "0");
        self.keys = sortedOnce(keys.items);
    }

    /// SCAN may say a key twice.
    fn sortedOnce(keys: []Text) []const Text {
        std.mem.sortUnstable(Text, keys, {}, struct {
            fn isBefore(_: void, one: Text, other: Text) bool {
                return std.mem.lessThan(u8, one, other);
            }
        }.isBefore);
        var count: usize = 0;
        for (keys) |key| {
            if (count > 0 and std.mem.eql(u8, keys[count - 1], key)) continue;
            keys[count] = key;
            count += 1;
        }
        return keys[0..count];
    }

    /// The parts of the screen.
    const Parts = struct { keys: tui.Rect, value: tui.Rect, bar: tui.Rect };

    fn divide(area: tui.Rect) Parts {
        const height = area.height -| 1;
        const left = area.width / 3;
        const right = area.width - left;
        return .{
            .keys = .{ .x = 0, .y = 0, .width = left, .height = height },
            .value = .{ .x = left, .y = 0, .width = right, .height = height },
            .bar = .{ .x = 0, .y = height, .width = area.width, .height = area.height - height },
        };
    }

    /// Looks how much there is room for, before `draw`.
    fn fit(self: *Browser, area: tui.Rect) void {
        const parts = divide(area);
        self.height = @max(1, parts.keys.height -| 2);
        const row_count = self.paragraph().rowCount(parts.value.width);
        self.scroll = @min(self.scroll, row_count -| self.height);
    }

    fn paragraph(self: *const Browser) tui.widgets.Paragraph {
        const title = if (self.selected < self.keys.len) self.keys[self.selected] else "";
        return .{
            .lines = self.value.lines,
            .wrap = .char,
            .scroll = self.scroll,
            .block = .{ .title = title, .title_style = .{ .bold = true } },
        };
    }

    fn draw(self: *const Browser, frame: *tui.Frame) anyerror!void {
        const parts = divide(frame.area);
        const list: tui.widgets.List = .{
            .items = self.keys,
            .selected = self.selected,
            .selected_style = .{ .reverse = true },
            .highlight_symbol = "",
            .block = .{},
        };
        list.render(frame.buffer, parts.keys);
        self.paragraph().render(frame.buffer, parts.value);

        const inner_x = parts.value.x + 1;
        const bottom = parts.value.y + parts.value.height -| 1;
        const about_len = parts.value.width -| 2;
        _ = frame.buffer.drawText(inner_x, bottom, self.value.about, label_style, about_len);
        if (self.typed) |typed| {
            const input: tui.widgets.Input = .{ .value = typed.items, .cursor = typed.items.len };
            _ = frame.buffer.drawText(0, parts.bar.y, "/", .{}, parts.bar.width);
            var area = parts.bar;
            area.x += 1;
            area.width -|= 1;
            input.render(frame.buffer, area);
        } else try self.drawBar(frame, parts.bar);
    }

    fn drawBar(self: *const Browser, frame: *tui.Frame, area: tui.Rect) !void {
        var arena_state: std.heap.ArenaAllocator = .init(self.gpa);
        defer arena_state.deinit();
        const arena = arena_state.allocator();
        const count = try std.fmt.allocPrint(arena, "{d}{s} {s}", .{
            self.keys.len,
            if (self.has_more) "+" else "",
            if (self.keys.len == 1) "key" else "keys",
        });
        const found = if (self.pattern.items.len == 0)
            ""
        else
            try std.fmt.allocPrint(arena, " with {s}", .{self.pattern.items});
        const bar: tui.widgets.StatusBar = .{
            .left = &.{ .{ .content = self.problem orelse count }, .{ .content = found } },
            .right = &.{.{ .content = "/ find  r read again  Space b scroll  q quit" }},
            .style = bar_style,
        };
        bar.render(frame.buffer, area);
    }
};

pub fn run(gpa: Allocator, io: std.Io, connection: *Connection) !void {
    var buffer: [4096]u8 = undefined;
    var stdout = std.Io.File.stdout().writerStreaming(io, &buffer);
    const out = &stdout.interface;
    var browser: Browser = .init(gpa);
    defer browser.deinit();
    try browser.update(connection);

    var raw = try sailor.term.RawMode.enter(io, std.Io.File.stdin().handle);
    defer raw.deinit();
    // The screen that was there comes back at the end.
    try out.writeAll("\x1b[?1049h\x1b[?25l");
    defer {
        out.writeAll("\x1b[?25h\x1b[?1049l") catch {};
        out.flush() catch {};
    }
    var terminal = try tui.Terminal.init(gpa);
    defer terminal.deinit();
    var events: tui.Events = .{ .io = io };
    while (!browser.is_done) {
        try terminal.fit(out);
        browser.fit(terminal.size());
        try terminal.draw(out, &browser, Browser.draw);
        const event = try events.next(null) orelse continue;
        try browser.handle(event);
        try browser.update(connection);
    }
}
