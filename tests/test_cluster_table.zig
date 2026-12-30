//! What a group knows of its cluster (`src/cluster/table.zig`): facts that can come in any order.

const std = @import("std");
const testing = std.testing;
const zoltraak = @import("zoltraak");

const Io = std.Io;
const Id = table_mod.Id;
const Table = table_mod.Table;
const table_mod = zoltraak.cluster_table;

const gpa = testing.allocator;

/// An ID that has only this digit.
fn idOf(comptime digit: u8) Id {
    return @splat(digit);
}

const id_a = idOf('a');
const id_b = idOf('b');
const id_c = idOf('c');

const cluster_line = "cluster " ++ idOf('1') ++ "\n";
const group_a = "group " ++ id_a ++ " 7 3 2 2 1=10.0.0.1:6379@16379,2=10.0.0.2:6379@16379\n";
const group_b = "group " ++ id_b ++ " 9 1 5 5 5=10.0.0.5:6379@16379\n";

/// All that a table says, in the buffer.
fn textOf(table: *const Table, buffer: []u8) ![]const u8 {
    var writer: Io.Writer = .fixed(buffer);
    try table.write(&writer);
    return writer.buffered();
}

fn expectText(text_expected: []const u8, table: *const Table) !void {
    var buffer: [4096]u8 = undefined;
    try testing.expectEqualStrings(text_expected, try textOf(table, &buffer));
}

test "a table is what it was told" {
    var table: Table = .{};
    defer table.deinit(gpa);
    try expectText("", &table);
    try testing.expectEqual(null, table.ownerOf(0));

    const facts = cluster_line ++ group_a ++ group_b ++ "slots " ++ id_a ++ " 1 0-99 101-16383\n" ++
        "slots " ++ id_b ++ " 2 100\n";
    try testing.expect(try table.merge(gpa, facts));
    try expectText(facts, &table);
    try testing.expect(!try table.merge(gpa, facts));
    try testing.expect(table.has(&id_a, 99));
    try testing.expect(table.has(&id_b, 100));
    try testing.expect(!table.has(&id_a, 100));
    try testing.expectEqualStrings("10.0.0.2", table.ownerOf(16_383).?.leading().?.host);

    var ranges = table.rangesOf(table.find(&id_a).?);
    try testing.expectEqual(table_mod.Range{ .first = 0, .last = 99 }, ranges.next().?);
    try testing.expectEqual(table_mod.Range{ .first = 101, .last = 16_383 }, ranges.next().?);
    try testing.expectEqual(null, ranges.next());
}

test "of two facts about the same thing the newer one holds" {
    var table: Table = .{};
    defer table.deinit(gpa);
    // What is not known yet is no fact that anything could be older than
    try testing.expect(try table.merge(gpa, "slots " ++ id_a ++ " 1 0-16383\n"));
    try testing.expectEqual(null, table.ownerOf(5).?.leading());
    try testing.expect(try table.merge(gpa, "slots " ++ id_b ++ " 2 5-6\n"));
    try testing.expect(!try table.merge(gpa, "slots " ++ id_a ++ " 1 5\n"));
    try testing.expect(table.has(&id_b, 5));
    try testing.expect(try table.merge(gpa, "slots " ++ id_a ++ " 3 5\n"));
    try testing.expect(table.has(&id_a, 5));
    try testing.expect(table.has(&id_b, 6));

    try testing.expect(try table.merge(gpa, group_a));
    const group = &table.groups.items[table.find(&id_a).?];
    // The servers and the leader change apart from each other
    try testing.expect(try table.merge(gpa, "group " ++ id_a ++ " 0 4 1 \n"));
    try testing.expectEqualStrings("10.0.0.1", group.leading().?.host);
    try testing.expect(try table.merge(gpa, "group " ++ id_a ++ " 8 2 2 3 3=10.0.0.3:1@2\n"));
    try testing.expectEqual(4, group.term);
    // The one that led is gone, so any other has to do
    try testing.expectEqualStrings("10.0.0.3", group.leading().?.host);
    try testing.expect(!try table.merge(gpa, group_a));
}

test "facts that are none change nothing" {
    var table: Table = .{};
    defer table.deinit(gpa);
    const facts = cluster_line ++ group_a ++ "slots " ++ id_a ++ " 1 0-16383\n";
    _ = try table.merge(gpa, facts);
    const news = group_b ++ "slots " ++ id_b ++ " 2 7\n";
    for ([_][]const u8{
        "\n",                              "slot " ++ id_b ++ " 3 7\n",
        "slots",                           "slots " ++ id_b ++ " 3\n",
        "slots " ++ id_b ++ " 3 \n",       "slots " ++ id_b ++ " 0 7\n",
        "slots " ++ id_b ++ " 3 9-8\n",    "slots " ++ id_b ++ " 3 16384\n",
        "slots " ++ id_b ++ " 3 7  8\n",   "slots " ++ id_b ++ " +3 7\n",
        "slots " ++ id_b[1..] ++ " 3 7\n", "slots " ++ idOf('B') ++ " 3 7\n",
        "slots " ++ id_b ++ " 3 -7\n",     "slots " ++ id_b ++ " 281474976710656 7\n",
        "group " ++ id_b ++ " 9 1\n",      "group " ++ id_b ++ " 9 1 5 5 5=a\n",
        "group " ++ id_b ++ " 9 1 5 5\n",  "group " ++ id_b ++ " 0 1 5 5 5=a:1@2\n",
        "cluster\n",                       "cluster " ++ idOf('1') ++ " \n",
    }) |wrong| {
        const text = try std.mem.concat(gpa, u8, &.{ news, wrong, news });
        defer gpa.free(text);
        try testing.expectError(error.InvalidFacts, table.merge(gpa, text));
    }
    const other = news ++ "cluster " ++ idOf('2') ++ "\n";
    try testing.expectError(error.OtherCluster, table.merge(gpa, other));
    try expectText(facts, &table);
}

test "a table takes only so many groups" {
    var table: Table = .{};
    defer table.deinit(gpa);
    var text: std.ArrayList(u8) = .empty;
    defer text.deinit(gpa);
    for (0..table_mod.groups_max + 1) |number| {
        try text.print(gpa, "slots {x:0>40} 1 {d}\n", .{ number, number });
    }
    try testing.expectError(error.TooManyGroups, table.merge(gpa, text.items));
    try testing.expectEqual(0, table.groups.items.len);
    // Those that are known count once
    const last_line = std.mem.findScalarLast(u8, text.items[0 .. text.items.len - 1], '\n').? + 1;
    for (0..2) |_| _ = try table.merge(gpa, text.items[0..last_line]);
    try testing.expectError(error.TooManyGroups, table.merge(gpa, text.items[last_line..]));
    try testing.expect(try table.merge(gpa, "slots " ++ @as(Id, @splat('0')) ++ " 2 9\n"));
}

/// Groups that give each other slots and tell each other of it, but not all and not in order.
const World = struct {
    const count = 4;
    const ids: [count]Id = .{ id_a, id_b, id_c, idOf('d') };

    random: std.Random,
    tables: [count]Table = @splat(.{}),
    /// What was said and may still come, more than once too.
    messages: std.ArrayList([]const u8) = .empty,

    fn deinit(self: *World) void {
        for (&self.tables) |*table| table.deinit(gpa);
        for (self.messages.items) |message| gpa.free(message);
        self.messages.deinit(gpa);
    }

    fn say(self: *World, from: usize) !void {
        var writer: Io.Writer.Allocating = .init(gpa);
        errdefer writer.deinit();
        try self.tables[from].write(&writer.writer);
        try self.messages.append(gpa, try writer.toOwnedSlice());
    }

    /// Every slot has one owner, and nobody else believes that it is the owner.
    fn check(self: *World) !void {
        for (0..table_mod.slot_count) |slot| {
            var owner_count: usize = 0;
            for (&self.tables, &ids) |*table, *id| {
                owner_count += @intFromBool(table.has(id, @intCast(slot)));
            }
            // While nobody has told the new owner yet there is none
            try testing.expect(owner_count <= 1);
        }
    }

    fn step(self: *World) !void {
        const own = self.random.uintLessThan(usize, count);
        const table = &self.tables[own];
        var line_buffer: [128]u8 = undefined;
        switch (self.random.uintLessThan(u32, 4)) {
            0 => {
                const first = self.random.uintLessThan(usize, table_mod.slot_count);
                const end = first + self.random.uintLessThan(usize, 3000);
                const other = self.random.uintLessThan(usize, count);
                for (first..@min(end, table_mod.slot_count)) |place| {
                    if (!table.has(&ids[own], @intCast(place))) continue;
                    const line = try std.fmt.bufPrint(&line_buffer, "slots {s} {d} {d}\n", .{
                        ids[other], table.owners[place].epoch + 1, place,
                    });
                    _ = try table.merge(gpa, line);
                }
            },
            1 => try self.say(own),
            else => {
                if (self.messages.items.len == 0) return;
                const place = self.random.uintLessThan(usize, self.messages.items.len);
                _ = try table.merge(gpa, self.messages.items[place]);
            },
        }
    }
};

test "groups that hear of everything at some time all know the same" {
    for (0..8) |seed| {
        var prng: std.Random.DefaultPrng = .init(seed);
        var world: World = .{ .random = prng.random() };
        defer world.deinit();
        _ = try world.tables[0].merge(gpa, cluster_line ++ "slots " ++ id_a ++ " 1 0-16383\n");
        for (0..300) |_| try world.step();
        try world.check();
        for (0..World.count) |own| try world.say(own);
        for (&world.tables) |*table| {
            world.random.shuffle([]const u8, world.messages.items);
            for (world.messages.items) |message| _ = try table.merge(gpa, message);
        }
        try world.check();
        var writer: Io.Writer.Allocating = .init(gpa);
        defer writer.deinit();
        try world.tables[0].write(&writer.writer);
        for (world.tables[1..]) |*table| {
            var other: Io.Writer.Allocating = .init(gpa);
            defer other.deinit();
            try table.write(&other.writer);
            try testing.expectEqualStrings(writer.written(), other.written());
        }
        for (0..table_mod.slot_count) |slot| {
            try testing.expect(world.tables[0].ownerOf(@intCast(slot)) != null);
        }
    }
}

test "news are what a table does not have, and as good as all facts" {
    var table: Table = .{};
    defer table.deinit(gpa);
    const known = "cluster " ++ id_a ++ "\n" ++ group_a ++ "slots " ++ id_a ++ " 3 0-9 20-29\n";
    _ = try table.merge(gpa, known);
    try expectNews(&table, known, "");
    // Slots that have an older owner, others that have a newer one, and some that have none
    try expectNews(&table, "slots " ++ id_b ++ " 4 5-24\n", "slots " ++ id_b ++ " 4 5-24\n");
    try expectNews(&table, "slots " ++ id_b ++ " 2 5-24 26 40\n", "slots " ++ id_b ++
        " 2 10-19 40\n");
    try expectNews(&table, "cluster " ++ id_a ++ "\n" ++ group_a ++ group_b, group_b);
    try expectNews(&table, "slots " ++ id_a ++ " 3 0-9 20-29\n" ++ group_a, "");
}

fn expectNews(table: *const Table, facts: []const u8, news: []const u8) !void {
    var text: std.Io.Writer.Allocating = .init(gpa);
    defer text.deinit();
    try table.writeNews(facts, &text.writer);
    try testing.expectEqualStrings(news, text.written());
}

test "a group that is gone can come back" {
    var table: Table = .{};
    defer table.deinit(gpa);
    try testing.expect(try table.merge(gpa, cluster_line ++ group_a ++ group_b));
    const gone = "group " ++ id_b ++ " 10 1 5 \n";
    var news: Io.Writer.Allocating = .init(gpa);
    defer news.deinit();
    try table.writeNews(gone, &news.writer);
    try testing.expectEqualStrings(gone, news.written());
    try testing.expect(try table.merge(gpa, gone));
    const group = &table.groups.items[table.find(&id_b).?];
    try testing.expect(group.isGone() and !table.groups.items[table.find(&id_a).?].isGone());
    try testing.expectEqual(null, group.leading());
    try expectText(cluster_line ++ group_a ++ gone, &table);
    // What was known before is older
    try testing.expect(!try table.merge(gpa, group_b));
    try testing.expect(group.isGone());
    const back = "group " ++ id_b ++ " 11 1 5 5 5=10.0.0.5:6379@16379\n";
    try testing.expect(try table.merge(gpa, back));
    try testing.expect(!group.isGone());
}
