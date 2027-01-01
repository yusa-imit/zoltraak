//! The clients that are connected: what they are called, who they are, and how they get replies.
//!
//! Every function takes the lock of its own, as a client may come and go while a command runs.
//! Allocation: what is kept belongs to the registry.

const std = @import("std");
const acl = @import("acl.zig");
const clock = @import("../utils/clock.zig");
const CommandTurn = @import("command_turn.zig").CommandTurn;

const Allocator = std.mem.Allocator;
const Io = std.Io;
const testing = std.testing;

pub const RespProtocol = enum(u8) { RESP2 = 2, RESP3 = 3 };

/// What a client is, for CLIENT LIST TYPE and CLIENT KILL TYPE.
pub const Kind = enum {
    normal,
    master,
    replica,
    pubsub,

    pub fn parse(name: []const u8) ?Kind {
        if (std.ascii.eqlIgnoreCase(name, "slave")) return .replica;
        for (std.enums.values(Kind)) |kind| {
            if (std.ascii.eqlIgnoreCase(name, @tagName(kind))) return kind;
        }
        return null;
    }
};

/// What CLIENT REPLY has said.
const Silence = enum {
    none,
    /// The next command gets no reply.
    from_next,
    /// This command gets no reply.
    now,
    /// None gets one until CLIENT REPLY ON.
    always,
};

pub const Client = struct {
    id: u64,
    /// Empty if it has none.
    name: []const u8 = "",
    lib_name: []const u8 = "",
    lib_ver: []const u8 = "",
    addr: []const u8,
    laddr: []const u8,
    fd: i32,
    /// Whether it is on the same machine as the server.
    is_local: bool = false,
    /// Whether it came through a file, without the network.
    is_from_file: bool = false,
    connected_ms: i64,
    last_command_ms: i64,
    /// A name from the table of commands.
    last_command: []const u8 = "NULL",
    /// The link of a replica to its primary.
    is_primary: bool = false,
    /// The link of a replica to this server.
    is_replica: bool = false,
    /// Another client has ended it. It is gone for all, though its connection may not know yet.
    has_ended: bool = false,
    protocol: RespProtocol = .RESP2,
    silence: Silence = .none,
    is_kept_from_eviction: bool = false,
    leaves_no_touch: bool = false,
    /// READONLY: data from a server that does not lead is good enough.
    reads_old_data: bool = false,
    is_monitoring: bool = false,
    /// Replication offset after the last write of the client, for WAIT.
    repl_offset: i64 = 0,
    /// Who the commands come from. Null is the default user.
    user: ?*acl.User = null,
    /// Whether the client may go on when the default user needs a password.
    is_logged_in: bool = true,
    selected_db: u16 = 0,
    /// To how many channels, patterns and shard channels it listens.
    sub_count: u32 = 0,
    psub_count: u32 = 0,
    ssub_count: u32 = 0,
    /// Number of commands in its MULTI block, or -1 outside of one.
    multi_count: i32 = -1,
    watch_count: u32 = 0,
    /// Lines of MONITOR that it has not got yet.
    pushes: std.ArrayList([]u8) = .empty,

    fn deinit(self: *Client, gpa: Allocator) void {
        for ([_][]const u8{ self.name, self.lib_name, self.lib_ver }) |text| gpa.free(text);
        for ([_][]const u8{ self.addr, self.laddr }) |text| gpa.free(text);
        for (self.pushes.items) |push| gpa.free(push);
        self.pushes.deinit(gpa);
    }

    pub fn username(self: *const Client) []const u8 {
        return if (self.user) |user| user.name else acl.default_name;
    }

    /// Whether the client gets messages that others publish.
    pub fn listens(self: *const Client) bool {
        return self.sub_count + self.psub_count + self.ssub_count > 0;
    }

    pub fn kind(self: *const Client) Kind {
        if (self.is_primary) return .master;
        if (self.is_replica) return .replica;
        return if (self.listens()) .pubsub else .normal;
    }
};

/// Stands for a client that is not connected any more.
const gone: Client = .{
    .id = 0,
    .addr = "",
    .laddr = "",
    .fd = -1,
    .connected_ms = 0,
    .last_command_ms = 0,
};

/// What a line of CLIENT LIST tells that the registry does not know.
pub const Details = struct {
    is_blocked: bool = false,
    is_tracking: bool = false,
    is_broadcast: bool = false,
    has_broken_redirect: bool = false,
    /// Who is told instead when a key changes: 0 is nobody, and -1 is that the client tracks none.
    redirect: i64 = -1,
};

pub const Text = enum { name, lib_name, lib_ver };

/// Which commands CLIENT PAUSE holds back.
pub const Pause = enum { none, writes, all };

pub const ClientRegistry = struct {
    allocator: Allocator,
    io: Io,
    mutex: Io.Mutex = .init,
    clients: std.AutoArrayHashMapUnmanaged(u64, Client) = .empty,
    /// Where the client is in `clients` that was looked for last. A command looks for its client
    /// again and again.
    last_index: usize = 0,
    next_id: u64 = 1,
    /// Marked by CLIENT KILL, until the server has ended their connections.
    killed_clients: std.AutoHashMap(u64, void),
    /// The clients that have got lines of MONITOR since they were last asked for theirs. Some may
    /// be gone by now.
    push_targets: std.ArrayList(u64) = .empty,
    monitor_count: u32 = 0,
    /// Where commands wait. Null outside a server.
    turn: ?*CommandTurn = null,
    pause: Pause = .none,
    /// By the clock that does not stop or jump.
    pause_end_ms: i64 = 0,
    pause_changed: Io.Condition = .init,
    /// Whether a failover holds back what writes.
    is_failing_over: bool = false,

    pub fn init(allocator: Allocator, io: Io) ClientRegistry {
        return .{
            .allocator = allocator,
            .io = io,
            .killed_clients = .init(allocator),
        };
    }

    pub fn deinit(self: *ClientRegistry) void {
        for (self.clients.values()) |*client| client.deinit(self.allocator);
        self.clients.deinit(self.allocator);
        self.killed_clients.deinit();
        self.push_targets.deinit(self.allocator);
    }

    fn lock(self: *ClientRegistry) void {
        self.mutex.lockUncancelable(self.io);
    }

    fn unlock(self: *ClientRegistry) void {
        self.mutex.unlock(self.io);
    }

    // Coming and going

    /// Returns the ID of the new client.
    pub fn registerClient(
        self: *ClientRegistry,
        addr: []const u8,
        fd: i32,
        laddr: []const u8,
    ) !u64 {
        self.lock();
        defer self.unlock();
        const now_ms = clock.awake_ms(self.io);
        const kept_addr = try self.allocator.dupe(u8, addr);
        errdefer self.allocator.free(kept_addr);
        const kept_laddr = try self.allocator.dupe(u8, laddr);
        errdefer self.allocator.free(kept_laddr);
        const id = self.next_id;
        try self.clients.putNoClobber(self.allocator, id, .{
            .id = id,
            .addr = kept_addr,
            .laddr = kept_laddr,
            .fd = fd,
            .connected_ms = now_ms,
            .last_command_ms = now_ms,
        });
        self.next_id += 1;
        return id;
    }

    /// Register the link of a replica to its primary. Nobody logs in on it, so its commands are
    /// exempt from the AUTH and ACL checks.
    pub fn registerPrimaryLink(
        self: *ClientRegistry,
        addr: []const u8,
        fd: i32,
        laddr: []const u8,
    ) !u64 {
        const id = try self.registerClient(addr, fd, laddr);
        self.lock();
        defer self.unlock();
        self.clientOf(id).?.is_primary = true;
        return id;
    }

    pub fn unregisterClient(self: *ClientRegistry, client_id: u64) void {
        self.lock();
        defer self.unlock();
        _ = self.killed_clients.remove(client_id);
        const index = self.clients.getIndex(client_id) orelse return;
        const client = &self.clients.values()[index];
        if (client.is_monitoring) self.monitor_count -= 1;
        client.deinit(self.allocator);
        self.clients.swapRemoveAt(index);
    }

    pub fn count(self: *ClientRegistry) usize {
        self.lock();
        defer self.unlock();
        return self.clients.count();
    }

    pub fn countWithoutReplicas(self: *ClientRegistry) usize {
        self.lock();
        defer self.unlock();
        var found: usize = 0;
        for (self.clients.values()) |*client| found += @intFromBool(!client.is_replica);
        return found;
    }

    pub fn contains(self: *ClientRegistry, client_id: u64) bool {
        self.lock();
        defer self.unlock();
        return self.clients.contains(client_id);
    }

    // What is known of a client

    fn clientOf(self: *ClientRegistry, client_id: u64) ?*Client {
        const ids = self.clients.keys();
        if (self.last_index >= ids.len or ids[self.last_index] != client_id) {
            self.last_index = self.clients.getIndex(client_id) orelse return null;
        }
        return &self.clients.values()[self.last_index];
    }

    fn field(
        self: *ClientRegistry,
        client_id: u64,
        comptime name: []const u8,
    ) @FieldType(Client, name) {
        self.lock();
        defer self.unlock();
        return @field(self.clientOf(client_id) orelse &gone, name);
    }

    fn setField(
        self: *ClientRegistry,
        client_id: u64,
        comptime name: []const u8,
        value: @FieldType(Client, name),
    ) void {
        self.lock();
        defer self.unlock();
        if (self.clientOf(client_id)) |client| @field(client, name) = value;
    }

    pub fn setProtocol(self: *ClientRegistry, client_id: u64, protocol: RespProtocol) void {
        self.setField(client_id, "protocol", protocol);
    }

    pub fn getProtocol(self: *ClientRegistry, client_id: u64) RespProtocol {
        return self.field(client_id, "protocol");
    }

    pub fn setSelectedDb(self: *ClientRegistry, client_id: u64, database: u16) void {
        self.setField(client_id, "selected_db", database);
    }

    pub fn getSelectedDb(self: *ClientRegistry, client_id: u64) u16 {
        return self.field(client_id, "selected_db");
    }

    pub fn setNoEvict(self: *ClientRegistry, client_id: u64, is_on: bool) void {
        self.setField(client_id, "is_kept_from_eviction", is_on);
    }

    pub fn setNoTouch(self: *ClientRegistry, client_id: u64, is_on: bool) void {
        self.setField(client_id, "leaves_no_touch", is_on);
    }

    pub fn leavesNoTouch(self: *ClientRegistry, client_id: u64) bool {
        return self.field(client_id, "leaves_no_touch");
    }

    pub fn setReadsOldData(self: *ClientRegistry, client_id: u64, is_on: bool) void {
        self.setField(client_id, "reads_old_data", is_on);
    }

    pub fn readsOldData(self: *ClientRegistry, client_id: u64) bool {
        return self.field(client_id, "reads_old_data");
    }

    pub fn isPrimaryLink(self: *ClientRegistry, client_id: u64) bool {
        return self.field(client_id, "is_primary");
    }

    pub fn updateClientReplOffset(self: *ClientRegistry, client_id: u64, offset: i64) void {
        self.setField(client_id, "repl_offset", offset);
    }

    pub fn getClientReplOffset(self: *ClientRegistry, client_id: u64) i64 {
        return self.field(client_id, "repl_offset");
    }

    pub fn updateSubCounts(
        self: *ClientRegistry,
        client_id: u64,
        sub: u32,
        psub: u32,
        ssub: u32,
    ) void {
        self.lock();
        defer self.unlock();
        const client = self.clientOf(client_id) orelse return;
        client.sub_count = sub;
        client.psub_count = psub;
        client.ssub_count = ssub;
    }

    pub fn updateTxCounts(self: *ClientRegistry, client_id: u64, multi: i32, watch: u32) void {
        self.lock();
        defer self.unlock();
        const client = self.clientOf(client_id) orelse return;
        client.multi_count = multi;
        client.watch_count = watch;
    }

    pub fn listens(self: *ClientRegistry, client_id: u64) bool {
        self.lock();
        defer self.unlock();
        return if (self.clientOf(client_id)) |client| client.listens() else false;
    }

    /// Whether the client gets messages that it has asked for once, so it need not send anything.
    pub fn onlyReceives(self: *ClientRegistry, client_id: u64) bool {
        self.lock();
        defer self.unlock();
        const client = self.clientOf(client_id) orelse return false;
        return client.listens() or client.is_monitoring;
    }

    /// A client has sent a command. `name` is from the table of commands.
    pub fn noteCommand(
        self: *ClientRegistry,
        client_id: u64,
        name: []const u8,
        awake_ms: i64,
    ) void {
        self.lock();
        defer self.unlock();
        const client = self.clientOf(client_id) orelse return;
        client.last_command = name;
        client.last_command_ms = awake_ms;
    }

    pub fn setText(self: *ClientRegistry, client_id: u64, which: Text, text: []const u8) !void {
        self.lock();
        defer self.unlock();
        const client = self.clientOf(client_id) orelse return;
        const place = switch (which) {
            inline else => |tag| &@field(client, @tagName(tag)),
        };
        const kept = try self.allocator.dupe(u8, text);
        self.allocator.free(place.*);
        place.* = kept;
    }

    pub fn setClientName(self: *ClientRegistry, client_id: u64, name: []const u8) !void {
        return self.setText(client_id, .name, name);
    }

    /// Empty if it has none.
    pub fn nameOf(self: *ClientRegistry, arena: Allocator, client_id: u64) ![]const u8 {
        self.lock();
        defer self.unlock();
        const client = self.clientOf(client_id) orelse return "";
        return arena.dupe(u8, client.name);
    }

    /// Where the client comes from, like `127.0.0.1:12345`.
    pub fn addressOf(self: *ClientRegistry, arena: Allocator, client_id: u64) ![]const u8 {
        self.lock();
        defer self.unlock();
        const client = self.clientOf(client_id) orelse return "unknown";
        return arena.dupe(u8, client.addr);
    }

    /// Where the client has found this server.
    pub fn ownAddressOf(self: *ClientRegistry, arena: Allocator, client_id: u64) ![]const u8 {
        self.lock();
        defer self.unlock();
        const client = self.clientOf(client_id) orelse return "";
        return arena.dupe(u8, client.laddr);
    }

    // Users

    pub const Account = struct { user: ?*acl.User, is_logged_in: bool, is_primary: bool };

    pub fn accountOf(self: *ClientRegistry, client_id: u64) Account {
        self.lock();
        defer self.unlock();
        const client = self.clientOf(client_id) orelse
            return .{ .user = null, .is_logged_in = true, .is_primary = false };
        return .{
            .user = client.user,
            .is_logged_in = client.is_logged_in,
            .is_primary = client.is_primary,
        };
    }

    pub fn isLocal(self: *ClientRegistry, client_id: u64) bool {
        return self.field(client_id, "is_local");
    }

    pub fn noteLocal(self: *ClientRegistry, client_id: u64, is_local: bool) void {
        self.setField(client_id, "is_local", is_local);
    }

    pub fn noteFromFile(self: *ClientRegistry, client_id: u64) void {
        self.setField(client_id, "is_from_file", true);
    }

    /// The commands of a client come from another user now. Null is the default one.
    pub fn logIn(self: *ClientRegistry, client_id: u64, user: ?*acl.User) void {
        self.setAccount(client_id, user, true);
    }

    /// Start again as the default user, who may need a password.
    pub fn logOut(self: *ClientRegistry, client_id: u64, needs_password: bool) void {
        self.setAccount(client_id, null, !needs_password);
    }

    fn setAccount(
        self: *ClientRegistry,
        client_id: u64,
        user: ?*acl.User,
        is_logged_in: bool,
    ) void {
        self.lock();
        defer self.unlock();
        const client = self.clientOf(client_id) orelse return;
        client.user = user;
        client.is_logged_in = is_logged_in;
    }

    /// The clients of a user. Null is the default one.
    pub fn clientsOf(self: *ClientRegistry, arena: Allocator, user: ?*acl.User) ![]const u64 {
        self.lock();
        defer self.unlock();
        var ids: std.ArrayList(u64) = .empty;
        for (self.clients.values()) |*client| {
            if (client.user == user) try ids.append(arena, client.id);
        }
        return ids.items;
    }

    /// End the connections of a user, whom nobody has afterwards.
    pub fn endUser(self: *ClientRegistry, user: *acl.User, caller_id: ?u64) !void {
        self.lock();
        defer self.unlock();
        try self.killed_clients.ensureUnusedCapacity(@intCast(self.clients.count()));
        for (self.clients.values()) |*client| {
            if (client.user != user) continue;
            client.user = null;
            client.is_logged_in = false;
            client.has_ended = client.id != caller_id;
            self.killed_clients.putAssumeCapacity(client.id, {});
        }
    }

    // CLIENT LIST and CLIENT KILL

    /// All clients as they are now, in the order in which they came. The texts are copies.
    pub fn snapshot(self: *ClientRegistry, arena: Allocator) ![]const Client {
        self.lock();
        defer self.unlock();
        var clients: std.ArrayList(Client) = try .initCapacity(arena, self.clients.count());
        for (self.clients.values()) |client| {
            if (!client.has_ended) clients.appendAssumeCapacity(client);
        }
        std.mem.sortUnstable(Client, clients.items, {}, struct {
            fn lessThan(_: void, a: Client, b: Client) bool {
                return a.id < b.id;
            }
        }.lessThan);
        for (clients.items) |*client| {
            inline for (.{ "name", "lib_name", "lib_ver", "addr", "laddr" }) |name| {
                @field(client, name) = try arena.dupe(u8, @field(client, name));
            }
            client.pushes = .empty;
        }
        return clients.items;
    }

    pub fn find(self: *ClientRegistry, arena: Allocator, client_id: u64) !?Client {
        for (try self.snapshot(arena)) |client| if (client.id == client_id) return client;
        return null;
    }

    /// End a client. The caller is there until it has the reply.
    pub fn markClientForKill(self: *ClientRegistry, client_id: u64, caller_id: u64) !void {
        self.lock();
        defer self.unlock();
        const client = self.clientOf(client_id) orelse return;
        try self.killed_clients.put(client_id, {});
        client.has_ended = client_id != caller_id;
    }

    /// Whether `takeKilledClient` or `takePushTarget` has something.
    pub fn hasMessages(self: *ClientRegistry) bool {
        self.lock();
        defer self.unlock();
        return self.killed_clients.count() > 0 or self.push_targets.items.len > 0;
    }

    /// A client that CLIENT KILL has marked and nobody has asked for yet.
    pub fn takeKilledClient(self: *ClientRegistry) ?u64 {
        self.lock();
        defer self.unlock();
        var ids = self.killed_clients.keyIterator();
        const client_id = (ids.next() orelse return null).*;
        _ = self.killed_clients.remove(client_id);
        return client_id;
    }

    pub fn setReplica(self: *ClientRegistry, client_id: u64) void {
        self.lock();
        defer self.unlock();
        if (self.clientOf(client_id)) |client| client.is_replica = true;
    }

    // CLIENT REPLY

    pub fn setSilence(self: *ClientRegistry, client_id: u64, wanted: enum { on, off, skip }) void {
        self.lock();
        defer self.unlock();
        const client = self.clientOf(client_id) orelse return;
        switch (wanted) {
            .on => client.silence = .none,
            .off => client.silence = .always,
            .skip => if (client.silence != .always) {
                client.silence = .from_next;
            },
        }
    }

    /// Whether the client gets no reply to the command that is over now.
    pub fn endReply(self: *ClientRegistry, client_id: u64) bool {
        self.lock();
        defer self.unlock();
        const client = self.clientOf(client_id) orelse return false;
        switch (client.silence) {
            .none => return false,
            .from_next => client.silence = .now,
            .now => client.silence = .none,
            .always => {},
        }
        return true;
    }

    // CLIENT PAUSE

    /// Hold commands back for a while. What has been said before lasts at least as long as it did.
    pub fn pauseClients(self: *ClientRegistry, duration_ms: i64, wanted: Pause) void {
        self.lock();
        defer self.unlock();
        const now_ms = clock.awake_ms(self.io);
        if (self.pause_end_ms <= now_ms) self.pause = .none;
        if (@backingInt(wanted) > @backingInt(self.pause)) self.pause = wanted;
        self.pause_end_ms = @max(self.pause_end_ms, now_ms +| duration_ms);
        self.pause_changed.broadcast(self.io);
    }

    pub fn unpauseClients(self: *ClientRegistry) void {
        self.lock();
        defer self.unlock();
        self.pause = .none;
        self.pause_end_ms = 0;
        self.pause_changed.broadcast(self.io);
    }

    /// Whether a command has to wait now.
    pub fn isPaused(self: *ClientRegistry, is_write: bool) bool {
        self.lock();
        defer self.unlock();
        return self.pauseLeft(is_write) != null;
    }

    /// Hold back what writes until the failover is over, whatever CLIENT UNPAUSE says.
    pub fn noteFailover(self: *ClientRegistry, is_failing_over: bool) void {
        self.lock();
        defer self.unlock();
        self.is_failing_over = is_failing_over;
        self.pause_changed.broadcast(self.io);
    }

    fn pauseLeft(self: *const ClientRegistry, is_write: bool) ?i64 {
        if (self.is_failing_over and is_write) return std.math.maxInt(i32);
        if (self.pause == .none or self.pause == .writes and !is_write) return null;
        const left_ms = self.pause_end_ms -| clock.awake_ms(self.io);
        return if (left_ms > 0) left_ms else null;
    }

    /// Wait until a command need not wait any more.
    pub fn awaitPause(self: *ClientRegistry, is_write: bool) Io.Cancelable!void {
        try self.mutex.lock(self.io);
        defer self.unlock();
        while (self.pauseLeft(is_write)) |left_ms| {
            const timeout: Io.Timeout = .{ .duration = .{
                .raw = .fromMilliseconds(left_ms),
                .clock = .awake,
            } };
            self.pause_changed.waitTimeout(self.io, &self.mutex, timeout) catch |err| switch (err) {
                error.Timeout => {},
                error.Canceled => return error.Canceled,
            };
        }
    }

    // MONITOR

    pub fn setMonitorMode(self: *ClientRegistry, client_id: u64, is_on: bool) void {
        self.lock();
        defer self.unlock();
        const client = self.clientOf(client_id) orelse return;
        if (client.is_monitoring == is_on) return;
        client.is_monitoring = is_on;
        if (is_on) self.monitor_count += 1 else self.monitor_count -= 1;
    }

    pub fn hasMonitors(self: *ClientRegistry) bool {
        self.lock();
        defer self.unlock();
        return self.monitor_count > 0;
    }

    /// Give a line to all clients that monitor.
    pub fn pushToMonitors(self: *ClientRegistry, line: []const u8) !void {
        self.lock();
        defer self.unlock();
        const gpa = self.allocator;
        for (self.clients.values()) |*client| {
            if (!client.is_monitoring) continue;
            const copy = try gpa.dupe(u8, line);
            errdefer gpa.free(copy);
            if (client.pushes.items.len == 0) try self.push_targets.append(gpa, client.id);
            try client.pushes.append(gpa, copy);
        }
    }

    /// A client that has got lines since it was last asked for them, if there is any.
    pub fn takePushTarget(self: *ClientRegistry) ?u64 {
        self.lock();
        defer self.unlock();
        return self.push_targets.pop();
    }

    /// The lines that a client has got. The caller frees them with the allocator of the registry.
    pub fn takePushes(self: *ClientRegistry, client_id: u64) ?[][]u8 {
        self.lock();
        defer self.unlock();
        const client = self.clientOf(client_id) orelse return null;
        return client.pushes.toOwnedSlice(self.allocator) catch null;
    }
};

/// A line of CLIENT LIST. What the server does not measure is 0.
pub fn writeLine(writer: *Io.Writer, client: *const Client, details: Details, now_ms: i64) !void {
    try writer.print("id={d} addr={s} laddr={s} fd={d} name={s}", .{
        client.id, client.addr, client.laddr, client.fd, client.name,
    });
    try writer.print(" age={d} idle={d} flags=", .{
        @divFloor(now_ms - client.connected_ms, 1000),
        @divFloor(now_ms - client.last_command_ms, 1000),
    });
    try writeFlags(writer, client, details);
    try writer.print(" db={d} sub={d} psub={d} ssub={d} multi={d} watch={d} qbuf=0 qbuf-free=0 " ++
        "argv-mem=0 multi-mem=0 rbs=0 rbp=0 obl=0 oll=0 omem=0 tot-mem=0 events=r cmd={s} " ++
        "user={s} redir={d} resp={d} lib-name={s} lib-ver={s}", .{
        client.selected_db,           client.sub_count,   client.psub_count,
        client.ssub_count,            client.multi_count, client.watch_count,
        client.last_command,          client.username(),  details.redirect,
        @backingInt(client.protocol), client.lib_name,    client.lib_ver,
    });
}

fn writeFlags(writer: *Io.Writer, client: *const Client, details: Details) !void {
    const flags = [_]struct { bool, u8 }{
        .{ client.is_monitoring, 'O' },
        .{ client.is_replica, 'S' },
        .{ client.is_primary, 'M' },
        .{ client.listens(), 'P' },
        .{ client.multi_count >= 0, 'x' },
        .{ details.is_blocked, 'b' },
        .{ details.is_tracking, 't' },
        .{ details.has_broken_redirect, 'R' },
        .{ details.is_broadcast, 'B' },
        .{ client.is_kept_from_eviction, 'e' },
        .{ client.leaves_no_touch, 'T' },
        .{ client.is_from_file, 'U' },
    };
    var has_any = false;
    for (flags) |flag| if (flag[0]) {
        try writer.writeByte(flag[1]);
        has_any = true;
    };
    if (!has_any) try writer.writeByte('N');
}

test "a client is known until it goes" {
    var registry: ClientRegistry = .init(testing.allocator, testing.io);
    defer registry.deinit();
    const first = try registry.registerClient("1.2.3.4:5", 7, "1.2.3.4:6379");
    const second = try registry.registerPrimaryLink("1.2.3.4:6", 8, "");
    try registry.setClientName(first, "me");
    try registry.setClientName(first, "you");
    registry.setProtocol(first, .RESP3);
    registry.noteCommand(first, "get", 0);
    registry.updateTxCounts(first, 2, 1);

    var arena_state = std.heap.ArenaAllocator.init(testing.allocator);
    defer arena_state.deinit();
    const arena = arena_state.allocator();
    const clients = try registry.snapshot(arena);
    try testing.expectEqual(2, clients.len);
    try testing.expectEqual(.master, clients[1].kind());
    var text: Io.Writer.Allocating = .init(arena);
    try writeLine(&text.writer, &clients[0], .{ .redirect = 0, .is_tracking = true }, 0);
    for ([_][]const u8{
        "id=1 addr=1.2.3.4:5 laddr=1.2.3.4:6379 fd=7 name=you ",
        " flags=xt db=0 ",
        " multi=2 watch=1 ",
        " cmd=get user=default redir=0 resp=3 lib-name= lib-ver=",
    }) |part| try testing.expect(std.mem.find(u8, text.written(), part) != null);

    try testing.expectEqual(.normal, clients[0].kind());
    registry.setReplica(first);
    const replica = (try registry.snapshot(arena))[0];
    try testing.expectEqual(.replica, replica.kind());
    text.clearRetainingCapacity();
    try writeLine(&text.writer, &replica, .{}, 0);
    try testing.expect(std.mem.find(u8, text.written(), " flags=Sx ") != null);

    registry.unregisterClient(first);
    try testing.expectEqual(.RESP2, registry.getProtocol(first));
    try testing.expect(!registry.contains(first) and registry.contains(second));
}

test "a client that wants no replies" {
    var registry: ClientRegistry = .init(testing.allocator, testing.io);
    defer registry.deinit();
    const id = try registry.registerClient("", 0, "");
    try testing.expect(!registry.endReply(id));
    registry.setSilence(id, .skip);
    for ([_]bool{ true, true, false }) |is_silent| {
        try testing.expectEqual(is_silent, registry.endReply(id));
    }
    registry.setSilence(id, .off);
    registry.setSilence(id, .skip);
    for (0..3) |_| try testing.expect(registry.endReply(id));
    registry.setSilence(id, .on);
    try testing.expect(!registry.endReply(id));
}

test "a pause holds back what it is for, as long as the longest one lasts" {
    var registry: ClientRegistry = .init(testing.allocator, testing.io);
    defer registry.deinit();
    registry.pauseClients(60_000, .writes);
    try testing.expect(registry.isPaused(true) and !registry.isPaused(false));
    registry.pauseClients(1, .all);
    registry.pauseClients(1, .writes);
    try testing.expect(registry.isPaused(false));
    registry.unpauseClients();
    try registry.awaitPause(true);
    registry.pauseClients(5, .all);
    try registry.awaitPause(false);
    try testing.expect(!registry.isPaused(true));
}
