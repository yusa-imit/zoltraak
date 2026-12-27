//! The server on a disk that is a model, so that its power can go off.
//!
//!     power-server --dir DIR/data OPTIONS...
//!
//! When a line with a number comes in, the power goes off at once: `DIR/next/data` gets what may
//! be on the disk then (`power_cut` of strata), and the server ends. Of what no sync had covered,
//! each sector and name is there or not, as the number says.
//!
//! The model hears of all changes of files, one after the other, whichever task makes them. The
//! files are changed as usual, but not synced, which would only take time.

const std = @import("std");
const strata = @import("strata");
const zoltraak = @import("zoltraak");

const Disk = strata.testing.power_cut.Disk;
const Dir = Io.Dir;
const File = Io.File;
const Io = std.Io;

/// What does the work. All others get one that tells the model too.
var inner: Io = undefined;
var disk: Disk = undefined;
/// For whoever changes a file or the model.
var mutex: Io.Mutex = .init;

const gpa = std.heap.smp_allocator;

pub fn main(init: std.process.Init) !void {
    inner = init.io;
    const args = try init.minimal.args.toSlice(init.arena.allocator());
    const path = for (args[0 .. args.len - 1], args[1..]) |name, value| {
        if (std.mem.eql(u8, name, "--dir")) break value;
    } else return error.Usage;
    disk.init(gpa);
    {
        const data = try Dir.cwd().openDir(inner, path, .{ .iterate = true });
        defer data.close(inner);
        try disk.adopt_tree(inner, data, "data");
    }
    const parent = try Dir.cwd().openDir(inner, std.fs.path.dirname(path) orelse ".", .{});
    const thread = try std.Thread.spawn(.{}, awaitCut, .{parent});
    thread.detach();

    const vtable = try init.arena.allocator().create(Io.VTable);
    vtable.* = inner.vtable.*;
    inline for (@typeInfo(hooks).@"struct".decl_names) |name| {
        @field(vtable, name) = @field(hooks, name);
    }
    var changed = init;
    changed.io = .{ .userdata = inner.userdata, .vtable = vtable };
    return zoltraak.main(changed);
}

fn awaitCut(parent: Dir) void {
    var line: [32]u8 = undefined;
    const len = std.c.read(std.c.STDIN_FILENO, &line, line.len);
    if (len <= 0) return; // Whoever has started this is gone.
    const text = std.mem.trim(u8, line[0..@intCast(len)], "\n");
    const seed = std.fmt.parseInt(u64, text, 10) catch @panic("the seed is no number");
    lock(); // For good
    survive(parent, seed) catch |err| std.debug.panic("could not cut the power: {t}", .{err});
    std.c._exit(0);
}

fn survive(parent: Dir, seed: u64) !void {
    var prng = std.Random.DefaultPrng.init(seed);
    const out = try parent.createDirPathOpen(inner, "next", .{});
    const random = prng.random();
    try disk.survive(inner, out, switch (random.uintLessThan(u32, 8)) {
        0 => .nothing,
        1, 2 => .everything,
        else => .{ .random = .{
            .source = random,
            .stale = random.boolean(),
            .only = null,
        } },
    });
}

fn lock() void {
    mutex.lockUncancelable(inner);
}

fn unlock() void {
    mutex.unlock(inner);
}

/// The name of `path` in its directory, and which one that is.
const Place = struct {
    directory: File.INode,
    name: []const u8,

    fn of(dir: Dir, path: []const u8) Place {
        const parent = std.fs.path.dirname(path) orelse ".";
        const stat = dir.statFile(inner, parent, .{}) catch |err|
            std.debug.panic("no directory for {s}: {t}", .{ path, err });
        return .{ .directory = stat.inode, .name = std.fs.path.basename(path) };
    }
};

fn inodeOf(file: File) File.INode {
    const stat = file.stat(inner) catch |err| std.debug.panic("a file without a stat: {t}", .{err});
    return stat.inode;
}

/// Tell the model of the first `len` bytes of these.
fn noteWrite(
    file: File,
    offset: u64,
    header: []const u8,
    data: []const []const u8,
    splat: usize,
    len: usize,
) void {
    const bytes = gpa.alloc(u8, len) catch @panic("out of memory");
    defer gpa.free(bytes);
    var writer: Io.Writer = .fixed(bytes);
    // What is longer has not been written
    writer.writeAll(header) catch {};
    for (data[0 .. data.len - 1]) |part| writer.writeAll(part) catch {};
    for (0..splat) |_| writer.writeAll(data[data.len - 1]) catch break;
    std.debug.assert(writer.end == len);
    disk.wrote(inodeOf(file), offset, bytes, &.{}, len);
}

/// What takes the place of a function of the `Io` with the same name.
const hooks = struct {
    pub fn dirCreateDir(
        userdata: ?*anyopaque,
        dir: Dir,
        path: []const u8,
        permissions: Dir.Permissions,
    ) Dir.CreateDirError!void {
        lock();
        defer unlock();
        try inner.vtable.dirCreateDir(userdata, dir, path, permissions);
        const place: Place = .of(dir, path);
        const stat = dir.statFile(inner, path, .{}) catch unreachable;
        disk.created_dir(place.directory, place.name, stat.inode);
    }

    pub fn dirCreateDirPath(
        userdata: ?*anyopaque,
        dir: Dir,
        path: []const u8,
        permissions: Dir.Permissions,
    ) Dir.CreateDirPathError!Dir.CreatePathStatus {
        var status: Dir.CreatePathStatus = .existed;
        var parts = std.fs.path.componentIterator(path);
        while (parts.next()) |part| {
            if (dirCreateDir(userdata, dir, part.path, permissions)) {
                status = .created;
            } else |err| if (err != error.PathAlreadyExists) return err;
        }
        return status;
    }

    pub fn dirCreateDirPathOpen(
        userdata: ?*anyopaque,
        dir: Dir,
        path: []const u8,
        permissions: Dir.Permissions,
        options: Dir.OpenOptions,
    ) Dir.CreateDirPathOpenError!Dir {
        _ = try dirCreateDirPath(userdata, dir, path, permissions);
        return inner.vtable.dirOpenDir(userdata, dir, path, options);
    }

    pub fn dirCreateFile(
        userdata: ?*anyopaque,
        dir: Dir,
        path: []const u8,
        options: Dir.CreateFileOptions,
    ) File.OpenError!File {
        lock();
        defer unlock();
        const file = try inner.vtable.dirCreateFile(userdata, dir, path, options);
        const place: Place = .of(dir, path);
        const inode = inodeOf(file);
        disk.created(place.directory, place.name, inode);
        if (options.truncate) disk.resized(inode, 0);
        return file;
    }

    pub fn dirDeleteFile(
        userdata: ?*anyopaque,
        dir: Dir,
        path: []const u8,
    ) Dir.DeleteFileError!void {
        lock();
        defer unlock();
        try inner.vtable.dirDeleteFile(userdata, dir, path);
        const place: Place = .of(dir, path);
        disk.deleted(place.directory, place.name);
    }

    pub fn dirDeleteDir(
        userdata: ?*anyopaque,
        dir: Dir,
        path: []const u8,
    ) Dir.DeleteDirError!void {
        lock();
        defer unlock();
        try inner.vtable.dirDeleteDir(userdata, dir, path);
        const place: Place = .of(dir, path);
        disk.deleted(place.directory, place.name);
    }

    pub fn dirRename(
        userdata: ?*anyopaque,
        old_dir: Dir,
        old_path: []const u8,
        new_dir: Dir,
        new_path: []const u8,
    ) Dir.RenameError!void {
        lock();
        defer unlock();
        try inner.vtable.dirRename(userdata, old_dir, old_path, new_dir, new_path);
        const old: Place = .of(old_dir, old_path);
        const new: Place = .of(new_dir, new_path);
        disk.renamed(old.directory, old.name, new.directory, new.name);
    }

    pub fn fileWritePositional(
        userdata: ?*anyopaque,
        file: File,
        header: []const u8,
        data: []const []const u8,
        splat: usize,
        offset: u64,
    ) File.WritePositionalError!usize {
        lock();
        defer unlock();
        const len = try inner.vtable.fileWritePositional(
            userdata,
            file,
            header,
            data,
            splat,
            offset,
        );
        noteWrite(file, offset, header, data, splat, len);
        return len;
    }

    pub fn operate(
        userdata: ?*anyopaque,
        operation: Io.Operation,
    ) Io.Cancelable!Io.Operation.Result {
        const write = switch (operation) {
            .file_write_streaming => |write| write,
            else => return inner.vtable.operate(userdata, operation),
        };
        // No file, such as standard error
        const offset = std.c.lseek(write.file.handle, 0, std.c.SEEK.CUR);
        if (offset < 0) return inner.vtable.operate(userdata, operation);
        lock();
        defer unlock();
        const result = try inner.vtable.operate(userdata, operation);
        const len = result.file_write_streaming catch return result;
        const at: u64 = @intCast(offset);
        noteWrite(write.file, at, write.header, write.data, write.splat, len);
        return result;
    }

    pub fn fileWriteFileStreaming(
        _: ?*anyopaque,
        _: File,
        _: []const u8,
        _: *File.Reader,
        _: Io.Limit,
    ) File.Writer.WriteFileError!usize {
        return error.Unimplemented; // Then the caller reads and writes.
    }

    pub fn fileWriteFilePositional(
        _: ?*anyopaque,
        _: File,
        _: []const u8,
        _: *File.Reader,
        _: Io.Limit,
        _: u64,
    ) File.WriteFilePositionalError!usize {
        return error.Unimplemented;
    }

    pub fn fileSetLength(
        userdata: ?*anyopaque,
        file: File,
        length: u64,
    ) File.SetLengthError!void {
        lock();
        defer unlock();
        try inner.vtable.fileSetLength(userdata, file, length);
        disk.resized(inodeOf(file), length);
    }

    pub fn fileSync(_: ?*anyopaque, file: File) File.SyncError!void {
        lock();
        defer unlock();
        disk.synced(inodeOf(file));
    }
};
