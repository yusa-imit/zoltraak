//! The file through which clients of the same machine reach a server without the network. Who may
//! open it is up to the system, by its permissions and those of its folder.
//!
//! Allocation: none.

const std = @import("std");
const builtin = @import("builtin");
const Io = std.Io;
const net = Io.net;

/// The system has a place of this size for the path, and a zero ends it.
const path_len_max = if (builtin.os.tag.isDarwin()) 103 else 107;

pub const Error = error{
    /// Another server answers there.
    FileInUse,
    /// There is a file with that name which no server has made.
    FileIsOther,
    FileNameTooLong,
    FileDenied,
    FileFolderNotFound,
    FileFailed,
} || Io.Cancelable;

/// Wait for clients at `path`. The file of a server that is gone is replaced. `permissions` are as
/// for `chmod`, and 0 leaves them to the system.
pub fn listen(io: Io, path: []const u8, permissions: u9, backlog: u31) Error!net.Server {
    if (path.len > path_len_max) return error.FileNameTooLong;
    const address: net.UnixAddress = .{ .path = path };
    try removeOld(io, &address);
    var server = address.listen(io, .{ .kernel_backlog = backlog }) catch |err| return named(err);
    errdefer close(io, path, &server);
    if (permissions != 0) {
        const wanted: Io.File.Permissions = .fromMode(permissions);
        Io.Dir.cwd().setFilePermissions(io, path, wanted, .{}) catch |err| return named(err);
    }
    return server;
}

/// Nobody finds the file any more.
pub fn close(io: Io, path: []const u8, server: *net.Server) void {
    Io.Dir.cwd().deleteFile(io, path) catch {
        // The next server replaces it.
    };
    server.deinit(io);
}

/// A server that was killed has left its file.
fn removeOld(io: Io, address: *const net.UnixAddress) Error!void {
    const dir = Io.Dir.cwd();
    const stat = dir.statFile(io, address.path, .{ .follow_symlinks = false }) catch |err| {
        return if (err == error.FileNotFound) {} else named(err);
    };
    if (stat.kind != .unix_domain_socket) return error.FileIsOther;
    const stream = address.connect(io) catch |err| switch (err) {
        error.ConnectionRefused => {
            return dir.deleteFile(io, address.path) catch |problem| return named(problem);
        },
        error.WouldBlock => return error.FileInUse, // Many clients wait there
        else => return named(err),
    };
    stream.close(io);
    return error.FileInUse;
}

fn named(err: anytype) Error {
    return switch (@as(anyerror, err)) {
        error.Canceled => error.Canceled,
        error.AccessDenied, error.PermissionDenied => error.FileDenied,
        error.ReadOnlyFileSystem => error.FileDenied,
        error.FileNotFound, error.NotDir => error.FileFolderNotFound,
        error.AddressInUse => error.FileInUse,
        else => error.FileFailed,
    };
}
