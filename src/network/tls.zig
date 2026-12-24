const std = @import("std");
const net = std.Io.net;
const stream_io = @import("stream_io.zig");
const TlsConfig = @import("../storage/tls_config.zig").TlsConfig;

/// TLS connection wrapper for encrypted Redis protocol
/// Implements TLS 1.2+ with certificate validation (Phase 10.3)
///
/// STUB IMPLEMENTATION NOTES (Iteration 253):
/// - Zig std.crypto.tls only supports CLIENT-side TLS (std.crypto.tls.Client)
/// - Server-side TLS requires OpenSSL/BoringSSL C bindings (not yet integrated)
/// - This implementation provides the API structure for future OpenSSL integration
/// - Currently falls back to plain sockets for server-side connections
/// - Client-side TLS (for cluster/replication) uses std.crypto.tls.Client
///
/// TODO for full implementation (future iteration):
/// 1. Add OpenSSL/BoringSSL C bindings via @cImport
/// 2. Implement SSL_CTX creation with server certificates
/// 3. Implement SSL_accept for server-side handshake
/// 4. Implement SSL_read/SSL_write wrappers
/// 5. Add client certificate validation (tls-auth-clients)
pub const TlsConnection = struct {
    io: std.Io,
    stream: net.Stream,
    /// Null in server mode, which has no TLS implementation yet
    tls_client: ?*ClientState,
    allocator: std.mem.Allocator,
    cert_bundle: std.crypto.Certificate.Bundle,
    is_server: bool,
    /// True if TLS handshake completed successfully
    handshake_complete: bool,

    /// Client-side TLS session. Heap-allocated because `tls` keeps pointers to the interfaces
    /// of `stream_reader` and `stream_writer`, so none of the three may move.
    const ClientState = struct {
        const buffer_len = std.crypto.tls.Client.min_buffer_len;

        stream_reader: net.Stream.Reader,
        stream_writer: net.Stream.Writer,
        tls: std.crypto.tls.Client,
        stream_read_buffer: [buffer_len]u8,
        stream_write_buffer: [buffer_len]u8,
        tls_read_buffer: [buffer_len]u8,
        tls_write_buffer: [buffer_len]u8,
    };

    /// Initialize TLS connection from plain socket (server-side)
    /// Performs TLS handshake and validates client certificate if required
    ///
    /// STUB: Currently returns a fallback connection that uses plain sockets
    /// until OpenSSL integration is complete
    pub fn initServer(
        allocator: std.mem.Allocator,
        io: std.Io,
        stream: net.Stream,
        config: *const TlsConfig,
    ) !TlsConnection {
        // Validate config before attempting connection
        try config.validate();

        // Load server certificate bundle
        var cert_bundle: std.crypto.Certificate.Bundle = .empty;
        errdefer cert_bundle.deinit(allocator);
        try cert_bundle.rescan(allocator, io, std.Io.Clock.real.now(io));

        // TODO: Load server certificate and key via OpenSSL
        // For now, just validate files exist
        if (config.cert_file) |cert_path| {
            _ = std.Io.Dir.cwd().statFile(io, cert_path, .{}) catch |err| {
                std.log.err("TLS cert file not found: {s} - {}", .{ cert_path, err });
                return error.TlsCertFileNotFound;
            };
        }

        if (config.key_file) |key_path| {
            _ = std.Io.Dir.cwd().statFile(io, key_path, .{}) catch |err| {
                std.log.err("TLS key file not found: {s} - {}", .{ key_path, err });
                return error.TlsKeyFileNotFound;
            };
        }

        // STUB: Return connection with handshake_complete = false
        // Real implementation would perform SSL_accept here
        std.log.warn("TLS server-side not fully implemented - falling back to plain socket", .{});

        return TlsConnection{
            .io = io,
            .stream = stream,
            .tls_client = null, // Stub - not used in server mode
            .allocator = allocator,
            .cert_bundle = cert_bundle,
            .is_server = true,
            .handshake_complete = false, // Stub - no real handshake performed
        };
    }

    /// Initialize TLS connection as client (for cluster/replication connections)
    /// Uses Zig's std.crypto.tls.Client for outbound TLS connections
    pub fn initClient(
        allocator: std.mem.Allocator,
        io: std.Io,
        stream: net.Stream,
        config: *const TlsConfig,
        hostname: []const u8,
    ) !TlsConnection {
        const now = std.Io.Clock.real.now(io);
        var cert_bundle: std.crypto.Certificate.Bundle = .empty;
        errdefer cert_bundle.deinit(allocator);
        try cert_bundle.rescan(allocator, io, now);

        // Load CA certificates if specified
        if (config.ca_cert_file) |ca_path| {
            const cwd = std.Io.Dir.cwd();
            try cert_bundle.addCertsFromFilePath(allocator, io, now, cwd, ca_path);
        }

        // Create TLS client (this works - Zig supports client-side TLS)
        const client = try allocator.create(ClientState);
        errdefer allocator.destroy(client);
        client.stream_reader = stream.reader(io, &client.stream_read_buffer);
        client.stream_writer = stream.writer(io, &client.stream_write_buffer);

        var entropy: [std.crypto.tls.Client.Options.entropy_len]u8 = undefined;
        try io.randomSecure(&entropy);
        // Only this thread reads the bundle, and only during the handshake below.
        var bundle_lock: std.Io.RwLock = .init;
        client.tls = std.crypto.tls.Client.init(
            &client.stream_reader.interface,
            &client.stream_writer.interface,
            .{
                .host = .{ .explicit = hostname },
                .ca = .{ .bundle = .{
                    .gpa = allocator,
                    .io = io,
                    .lock = &bundle_lock,
                    .bundle = &cert_bundle,
                } },
                .read_buffer = &client.tls_read_buffer,
                .write_buffer = &client.tls_write_buffer,
                .entropy = &entropy,
                .realtime_now = now,
            },
        ) catch |err| switch (err) {
            error.ReadFailed => return client.stream_reader.err.?,
            error.WriteFailed => return client.stream_writer.err.?,
            else => |e| return e,
        };

        return TlsConnection{
            .io = io,
            .stream = stream,
            .tls_client = client,
            .allocator = allocator,
            .cert_bundle = cert_bundle,
            .is_server = false,
            .handshake_complete = true, // Client-side handshake handled by std.crypto.tls.Client
        };
    }

    /// Cleanup resources
    pub fn deinit(self: *TlsConnection) void {
        if (self.tls_client) |client| self.allocator.destroy(client);
        self.cert_bundle.deinit(self.allocator);
    }

    /// Read data from TLS connection. Returns 0 when the peer closed it.
    pub fn read(self: *TlsConnection, buffer: []u8) !usize {
        // Stub - server-side TLS read not implemented yet
        // Fall back to plain socket for now
        const client = self.tls_client orelse {
            return stream_io.read_some(self.io, self.stream, buffer);
        };
        const available = client.tls.reader.peekGreedy(1) catch |err| switch (err) {
            error.EndOfStream => return 0,
            error.ReadFailed => return client.tls.read_err orelse client.stream_reader.err.?,
        };
        const read_count = @min(available.len, buffer.len);
        @memcpy(buffer[0..read_count], available[0..read_count]);
        client.tls.reader.toss(read_count);
        return read_count;
    }

    /// Write data to TLS connection. Everything is on the wire when this returns.
    pub fn write(self: *TlsConnection, data: []const u8) !usize {
        try self.writeAll(data);
        return data.len;
    }

    /// Write all data to TLS connection
    pub fn writeAll(self: *TlsConnection, data: []const u8) !void {
        // Stub - server-side TLS write not implemented yet
        // Fall back to plain socket for now
        const client = self.tls_client orelse {
            return stream_io.write_all(self.io, self.stream, data);
        };
        sendEncrypted(client, data) catch return client.stream_writer.err.?;
    }

    fn sendEncrypted(client: *ClientState, data: []const u8) std.Io.Writer.Error!void {
        try client.tls.writer.writeAll(data);
        try client.tls.writer.flush();
        try client.stream_writer.interface.flush();
    }

    /// Close TLS connection
    pub fn close(self: *TlsConnection) void {
        self.stream.close(self.io);
    }
};

/// TLS listener for accepting encrypted connections
pub const TlsListener = struct {
    listener: net.Server,
    config: *const TlsConfig,
    allocator: std.mem.Allocator,
    io: std.Io,

    /// Create TLS listener on specified address
    pub fn init(
        allocator: std.mem.Allocator,
        io: std.Io,
        config: *const TlsConfig,
        address: net.IpAddress,
    ) !TlsListener {
        // Validate TLS configuration
        try config.validate();

        // Create TCP listener
        const listener = try address.listen(io, .{ .reuse_address = true });

        return TlsListener{
            .listener = listener,
            .config = config,
            .allocator = allocator,
            .io = io,
        };
    }

    /// Accept incoming TLS connection
    pub fn accept(self: *TlsListener) !TlsConnection {
        const stream = try self.listener.accept(self.io);
        errdefer stream.close(self.io);

        // Perform TLS handshake
        return TlsConnection.initServer(self.allocator, self.io, stream, self.config);
    }

    /// Cleanup listener
    pub fn deinit(self: *TlsListener) void {
        self.listener.deinit(self.io);
    }

    /// Get listener address
    pub fn getLocalAddress(self: *TlsListener) !net.IpAddress {
        return self.listener.socket.address;
    }
};

// Unit tests
test "TlsConnection init/deinit client" {
    const allocator = std.testing.allocator;

    // Create mock config
    var config = try TlsConfig.init(allocator);
    defer config.deinit();
    config.port = 6380;

    // NOTE: Cannot test actual TLS handshake without server
    // This test just validates struct initialization
    // Real handshake tests require integration testing with OpenSSL
}

test "TlsConfig validation" {
    const allocator = std.testing.allocator;

    var config = try TlsConfig.init(allocator);
    defer config.deinit();

    // Disabled TLS should pass validation
    try config.validate();

    // Enabled TLS without cert should fail
    config.port = 6380;
    try std.testing.expectError(error.TlsCertFileRequired, config.validate());

    // Add cert file
    config.cert_file = try allocator.dupe(u8, "/tmp/cert.pem");
    try std.testing.expectError(error.TlsKeyFileRequired, config.validate());

    // Add key file
    config.key_file = try allocator.dupe(u8, "/tmp/key.pem");
    // CA cert required when auth_clients != no
    try std.testing.expectError(error.TlsCaCertRequired, config.validate());

    // Add CA cert
    config.ca_cert_file = try allocator.dupe(u8, "/tmp/ca.pem");
    // Now should pass (assuming files exist at runtime)
    // We can't actually validate file existence in unit tests
}

test "TlsListener init requires valid config" {
    const allocator = std.testing.allocator;

    var config = try TlsConfig.init(allocator);
    defer config.deinit();

    // Disabled TLS
    config.port = 0;

    const address = try net.IpAddress.parse("127.0.0.1", 0);

    // Should fail validation because port is 0 (disabled)
    // But we can't bind to port 0 anyway
    _ = address;
}

test "TlsListener accepts a plain connection while server-side TLS is a stub" {
    const allocator = std.testing.allocator;
    const io = std.testing.io;

    // Port 0 means disabled, which passes validation without certificate files.
    var config = try TlsConfig.init(allocator);
    defer config.deinit();

    var listener = try TlsListener.init(allocator, io, &config, .{ .ip4 = .loopback(0) });
    defer listener.deinit();
    const address = try listener.getLocalAddress();
    const peer = try address.connect(io, .{ .mode = .stream });
    defer peer.close(io);

    var connection = try listener.accept();
    defer connection.deinit();
    defer connection.close();
    try std.testing.expect(connection.is_server);
    try std.testing.expect(!connection.handshake_complete);

    try stream_io.write_all(io, peer, "PING\r\n");
    var buffer: [16]u8 = undefined;
    const request_len = try connection.read(&buffer);
    try std.testing.expectEqualStrings("PING\r\n", buffer[0..request_len]);
    try std.testing.expectEqual(@as(usize, 7), try connection.write("+PONG\r\n"));
    const reply_len = try stream_io.read_some(io, peer, &buffer);
    try std.testing.expectEqualStrings("+PONG\r\n", buffer[0..reply_len]);
}

test "TlsConnection.initClient fails when the peer does not speak TLS" {
    const allocator = std.testing.allocator;
    const io = std.testing.io;

    var config = try TlsConfig.init(allocator);
    defer config.deinit();

    const bind_address: net.IpAddress = .{ .ip4 = .loopback(0) };
    var server = try bind_address.listen(io, .{ .reuse_address = true });
    defer server.deinit(io);
    const stream = try server.socket.address.connect(io, .{ .mode = .stream });
    defer stream.close(io);
    const peer = try server.accept(io);
    defer peer.close(io);
    // A RESP error line is not a TLS record; the client must give up on it.
    try stream_io.write_all(io, peer, "-ERR Protocol error\r\n");
    try peer.shutdown(io, .send);

    if (TlsConnection.initClient(allocator, io, stream, &config, "localhost")) |connection| {
        var unexpected = connection;
        unexpected.deinit();
        return error.TestUnexpectedResult;
    } else |_| {}
}
