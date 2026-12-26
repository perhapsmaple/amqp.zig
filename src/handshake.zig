//! Tuning and client properties for the connection handshake.

const std = @import("std");
const builtin = @import("builtin");
const protocol = @import("protocol/spec.zig");
const frame = @import("wire/frame.zig");
const Field = @import("wire/field_table.zig").Field;

pub const product = "amqp.zig";
/// Must match `build.zig.zon`.
pub const version = "0.0.0";
pub const platform = "Zig " ++ builtin.zig_version_string;

/// Used when neither side sets a limit.
pub const default_frame_max = 131072;

pub const Tuning = struct {
    channel_max: u16,
    frame_max: u32,
    heartbeat_s: u16,
};

/// Returns the lower of two limits, where 0 means no limit.
pub fn negotiate(comptime T: type, client: T, server: T) T {
    return if (client == 0 or server == 0) @max(client, server) else @min(client, server);
}

pub const TuneError = error{
    /// The negotiated frame size is below `frame.min_frame_size`.
    FrameMaxTooSmall,
};

/// Negotiates `client`'s limits with the broker's `connection.tune`. In the
/// result, only `heartbeat_s` can be 0, which disables heartbeats.
pub fn tune(client: Tuning, server: protocol.ConnectionTune) TuneError!Tuning {
    var frame_max = negotiate(u32, client.frame_max, server.frame_max);
    if (frame_max == 0) frame_max = default_frame_max;
    if (frame_max < frame.min_frame_size) return error.FrameMaxTooSmall;

    var channel_max = negotiate(u16, client.channel_max, server.channel_max);
    if (channel_max == 0) channel_max = std.math.maxInt(u16);

    return .{
        .channel_max = channel_max,
        .frame_max = frame_max,
        .heartbeat_s = negotiate(u16, client.heartbeat_s, server.heartbeat),
    };
}

/// RabbitMQ extensions this client implements.
pub const capabilities: []const Field = &.{
    .{ .name = "publisher_confirms", .value = .{ .boolean = true } },
    .{ .name = "exchange_exchange_bindings", .value = .{ .boolean = true } },
    .{ .name = "basic.nack", .value = .{ .boolean = true } },
    .{ .name = "consumer_cancel_notify", .value = .{ .boolean = true } },
    .{ .name = "connection.blocked", .value = .{ .boolean = true } },
    .{ .name = "authentication_failure_close", .value = .{ .boolean = true } },
};

pub const max_client_properties = 5;

/// Returns the `client-properties` of `connection.start-ok`, stored in `buffer`.
pub fn clientProperties(buffer: *[max_client_properties]Field, connection_name: ?[]const u8) []const Field {
    buffer[0] = .{ .name = "product", .value = .{ .long_string = product } };
    buffer[1] = .{ .name = "version", .value = .{ .long_string = version } };
    buffer[2] = .{ .name = "platform", .value = .{ .long_string = platform } };
    buffer[3] = .{ .name = "capabilities", .value = .{ .table = capabilities } };
    if (connection_name) |name| {
        buffer[4] = .{ .name = "connection_name", .value = .{ .long_string = name } };
        return buffer[0..5];
    }
    return buffer[0..4];
}

/// Whether the broker's `server-properties` announce `capability`.
pub fn serverHasCapability(server_properties: []const Field, capability: []const u8) bool {
    for (server_properties) |property| {
        if (!std.mem.eql(u8, property.name, "capabilities")) continue;
        const table = switch (property.value) {
            .table => |table| table,
            else => return false,
        };
        for (table) |entry| {
            if (std.mem.eql(u8, entry.name, capability)) {
                return switch (entry.value) {
                    .boolean => |enabled| enabled,
                    else => false,
                };
            }
        }
    }
    return false;
}

const testing = std.testing;

test "negotiate: zero means no limit" {
    try testing.expectEqual(2047, negotiate(u16, 2047, 0));
    try testing.expectEqual(2047, negotiate(u16, 0, 2047));
    try testing.expectEqual(0, negotiate(u16, 0, 0));
    try testing.expectEqual(16, negotiate(u16, 16, 2047));
    try testing.expectEqual(16, negotiate(u16, 2047, 16));
}

test "tune against RabbitMQ's defaults" {
    const tuned = try tune(
        .{ .channel_max = 2047, .frame_max = 0, .heartbeat_s = 60 },
        .{ .channel_max = 2047, .frame_max = 131072, .heartbeat = 60 },
    );
    try testing.expectEqual(Tuning{ .channel_max = 2047, .frame_max = 131072, .heartbeat_s = 60 }, tuned);
}

test "tune fills in limits nobody set, and takes the lower heartbeat" {
    const tuned = try tune(
        .{ .channel_max = 0, .frame_max = 0, .heartbeat_s = 10 },
        .{ .channel_max = 0, .frame_max = 0, .heartbeat = 60 },
    );
    try testing.expectEqual(Tuning{ .channel_max = 65535, .frame_max = default_frame_max, .heartbeat_s = 10 }, tuned);

    const no_heartbeat = try tune(
        .{ .channel_max = 8, .frame_max = 8192, .heartbeat_s = 0 },
        .{ .channel_max = 2047, .frame_max = 131072, .heartbeat = 0 },
    );
    try testing.expectEqual(Tuning{ .channel_max = 8, .frame_max = 8192, .heartbeat_s = 0 }, no_heartbeat);
}

test "tune rejects a frame size below the minimum" {
    try testing.expectError(error.FrameMaxTooSmall, tune(
        .{ .channel_max = 0, .frame_max = 0, .heartbeat_s = 0 },
        .{ .channel_max = 0, .frame_max = frame.min_frame_size - 1, .heartbeat = 0 },
    ));
    const smallest = try tune(
        .{ .channel_max = 0, .frame_max = 0, .heartbeat_s = 0 },
        .{ .channel_max = 0, .frame_max = frame.min_frame_size, .heartbeat = 0 },
    );
    try testing.expectEqual(frame.min_frame_size, smallest.frame_max);
}

test "client properties" {
    var buffer: [max_client_properties]Field = undefined;
    try testing.expectEqual(4, clientProperties(&buffer, null).len);
    const named = clientProperties(&buffer, "worker-1");
    try testing.expectEqual(5, named.len);
    try testing.expectEqualStrings("worker-1", named[4].value.long_string);
    try testing.expect(serverHasCapability(named, "publisher_confirms"));
    try testing.expect(!serverHasCapability(named, "direct_reply_to"));
}
