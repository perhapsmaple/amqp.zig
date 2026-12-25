//! AMQP 0-9-1 content headers (spec §4.2.6.1, "The Content Header").

const std = @import("std");
const Io = std.Io;
const Allocator = std.mem.Allocator;
const primitives = @import("primitives.zig");
const field_table = @import("field_table.zig");

pub const basic_class_id: u16 = 60;

pub const DeliveryMode = enum(u8) {
    transient = 1,
    persistent = 2,
    _,
};

/// The properties of a `basic` message, in wire order: field `i` is flag bit
/// `15 - i`.
pub const BasicProperties = struct {
    content_type: ?[]const u8 = null,
    content_encoding: ?[]const u8 = null,
    headers: ?[]const field_table.Field = null,
    delivery_mode: ?DeliveryMode = null,
    priority: ?u8 = null,
    correlation_id: ?[]const u8 = null,
    reply_to: ?[]const u8 = null,
    expiration: ?[]const u8 = null,
    message_id: ?[]const u8 = null,
    timestamp: ?u64 = null,
    type: ?[]const u8 = null,
    user_id: ?[]const u8 = null,
    app_id: ?[]const u8 = null,
    cluster_id: ?[]const u8 = null,
};

pub const ContentHeader = struct {
    class_id: u16 = basic_class_id,
    body_size: u64,
    properties: BasicProperties = .{},
};

pub const ReadError = field_table.ReadError;
pub const WriteError = field_table.WriteError;

/// Reads a content header from a whole header-frame payload. Bytes after the
/// last property are ignored, because some peers pad the frame. `headers` is
/// allocated from `arena`.
///
/// Strings in the result point into `payload`.
pub fn readContentHeaderLeaky(arena: Allocator, payload: []const u8, max_table_depth: u8) ReadError!ContentHeader {
    var r: Io.Reader = .fixed(payload);
    const class_id = try r.takeInt(u16, .big);
    _ = try r.takeInt(u16, .big); // weight
    const body_size = try r.takeInt(u64, .big);
    const flags = try r.takeInt(u16, .big);

    var properties: BasicProperties = .{};
    inline for (property_names, property_types, 0..) |name, T, i| {
        if (flags & flagBit(i) != 0) {
            @field(properties, name) = switch (T) {
                ?[]const u8 => try primitives.readShortString(&r),
                ?[]const field_table.Field => try field_table.readTableLeaky(arena, &r, max_table_depth),
                ?DeliveryMode => @as(DeliveryMode, @fromBackingInt(try r.takeByte())),
                ?u8 => try r.takeByte(),
                ?u64 => try r.takeInt(u64, .big),
                else => @compileError("unsupported property type"),
            };
        }
    }
    return .{ .class_id = class_id, .body_size = body_size, .properties = properties };
}

/// Writes `header` as a header-frame payload, with a weight of 0.
///
/// Checks every property before writing, so only `error.WriteFailed` can leave
/// a partial header.
pub fn writeContentHeader(w: *Io.Writer, header: ContentHeader, max_table_depth: u8) WriteError!void {
    _ = try contentHeaderSize(header, max_table_depth);

    var flags: u16 = 0;
    inline for (property_names, 0..) |name, i| {
        if (@field(header.properties, name) != null) flags |= flagBit(i);
    }
    try w.writeInt(u16, header.class_id, .big);
    try w.writeInt(u16, 0, .big); // weight
    try w.writeInt(u64, header.body_size, .big);
    try w.writeInt(u16, flags, .big);

    inline for (property_names, property_types) |name, T| {
        if (@field(header.properties, name)) |value| switch (T) {
            ?[]const u8 => try primitives.writeShortString(w, value),
            ?[]const field_table.Field => try field_table.writeTable(w, value, max_table_depth),
            ?DeliveryMode => try w.writeByte(@backingInt(value)),
            ?u8 => try w.writeByte(value),
            ?u64 => try w.writeInt(u64, value, .big),
            else => @compileError("unsupported property type"),
        };
    }
}

/// The number of bytes `writeContentHeader` writes for `header`.
pub fn contentHeaderSize(header: ContentHeader, max_table_depth: u8) WriteError!usize {
    var size: usize = fixed_size;
    inline for (property_names, property_types) |name, T| {
        if (@field(header.properties, name)) |value| switch (T) {
            ?[]const u8 => {
                if (value.len > std.math.maxInt(u8)) return error.ShortStringTooLong;
                size += 1 + value.len;
            },
            ?[]const field_table.Field => size += try field_table.tableSize(value, max_table_depth),
            ?DeliveryMode, ?u8 => size += 1,
            ?u64 => size += 8,
            else => @compileError("unsupported property type"),
        };
    }
    return size;
}

const property_names = @typeInfo(BasicProperties).@"struct".field_names;
const property_types = @typeInfo(BasicProperties).@"struct".field_types;

// class-id, weight, body-size and property-flags.
const fixed_size = 2 + 2 + 8 + 2;

fn flagBit(comptime i: usize) u16 {
    return @as(u16, 1) << @intCast(15 - i);
}

const testing = std.testing;

test "header with no properties" {
    var buf: [32]u8 = undefined;
    var w: Io.Writer = .fixed(&buf);
    try writeContentHeader(&w, .{ .body_size = 5 }, field_table.max_depth_default);
    try testing.expectEqualSlices(
        u8,
        "\x00\x3c" ++ "\x00\x00" ++ "\x00\x00\x00\x00\x00\x00\x00\x05" ++ "\x00\x00",
        w.buffered(),
    );
}

test "delivery_mode and content_type set the right flag bits" {
    var buf: [64]u8 = undefined;
    var w: Io.Writer = .fixed(&buf);
    try writeContentHeader(&w, .{
        .body_size = 1,
        .properties = .{ .content_type = "text/plain", .delivery_mode = .persistent },
    }, field_table.max_depth_default);
    try testing.expectEqualSlices(
        u8,
        "\x00\x3c\x00\x00" ++ "\x00\x00\x00\x00\x00\x00\x00\x01" ++
            "\x90\x00" ++ // bit 15 content_type | bit 12 delivery_mode
            "\x0atext/plain" ++ "\x02",
        w.buffered(),
    );
}

test "all properties round-trip" {
    const header: ContentHeader = .{
        .body_size = 1 << 40,
        .properties = .{
            .content_type = "application/json",
            .content_encoding = "gzip",
            .headers = &.{.{ .name = "x-retry", .value = .{ .int32 = 3 } }},
            .delivery_mode = .persistent,
            .priority = 9,
            .correlation_id = "c-1",
            .reply_to = "amq.rabbitmq.reply-to",
            .expiration = "60000",
            .message_id = "m-1",
            .timestamp = 1_760_000_000,
            .type = "order.created",
            .user_id = "guest",
            .app_id = "amqp.zig-tests",
            .cluster_id = "",
        },
    };
    var buf: [256]u8 = undefined;
    var w: Io.Writer = .fixed(&buf);
    try writeContentHeader(&w, header, field_table.max_depth_default);
    try testing.expectEqual(w.buffered().len, try contentHeaderSize(header, field_table.max_depth_default));
    // The round trip alone would not notice two properties trading places.
    try testing.expectEqualSlices(
        u8,
        "\x00\x3c\x00\x00" ++ "\x00\x00\x01\x00\x00\x00\x00\x00" ++ "\xff\xfc" ++
            "\x10application/json" ++ "\x04gzip" ++
            "\x00\x00\x00\x0d" ++ "\x07x-retryI\x00\x00\x00\x03" ++
            "\x02" ++ "\x09" ++ "\x03c-1" ++ "\x15amq.rabbitmq.reply-to" ++ "\x0560000" ++ "\x03m-1" ++
            "\x00\x00\x00\x00\x68\xe7\x78\x00" ++
            "\x0dorder.created" ++ "\x05guest" ++ "\x0eamqp.zig-tests" ++ "\x00",
        w.buffered(),
    );

    var arena: std.heap.ArenaAllocator = .init(testing.allocator);
    defer arena.deinit();
    const decoded = try readContentHeaderLeaky(arena.allocator(), w.buffered(), field_table.max_depth_default);
    try testing.expectEqualDeep(header, decoded);
}

test "unused flag bits and trailing padding are ignored" {
    var arena: std.heap.ArenaAllocator = .init(testing.allocator);
    defer arena.deinit();
    const prefix = "\x00\x3c\x00\x00" ++ "\x00\x00\x00\x00\x00\x00\x00\x07";

    const with_low_bits = try readContentHeaderLeaky(arena.allocator(), prefix ++ "\x00\x03", field_table.max_depth_default);
    try testing.expectEqualDeep(ContentHeader{ .body_size = 7 }, with_low_bits);

    const padded = try readContentHeaderLeaky(
        arena.allocator(),
        "\x00\x3c\x00\x00\x00\x00\x00\x00\x00\x00\x0a\x54\x00\x00\x00\x00\x00\x00",
        field_table.max_depth_default,
    );
    try testing.expectEqualDeep(ContentHeader{ .body_size = 0x0a54 }, padded);
}

test "a header cut off inside a property fails with EndOfStream" {
    var arena: std.heap.ArenaAllocator = .init(testing.allocator);
    defer arena.deinit();
    const prefix = "\x00\x3c\x00\x00" ++ "\x00\x00\x00\x00\x00\x00\x00\x00";
    try testing.expectError(
        error.EndOfStream,
        readContentHeaderLeaky(arena.allocator(), prefix ++ "\x80\x00", field_table.max_depth_default),
    );
    try testing.expectError(
        error.EndOfStream,
        readContentHeaderLeaky(arena.allocator(), prefix[0..6], field_table.max_depth_default),
    );
}

test "oversized short-string property fails before writing" {
    const long: [256]u8 = @splat('t');
    var buf: [512]u8 = undefined;
    var w: Io.Writer = .fixed(&buf);
    try testing.expectError(
        error.ShortStringTooLong,
        writeContentHeader(&w, .{
            .body_size = 0,
            .properties = .{ .content_type = "text/plain", .message_id = &long },
        }, field_table.max_depth_default),
    );
    try testing.expectEqual(0, w.buffered().len);
}
