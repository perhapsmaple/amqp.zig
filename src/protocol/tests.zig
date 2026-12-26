//! Tests for the generated `spec.zig`.

const std = @import("std");
const Io = std.Io;
const testing = std.testing;
const spec = @import("spec.zig");
const field_table = @import("../wire/field_table.zig");

const max_depth = field_table.max_depth_default;

fn expectBytes(expected: []const u8, method: spec.Method) !void {
    var buf: [512]u8 = undefined;
    var w: Io.Writer = .fixed(&buf);
    try method.write(&w, max_depth);
    try testing.expectEqualSlices(u8, expected, w.buffered());
    try testing.expectEqual(expected.len, try method.size(max_depth));

    var arena: std.heap.ArenaAllocator = .init(testing.allocator);
    defer arena.deinit();
    try testing.expectEqualDeep(method, try spec.Method.read(arena.allocator(), expected, max_depth));
}

test "every method round-trips" {
    @setEvalBranchQuota(10_000);
    const info = @typeInfo(spec.Method).@"union";
    inline for (info.field_names, info.field_types) |tag, Args| {
        var args: Args = .{};
        const fields = @typeInfo(Args).@"struct";
        inline for (fields.field_names, fields.field_types, 1..) |name, T, i| {
            @field(args, name) = switch (T) {
                bool => i % 2 == 0,
                u8, u16, u32, u64 => std.math.maxInt(T) - i,
                []const u8 => name,
                []const field_table.Field => &.{.{ .name = name, .value = .{ .int32 = i } }},
                else => @compileError("unsupported argument type"),
            };
        }
        const method = @unionInit(spec.Method, tag, args);

        var buf: [512]u8 = undefined;
        var w: Io.Writer = .fixed(&buf);
        try method.write(&w, max_depth);
        try testing.expectEqual(w.buffered().len, try method.size(max_depth));

        var arena: std.heap.ArenaAllocator = .init(testing.allocator);
        defer arena.deinit();
        try testing.expectEqualDeep(method, try spec.Method.read(arena.allocator(), w.buffered(), max_depth));
    }
}

test "connection.start-ok carries PLAIN credentials as a long string" {
    try expectBytes(
        "\x00\x0a\x00\x0b" ++ // connection (10), start-ok (11)
            "\x00\x00\x00\x00" ++ // client-properties: empty table
            "\x05PLAIN" ++
            "\x00\x00\x00\x0c\x00guest\x00guest" ++
            "\x05en_US",
        .{ .connection_start_ok = .{ .mechanism = "PLAIN", .response = "\x00guest\x00guest", .locale = "en_US" } },
    );
}

test "connection.tune-ok" {
    try expectBytes(
        "\x00\x0a\x00\x1f" ++ "\x07\xff" ++ "\x00\x02\x00\x00" ++ "\x00\x3c",
        .{ .connection_tune_ok = .{ .channel_max = 2047, .frame_max = 131072, .heartbeat = 60 } },
    );
}

test "queue.declare packs its five bits into one octet, first bit lowest" {
    try expectBytes(
        "\x00\x32\x00\x0a" ++ "\x00\x00" ++ "\x04jobs" ++ "\x0a" ++ "\x00\x00\x00\x00",
        .{ .queue_declare = .{ .queue = "jobs", .durable = true, .auto_delete = true } },
    );
}

test "basic.publish and basic.ack" {
    try expectBytes(
        "\x00\x3c\x00\x28" ++ "\x00\x00" ++ "\x00" ++ "\x04jobs" ++ "\x01",
        .{ .basic_publish = .{ .routing_key = "jobs", .mandatory = true } },
    );
    try expectBytes(
        "\x00\x3c\x00\x50" ++ "\x00\x00\x00\x00\x00\x00\x00\x07" ++ "\x01",
        .{ .basic_ack = .{ .delivery_tag = 7, .multiple = true } },
    );
}

test "methods with content say so" {
    try testing.expect(spec.BasicPublish.has_content);
    try testing.expect(spec.BasicDeliver.has_content);
    try testing.expect(spec.BasicGetOk.has_content);
    try testing.expect(spec.BasicReturn.has_content);
    try testing.expect(!spec.BasicAck.has_content);
    try testing.expectEqualStrings("queue.declare-ok", (spec.Method{ .queue_declare_ok = .{} }).name());
}

test "reply codes are classified as soft or hard errors" {
    try testing.expectEqual(spec.ReplyCode.Kind.success, spec.ReplyCode.success.kind());
    try testing.expectEqual(spec.ReplyCode.Kind.soft_error, spec.ReplyCode.not_found.kind());
    try testing.expectEqual(spec.ReplyCode.Kind.soft_error, spec.ReplyCode.precondition_failed.kind());
    try testing.expectEqual(spec.ReplyCode.Kind.hard_error, spec.ReplyCode.connection_forced.kind());
    try testing.expectEqual(spec.ReplyCode.Kind.hard_error, spec.ReplyCode.frame_error.kind());
    try testing.expectEqual(spec.ReplyCode.Kind.unknown, @as(spec.ReplyCode, @fromBackingInt(@intCast(299))).kind());
}

test "unknown and truncated methods are rejected" {
    var arena: std.heap.ArenaAllocator = .init(testing.allocator);
    defer arena.deinit();
    try testing.expectError(error.UnknownMethod, spec.Method.read(arena.allocator(), "\x00\x1e\x00\x0a", max_depth)); // access.request
    try testing.expectError(error.UnknownMethod, spec.Method.read(arena.allocator(), "\x00\x0a\x00\x63", max_depth));
    try testing.expectError(error.EndOfStream, spec.Method.read(arena.allocator(), "\x00\x0a", max_depth));
    try testing.expectError(error.EndOfStream, spec.Method.read(arena.allocator(), "\x00\x32\x00\x0a\x00\x00\x04jo", max_depth));
}

test "a method with an oversized short string fails before writing" {
    const long: [256]u8 = @splat('q');
    var buf: [512]u8 = undefined;
    var w: Io.Writer = .fixed(&buf);
    try testing.expectError(error.ShortStringTooLong, (spec.Method{ .queue_declare = .{ .queue = &long } }).write(&w, max_depth));
    try testing.expectEqual(0, w.buffered().len);
}
