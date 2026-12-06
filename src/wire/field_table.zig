//! AMQP 0-9-1 field tables and arrays (spec §4.2.5.5, "Field Tables").

const std = @import("std");
const Io = std.Io;
const Allocator = std.mem.Allocator;
const primitives = @import("primitives.zig");

/// The default nesting limit for reads and writes.
pub const max_depth_default: u8 = 32;

/// The most fields a table, or values an array, may hold when read.
pub const max_elements = 8192;

pub const Field = struct {
    name: []const u8,
    value: Value,
};

/// A field value. Type tags are RabbitMQ's, which differ from the spec's
/// (https://www.rabbitmq.com/amqp-0-9-1-errata.html#section_3).
pub const Value = union(enum) {
    boolean: bool,
    int8: i8,
    uint8: u8,
    int16: i16,
    uint16: u16,
    int32: i32,
    uint32: u32,
    int64: i64,
    float32: f32,
    float64: f64,
    decimal: primitives.Decimal,
    long_string: []const u8,
    byte_array: []const u8,
    /// Seconds since the Unix epoch.
    timestamp: u64,
    table: []const Field,
    array: []const Value,
    none,
};

pub const ReadError = Io.Reader.Error || Allocator.Error || error{
    UnknownFieldType,
    TableTooDeep,
    TooManyElements,
};
pub const WriteError = primitives.WriteError || error{ TableTooDeep, TableTooLarge };

/// Reads a table: a big-endian u32 length followed by its fields. Slices are
/// allocated from `arena` and never freed one by one. `max_depth` counts this
/// table, so 1 allows only a flat table.
///
/// Returns `error.TableTooDeep` past `max_depth`, `error.TooManyElements` past
/// `max_elements`, and `error.EndOfStream` if the table does not fit in `r`'s
/// buffer. After an error, `r` may be left partway through the table.
///
/// Strings in the result are invalidated by the next read from `r`.
pub fn readTableLeaky(arena: Allocator, r: *Io.Reader, max_depth: u8) ReadError![]const Field {
    if (max_depth == 0) return error.TableTooDeep;
    const len = try r.takeInt(u32, .big);
    // `take` asserts that the table fits in the buffer, and `len` comes from the peer.
    if (len > r.buffer.len) return error.EndOfStream;
    var body: Io.Reader = .fixed(try r.take(len));
    var fields: std.ArrayList(Field) = .empty;
    while (body.bufferedLen() > 0) {
        const name = try primitives.readShortString(&body);
        const value = try readValue(arena, &body, max_depth - 1);
        if (fields.items.len == max_elements) return error.TooManyElements;
        try fields.append(arena, .{ .name = name, .value = value });
    }
    return fields.items;
}

/// Same as `readTableLeaky` except it reads an array of values.
pub fn readArrayLeaky(arena: Allocator, r: *Io.Reader, max_depth: u8) ReadError![]const Value {
    if (max_depth == 0) return error.TableTooDeep;
    const len = try r.takeInt(u32, .big);
    if (len > r.buffer.len) return error.EndOfStream;
    var body: Io.Reader = .fixed(try r.take(len));
    var values: std.ArrayList(Value) = .empty;
    while (body.bufferedLen() > 0) {
        const value = try readValue(arena, &body, max_depth - 1);
        if (values.items.len == max_elements) return error.TooManyElements;
        try values.append(arena, value);
    }
    return values.items;
}

/// Writes `fields` as a table: a big-endian u32 length followed by the fields.
///
/// Checks every field before writing, so only `error.WriteFailed` can leave a
/// partial table.
pub fn writeTable(w: *Io.Writer, fields: []const Field, max_depth: u8) WriteError!void {
    const body_size = try tableBodySize(fields, max_depth);
    try w.writeInt(u32, body_size, .big);
    for (fields) |field| {
        try primitives.writeShortString(w, field.name);
        try writeValue(w, field.value, max_depth - 1);
    }
}

/// Same as `writeTable` except it writes an array of values.
pub fn writeArray(w: *Io.Writer, values: []const Value, max_depth: u8) WriteError!void {
    const body_size = try arrayBodySize(values, max_depth);
    try w.writeInt(u32, body_size, .big);
    for (values) |value| try writeValue(w, value, max_depth - 1);
}

/// The number of bytes `writeTable` writes for `fields`.
pub fn tableSize(fields: []const Field, max_depth: u8) WriteError!usize {
    return @as(usize, 4) + try tableBodySize(fields, max_depth);
}

fn readValue(arena: Allocator, r: *Io.Reader, max_depth: u8) ReadError!Value {
    return switch (try r.takeByte()) {
        't' => .{ .boolean = try r.takeByte() != 0 },
        'b' => .{ .int8 = try r.takeByteSigned() },
        'B' => .{ .uint8 = try r.takeByte() },
        's' => .{ .int16 = try r.takeInt(i16, .big) },
        'u' => .{ .uint16 = try r.takeInt(u16, .big) },
        'I' => .{ .int32 = try r.takeInt(i32, .big) },
        'i' => .{ .uint32 = try r.takeInt(u32, .big) },
        'l', 'L' => .{ .int64 = try r.takeInt(i64, .big) },
        'f' => .{ .float32 = @bitCast(try r.takeInt(u32, .big)) },
        'd' => .{ .float64 = @bitCast(try r.takeInt(u64, .big)) },
        'D' => .{ .decimal = try primitives.readDecimal(r) },
        'S' => .{ .long_string = try primitives.readLongString(r) },
        'x' => .{ .byte_array = try primitives.readLongString(r) },
        'T' => .{ .timestamp = try r.takeInt(u64, .big) },
        'F' => .{ .table = try readTableLeaky(arena, r, max_depth) },
        'A' => .{ .array = try readArrayLeaky(arena, r, max_depth) },
        'V' => .none,
        else => error.UnknownFieldType,
    };
}

fn writeValue(w: *Io.Writer, value: Value, max_depth: u8) WriteError!void {
    switch (value) {
        .boolean => |v| try w.writeAll(&.{ 't', @intFromBool(v) }),
        .int8 => |v| {
            try w.writeByte('b');
            try w.writeInt(i8, v, .big);
        },
        .uint8 => |v| try w.writeAll(&.{ 'B', v }),
        .int16 => |v| {
            try w.writeByte('s');
            try w.writeInt(i16, v, .big);
        },
        .uint16 => |v| {
            try w.writeByte('u');
            try w.writeInt(u16, v, .big);
        },
        .int32 => |v| {
            try w.writeByte('I');
            try w.writeInt(i32, v, .big);
        },
        .uint32 => |v| {
            try w.writeByte('i');
            try w.writeInt(u32, v, .big);
        },
        .int64 => |v| {
            try w.writeByte('l');
            try w.writeInt(i64, v, .big);
        },
        .float32 => |v| {
            try w.writeByte('f');
            try w.writeInt(u32, @bitCast(v), .big);
        },
        .float64 => |v| {
            try w.writeByte('d');
            try w.writeInt(u64, @bitCast(v), .big);
        },
        .decimal => |v| {
            try w.writeByte('D');
            try primitives.writeDecimal(w, v);
        },
        .long_string => |v| {
            try w.writeByte('S');
            try primitives.writeLongString(w, v);
        },
        .byte_array => |v| {
            try w.writeByte('x');
            try primitives.writeLongString(w, v);
        },
        .timestamp => |v| {
            try w.writeByte('T');
            try w.writeInt(u64, v, .big);
        },
        .table => |v| {
            try w.writeByte('F');
            try writeTable(w, v, max_depth);
        },
        .array => |v| {
            try w.writeByte('A');
            try writeArray(w, v, max_depth);
        },
        .none => try w.writeByte('V'),
    }
}

// Also the validation pass: it fails on anything `writeTable` cannot encode.
fn tableBodySize(fields: []const Field, max_depth: u8) WriteError!u32 {
    if (max_depth == 0) return error.TableTooDeep;
    var size: u64 = 0;
    for (fields) |field| {
        if (field.name.len > std.math.maxInt(u8)) return error.ShortStringTooLong;
        size += 1 + field.name.len + try valueSize(field.value, max_depth - 1);
        if (size > std.math.maxInt(u32)) return error.TableTooLarge;
    }
    return @intCast(size);
}

fn arrayBodySize(values: []const Value, max_depth: u8) WriteError!u32 {
    if (max_depth == 0) return error.TableTooDeep;
    var size: u64 = 0;
    for (values) |value| {
        size += try valueSize(value, max_depth - 1);
        if (size > std.math.maxInt(u32)) return error.TableTooLarge;
    }
    return @intCast(size);
}

fn valueSize(value: Value, max_depth: u8) WriteError!u64 {
    const payload: u64 = switch (value) {
        .none => 0,
        .boolean, .int8, .uint8 => 1,
        .int16, .uint16 => 2,
        .int32, .uint32, .float32 => 4,
        .int64, .float64, .timestamp => 8,
        .decimal => 5,
        .long_string, .byte_array => |v| blk: {
            if (v.len > std.math.maxInt(u32)) return error.LongStringTooLong;
            break :blk 4 + v.len;
        },
        .table => |v| @as(u64, 4) + try tableBodySize(v, max_depth),
        .array => |v| @as(u64, 4) + try arrayBodySize(v, max_depth),
    };
    return 1 + payload;
}

const testing = std.testing;

test "empty table is a zero length" {
    var buf: [4]u8 = undefined;
    var w: Io.Writer = .fixed(&buf);
    try writeTable(&w, &.{}, max_depth_default);
    try testing.expectEqualSlices(u8, "\x00\x00\x00\x00", w.buffered());

    var arena: std.heap.ArenaAllocator = .init(testing.allocator);
    defer arena.deinit();
    var r: Io.Reader = .fixed(w.buffered());
    try testing.expectEqual(0, (try readTableLeaky(arena.allocator(), &r, max_depth_default)).len);
}

test "table encodes to RabbitMQ's wire bytes" {
    const fields: []const Field = &.{
        .{ .name = "publisher_confirms", .value = .{ .boolean = true } },
        .{ .name = "x-priority", .value = .{ .int32 = 10 } },
        .{ .name = "product", .value = .{ .long_string = "amqp.zig" } },
    };
    const expected = "\x00\x00\x00\x3a" ++ // body length 58
        "\x12publisher_confirms" ++ "t\x01" ++
        "\x0ax-priority" ++ "I\x00\x00\x00\x0a" ++
        "\x07product" ++ "S\x00\x00\x00\x08amqp.zig";
    var buf: [128]u8 = undefined;
    var w: Io.Writer = .fixed(&buf);
    try writeTable(&w, fields, max_depth_default);
    try testing.expectEqualSlices(u8, expected, w.buffered());
    try testing.expectEqual(expected.len, try tableSize(fields, max_depth_default));
}

test "every value type round-trips" {
    const inner: []const Field = &.{.{ .name = "k", .value = .{ .uint8 = 7 } }};
    const fields: []const Field = &.{
        .{ .name = "bool", .value = .{ .boolean = false } },
        .{ .name = "i8", .value = .{ .int8 = -8 } },
        .{ .name = "u8", .value = .{ .uint8 = 200 } },
        .{ .name = "i16", .value = .{ .int16 = -300 } },
        .{ .name = "u16", .value = .{ .uint16 = 60000 } },
        .{ .name = "i32", .value = .{ .int32 = -70000 } },
        .{ .name = "u32", .value = .{ .uint32 = 4_000_000_000 } },
        .{ .name = "i64", .value = .{ .int64 = -5_000_000_000 } },
        .{ .name = "f32", .value = .{ .float32 = 1.5 } },
        .{ .name = "f64", .value = .{ .float64 = -2.25 } },
        .{ .name = "dec", .value = .{ .decimal = .{ .scale = 2, .value = 314 } } },
        .{ .name = "str", .value = .{ .long_string = "hello" } },
        .{ .name = "bin", .value = .{ .byte_array = "\x00\xff" } },
        .{ .name = "ts", .value = .{ .timestamp = 1_760_000_000 } },
        .{ .name = "tbl", .value = .{ .table = inner } },
        .{ .name = "arr", .value = .{ .array = &.{ .{ .int32 = 1 }, .{ .long_string = "x" }, .none } } },
        .{ .name = "void", .value = .none },
    };
    var buf: [512]u8 = undefined;
    var w: Io.Writer = .fixed(&buf);
    try writeTable(&w, fields, max_depth_default);
    try testing.expectEqual(w.buffered().len, try tableSize(fields, max_depth_default));

    var arena: std.heap.ArenaAllocator = .init(testing.allocator);
    defer arena.deinit();
    var r: Io.Reader = .fixed(w.buffered());
    const decoded = try readTableLeaky(arena.allocator(), &r, max_depth_default);
    try testing.expectEqualDeep(fields, decoded);
    try testing.expectEqual(0, r.bufferedLen());
}

test "'L' decodes as a signed 64-bit integer" {
    const bytes = "\x00\x00\x00\x0b" ++ "\x01n" ++ "L\xff\xff\xff\xff\xff\xff\xff\xfe";
    var arena: std.heap.ArenaAllocator = .init(testing.allocator);
    defer arena.deinit();
    var r: Io.Reader = .fixed(bytes);
    const decoded = try readTableLeaky(arena.allocator(), &r, max_depth_default);
    try testing.expectEqual(Value{ .int64 = -2 }, decoded[0].value);
}

test "unknown type tag is rejected" {
    const bytes = "\x00\x00\x00\x03" ++ "\x01n" ++ "Z";
    var arena: std.heap.ArenaAllocator = .init(testing.allocator);
    defer arena.deinit();
    var r: Io.Reader = .fixed(bytes);
    try testing.expectError(error.UnknownFieldType, readTableLeaky(arena.allocator(), &r, max_depth_default));
}

test "declared length past the end of input fails with EndOfStream" {
    const bytes = "\x00\x00\x10\x00" ++ "\x01nt\x01";
    var arena: std.heap.ArenaAllocator = .init(testing.allocator);
    defer arena.deinit();
    var r: Io.Reader = .fixed(bytes);
    try testing.expectError(error.EndOfStream, readTableLeaky(arena.allocator(), &r, max_depth_default));
}

test "a value cut off inside the table fails with EndOfStream" {
    const bytes = "\x00\x00\x00\x04" ++ "\x01nI\x00"; // 'I' needs 4 bytes, 1 present
    var arena: std.heap.ArenaAllocator = .init(testing.allocator);
    defer arena.deinit();
    var r: Io.Reader = .fixed(bytes);
    try testing.expectError(error.EndOfStream, readTableLeaky(arena.allocator(), &r, max_depth_default));
}

// Comptime only: at runtime the literals would point into this stack frame.
fn nested(comptime depth: u8) []const Field {
    if (depth == 1) return &.{.{ .name = "leaf", .value = .{ .boolean = true } }};
    if (depth % 2 == 0) {
        return &.{.{ .name = "t", .value = .{ .table = nested(depth - 1) } }};
    }
    return &.{.{ .name = "a", .value = .{ .array = &.{.{ .table = nested(depth - 2) }} } }};
}

test "nesting is bounded by max_depth on write and read" {
    var buf: [1024]u8 = undefined;
    const sixteen = comptime nested(16);

    var w: Io.Writer = .fixed(&buf);
    try writeTable(&w, sixteen, 16);
    const sixteen_levels = w.buffered();

    var arena: std.heap.ArenaAllocator = .init(testing.allocator);
    defer arena.deinit();
    var r: Io.Reader = .fixed(sixteen_levels);
    _ = try readTableLeaky(arena.allocator(), &r, 16);

    r = .fixed(sixteen_levels);
    try testing.expectError(error.TableTooDeep, readTableLeaky(arena.allocator(), &r, 15));

    var w2: Io.Writer = .fixed(&buf);
    try testing.expectError(error.TableTooDeep, writeTable(&w2, sixteen, 15));
    try testing.expectEqual(0, w2.buffered().len);
}

test "field name longer than 255 bytes is rejected before writing" {
    const long_name: [256]u8 = @splat('n');
    const fields: []const Field = &.{
        .{ .name = "ok", .value = .{ .int32 = 1 } },
        .{ .name = &long_name, .value = .none },
    };
    var buf: [512]u8 = undefined;
    var w: Io.Writer = .fixed(&buf);
    try testing.expectError(error.ShortStringTooLong, writeTable(&w, fields, max_depth_default));
    try testing.expectEqual(0, w.buffered().len);
}

test "unsigned types use RabbitMQ's tags" {
    const fields: []const Field = &.{
        .{ .name = "a", .value = .{ .uint8 = 0xff } },
        .{ .name = "b", .value = .{ .uint16 = 0xfffe } },
        .{ .name = "c", .value = .{ .uint32 = 0xfffffffd } },
    };
    var buf: [32]u8 = undefined;
    var w: Io.Writer = .fixed(&buf);
    try writeTable(&w, fields, max_depth_default);
    try testing.expectEqualSlices(
        u8,
        "\x00\x00\x00\x10" ++ "\x01aB\xff" ++ "\x01bu\xff\xfe" ++ "\x01ci\xff\xff\xff\xfd",
        w.buffered(),
    );
}

test "a byte array or array whose length runs past the input fails with EndOfStream" {
    var arena: std.heap.ArenaAllocator = .init(testing.allocator);
    defer arena.deinit();
    var byte_array: Io.Reader = .fixed("\x00\x00\x00\x07" ++ "\x01nx\xff\xff\xff\xff");
    try testing.expectError(error.EndOfStream, readTableLeaky(arena.allocator(), &byte_array, max_depth_default));
    var array: Io.Reader = .fixed("\xff\xff\xff\xffV");
    try testing.expectError(error.EndOfStream, readArrayLeaky(arena.allocator(), &array, max_depth_default));
}

test "tables larger than the reader buffer return EndOfStream" {
    var arena: std.heap.ArenaAllocator = .init(testing.allocator);
    defer arena.deinit();
    var buf: [16]u8 = undefined;
    const eight_fields = "\x00V\x00V\x00V\x00V\x00V\x00V\x00V\x00V";
    var fits: testing.Reader = .init(&buf, &.{.{ .buffer = "\x00\x00\x00\x10" ++ eight_fields }});
    try testing.expectEqual(8, (try readTableLeaky(arena.allocator(), &fits.interface, max_depth_default)).len);
    var long: testing.Reader = .init(&buf, &.{.{ .buffer = "\x00\x00\x00\x12" ++ eight_fields ++ "\x00V" }});
    try testing.expectError(error.EndOfStream, readTableLeaky(arena.allocator(), &long.interface, max_depth_default));
}

test "arrays and tables hold at most max_elements" {
    var arena: std.heap.ArenaAllocator = .init(testing.allocator);
    defer arena.deinit();

    // An array of 'V' values: one byte each.
    var array_bytes: [4 + max_elements + 1]u8 = @splat('V');
    std.mem.writeInt(u32, array_bytes[0..4], max_elements, .big);
    var at_cap: Io.Reader = .fixed(array_bytes[0 .. 4 + max_elements]);
    try testing.expectEqual(max_elements, (try readArrayLeaky(arena.allocator(), &at_cap, 1)).len);
    std.mem.writeInt(u32, array_bytes[0..4], max_elements + 1, .big);
    var over_cap: Io.Reader = .fixed(&array_bytes);
    try testing.expectError(error.TooManyElements, readArrayLeaky(arena.allocator(), &over_cap, 1));

    // A table of empty-named 'V' fields: two bytes each.
    var table_bytes: [4 + 2 * (max_elements + 1)]u8 = undefined;
    for (0..max_elements + 1) |i| table_bytes[4 + 2 * i ..][0..2].* = "\x00V".*;
    std.mem.writeInt(u32, table_bytes[0..4], 2 * max_elements, .big);
    at_cap = .fixed(table_bytes[0 .. 4 + 2 * max_elements]);
    try testing.expectEqual(max_elements, (try readTableLeaky(arena.allocator(), &at_cap, 1)).len);
    std.mem.writeInt(u32, table_bytes[0..4], 2 * (max_elements + 1), .big);
    over_cap = .fixed(&table_bytes);
    try testing.expectError(error.TooManyElements, readTableLeaky(arena.allocator(), &over_cap, 1));
}

fn decodeAllTypesTable(gpa: Allocator, bytes: []const u8) !void {
    var arena: std.heap.ArenaAllocator = .init(gpa);
    defer arena.deinit();
    var r: Io.Reader = .fixed(bytes);
    _ = try readTableLeaky(arena.allocator(), &r, max_depth_default);
}

test "readTableLeaky reports every allocation failure as OutOfMemory" {
    const fields: []const Field = &.{
        .{ .name = "tbl", .value = .{ .table = &.{.{ .name = "k", .value = .{ .uint8 = 7 } }} } },
        .{ .name = "arr", .value = .{ .array = &.{ .{ .int32 = 1 }, .{ .long_string = "x" } } } },
    };
    var buf: [128]u8 = undefined;
    var w: Io.Writer = .fixed(&buf);
    try writeTable(&w, fields, max_depth_default);
    try testing.checkAllAllocationFailures(testing.allocator, decodeAllTypesTable, .{w.buffered()});
}
