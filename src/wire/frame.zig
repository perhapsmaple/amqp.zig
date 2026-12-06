//! AMQP 0-9-1 frames (spec §4.2.3, "General Frame Format").

const std = @import("std");
const Io = std.Io;
const assert = std.debug.assert;

/// Sent by the client before the first frame (spec §4.2.2).
pub const protocol_header = "AMQP\x00\x00\x09\x01";

/// Type u8, channel u16 and payload size u32.
pub const header_size = 7;
pub const end_marker: u8 = 0xCE;
/// The bytes a frame adds to its payload: the header and the end marker.
pub const overhead = header_size + 1;
/// The smallest `frame_max` a peer may negotiate (the spec's `frame-min-size`).
pub const min_frame_size = 4096;
/// A heartbeat: type 8 on channel 0 with no payload.
pub const heartbeat_frame = "\x08\x00\x00\x00\x00\x00\x00\xce";

pub const FrameType = enum(u8) {
    method = 1,
    header = 2,
    body = 3,
    heartbeat = 8,
};

pub const Frame = struct {
    type: FrameType,
    channel: u16,
    payload: []const u8,
};

pub const ReadError = Io.Reader.Error || error{
    UnknownFrameType,
    FrameTooLarge,
    MissingFrameEnd,
    /// A heartbeat on a channel other than 0, or with a payload.
    InvalidHeartbeat,
};

/// Reads a frame of at most `frame_max` bytes, `overhead` included. The whole
/// frame must fit in `r`'s buffer; `readFrameInto` reads from a stream.
///
/// Returns `error.FrameTooLarge` before reading the payload. After an error,
/// `r` may be left partway through a frame.
///
/// Asserts `frame_max >= min_frame_size`.
///
/// The data returned is invalidated by the next read from `r`.
pub fn readFrame(r: *Io.Reader, frame_max: u32) ReadError!Frame {
    const header = try readHeader(r, frame_max);
    // `take` asserts that the frame fits in the buffer, and the size comes from the peer.
    if (header.size + 1 > r.buffer.len) return error.EndOfStream;
    const rest = try r.take(header.size + 1);
    if (rest[header.size] != end_marker) return error.MissingFrameEnd;
    return .{ .type = header.type, .channel = header.channel, .payload = rest[0..header.size] };
}

/// Same as `readFrame` except the payload is copied into `buffer`, so `r`'s
/// buffer needs only `header_size` bytes. The data returned is invalidated when
/// `buffer` is reused.
///
/// Also asserts `buffer.len >= frame_max - overhead`.
pub fn readFrameInto(r: *Io.Reader, frame_max: u32, buffer: []u8) ReadError!Frame {
    assert(buffer.len >= frame_max - overhead);
    const header = try readHeader(r, frame_max);
    const payload = buffer[0..header.size];
    try r.readSliceAll(payload);
    if (try r.takeByte() != end_marker) return error.MissingFrameEnd;
    return .{ .type = header.type, .channel = header.channel, .payload = payload };
}

const Header = struct { type: FrameType, channel: u16, size: u32 };

fn readHeader(r: *Io.Reader, frame_max: u32) ReadError!Header {
    assert(frame_max >= min_frame_size);
    const header = try r.takeArray(header_size);
    const frame_type = std.enums.fromInt(FrameType, header[0]) orelse return error.UnknownFrameType;
    const channel = std.mem.readInt(u16, header[1..3], .big);
    const size = std.mem.readInt(u32, header[3..7], .big);
    if (size > frame_max - overhead) return error.FrameTooLarge;
    if (frame_type == .heartbeat and (channel != 0 or size != 0)) return error.InvalidHeartbeat;
    return .{ .type = frame_type, .channel = channel, .size = size };
}

/// Writes `frame` with its header and end marker.
///
/// Asserts that `frame.payload.len` fits in a u32, and that a heartbeat is on
/// channel 0 with no payload.
pub fn writeFrame(w: *Io.Writer, frame: Frame) Io.Writer.Error!void {
    assert(frame.payload.len <= std.math.maxInt(u32));
    assert(frame.type != .heartbeat or (frame.channel == 0 and frame.payload.len == 0));
    try w.writeByte(@backingInt(frame.type));
    try w.writeInt(u16, frame.channel, .big);
    try w.writeInt(u32, @intCast(frame.payload.len), .big);
    try w.writeAll(frame.payload);
    try w.writeByte(end_marker);
}

const testing = std.testing;

test "heartbeat frame is eight fixed bytes" {
    var buf: [16]u8 = undefined;
    var w: Io.Writer = .fixed(&buf);
    try writeFrame(&w, .{ .type = .heartbeat, .channel = 0, .payload = "" });
    try testing.expectEqualSlices(u8, heartbeat_frame, w.buffered());

    var r: Io.Reader = .fixed(heartbeat_frame);
    const frame = try readFrame(&r, min_frame_size);
    try testing.expectEqual(FrameType.heartbeat, frame.type);
    try testing.expectEqual(0, frame.channel);
    try testing.expectEqual(0, frame.payload.len);
}

test "frames round-trip back to back" {
    var buf: [64]u8 = undefined;
    var w: Io.Writer = .fixed(&buf);
    try writeFrame(&w, .{ .type = .method, .channel = 1, .payload = "\x00\x14\x00\x0a" });
    try writeFrame(&w, .{ .type = .body, .channel = 1, .payload = "hello" });
    try testing.expectEqualSlices(
        u8,
        "\x01\x00\x01\x00\x00\x00\x04\x00\x14\x00\x0a\xce" ++ "\x03\x00\x01\x00\x00\x00\x05hello\xce",
        w.buffered(),
    );

    var r: Io.Reader = .fixed(w.buffered());
    const method = try readFrame(&r, min_frame_size);
    try testing.expectEqual(FrameType.method, method.type);
    try testing.expectEqual(1, method.channel);
    try testing.expectEqualSlices(u8, "\x00\x14\x00\x0a", method.payload);
    const body = try readFrame(&r, min_frame_size);
    try testing.expectEqual(FrameType.body, body.type);
    try testing.expectEqualStrings("hello", body.payload);
    try testing.expectError(error.EndOfStream, readFrame(&r, min_frame_size));
}

test "every frame type round-trips" {
    for (std.enums.values(FrameType)) |frame_type| {
        const heartbeat = frame_type == .heartbeat;
        const sent: Frame = .{
            .type = frame_type,
            .channel = if (heartbeat) 0 else 5,
            .payload = if (heartbeat) "" else "abc",
        };
        var buf: [16]u8 = undefined;
        var w: Io.Writer = .fixed(&buf);
        try writeFrame(&w, sent);
        var r: Io.Reader = .fixed(w.buffered());
        const received = try readFrame(&r, min_frame_size);
        try testing.expectEqual(sent.type, received.type);
        try testing.expectEqual(sent.channel, received.channel);
        try testing.expectEqualStrings(sent.payload, received.payload);
        try testing.expectEqual(0, r.bufferedLen());
    }
}

test "frame size is checked against frame_max before reading the payload" {
    var buf: [min_frame_size + 8]u8 = undefined;
    const largest: [min_frame_size - overhead]u8 = @splat(0xab);
    var w: Io.Writer = .fixed(&buf);
    try writeFrame(&w, .{ .type = .body, .channel = 1, .payload = &largest });
    var r: Io.Reader = .fixed(w.buffered());
    try testing.expectEqual(largest.len, (try readFrame(&r, min_frame_size)).payload.len);

    // Declares 4 GiB - 1 bytes; must fail without trying to read them.
    var huge: Io.Reader = .fixed("\x03\x00\x01\xff\xff\xff\xff");
    try testing.expectError(error.FrameTooLarge, readFrame(&huge, min_frame_size));

    // One byte over the limit: 4096 - 8 + 1 = 0x0ff9.
    var over: Io.Reader = .fixed("\x03\x00\x01\x00\x00\x0f\xf9");
    try testing.expectError(error.FrameTooLarge, readFrame(&over, min_frame_size));
}

test "malformed frames are rejected" {
    var bad_end: Io.Reader = .fixed("\x08\x00\x00\x00\x00\x00\x00\x00");
    try testing.expectError(error.MissingFrameEnd, readFrame(&bad_end, min_frame_size));

    var bad_type: Io.Reader = .fixed("\x04\x00\x00\x00\x00\x00\x00\xce");
    try testing.expectError(error.UnknownFrameType, readFrame(&bad_type, min_frame_size));

    var short_header: Io.Reader = .fixed("\x01\x00\x01");
    try testing.expectError(error.EndOfStream, readFrame(&short_header, min_frame_size));

    var short_payload: Io.Reader = .fixed("\x01\x00\x01\x00\x00\x00\x04\x00\x14");
    try testing.expectError(error.EndOfStream, readFrame(&short_payload, min_frame_size));
}

test "heartbeat must be on channel 0 with no payload" {
    var on_channel: Io.Reader = .fixed("\x08\x00\x01\x00\x00\x00\x00\xce");
    try testing.expectError(error.InvalidHeartbeat, readFrame(&on_channel, min_frame_size));

    var with_payload: Io.Reader = .fixed("\x08\x00\x00\x00\x00\x00\x01\x00\xce");
    try testing.expectError(error.InvalidHeartbeat, readFrame(&with_payload, min_frame_size));
}

test "readFrameInto copies the payload out of a small reader" {
    const bytes = "\x03\x00\x02\x00\x00\x00\x05hello\xce" ++ "\x08\x00\x00\x00\x00\x00\x00\xce";
    var source: Io.Reader = .fixed(bytes);
    var small: [header_size]u8 = undefined;
    var limited = source.limited(.unlimited, &small);
    var buffer: [min_frame_size]u8 = undefined;

    const body = try readFrameInto(&limited.interface, min_frame_size, &buffer);
    try testing.expectEqual(FrameType.body, body.type);
    try testing.expectEqual(2, body.channel);
    try testing.expectEqualStrings("hello", body.payload);
    try testing.expectEqual(FrameType.heartbeat, (try readFrameInto(&limited.interface, min_frame_size, &buffer)).type);
    try testing.expectError(error.EndOfStream, readFrameInto(&limited.interface, min_frame_size, &buffer));

    var bad_end: Io.Reader = .fixed("\x03\x00\x01\x00\x00\x00\x01x\x00");
    try testing.expectError(error.MissingFrameEnd, readFrameInto(&bad_end, min_frame_size, &buffer));
    var huge: Io.Reader = .fixed("\x03\x00\x01\xff\xff\xff\xff");
    try testing.expectError(error.FrameTooLarge, readFrameInto(&huge, min_frame_size, &buffer));
}

test "frames larger than the reader buffer return EndOfStream" {
    var buf: [16]u8 = undefined;
    const a15: [15]u8 = @splat('a');
    const a16: [16]u8 = @splat('a');
    var fits: testing.Reader = .init(&buf, &.{.{ .buffer = "\x03\x00\x01\x00\x00\x00\x0f" ++ a15 ++ "\xce" }});
    try testing.expectEqualSlices(u8, &a15, (try readFrame(&fits.interface, min_frame_size)).payload);
    var long: testing.Reader = .init(&buf, &.{.{ .buffer = "\x03\x00\x01\x00\x00\x00\x10" ++ a16 ++ "\xce" }});
    try testing.expectError(error.EndOfStream, readFrame(&long.interface, min_frame_size));
}
