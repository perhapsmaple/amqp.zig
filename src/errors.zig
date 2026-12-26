//! Close reasons and the mapping from AMQP reply codes to Zig errors.

const std = @import("std");
const protocol = @import("protocol/spec.zig");

/// Up to 255 bytes of text, stored inline.
pub const ShortText = struct {
    buffer: [max_len]u8 = undefined,
    len: u8 = 0,

    pub const max_len = 255;
    pub const empty: ShortText = .{};

    /// Copies `text`, truncating it to `max_len` bytes.
    pub fn init(text: []const u8) ShortText {
        var short: ShortText = .{};
        short.len = @intCast(@min(text.len, max_len));
        @memcpy(short.buffer[0..short.len], text[0..short.len]);
        return short;
    }

    pub fn slice(short: *const ShortText) []const u8 {
        return short.buffer[0..short.len];
    }
};

/// Who or what ended a connection or channel.
pub const Initiator = enum {
    /// The broker sent `connection.close` or `channel.close`.
    server,
    /// `close` was called, or the broker violated the protocol. In the second
    /// case `code` is 501 to 505.
    client,
    /// The socket failed or was closed by the peer.
    transport,
    /// No bytes arrived from the broker for two heartbeat intervals.
    heartbeat_timeout,
    /// The client could not allocate memory for an incoming frame.
    out_of_memory,
};

pub const CloseReason = struct {
    initiator: Initiator,
    /// The AMQP reply code, or 0 if there is none.
    code: u16 = 0,
    text: ShortText = .empty,
    /// The method that caused the close, or 0 if the broker named none.
    class_id: u16 = 0,
    method_id: u16 = 0,

    pub fn replyCode(reason: *const CloseReason) protocol.ReplyCode {
        return @fromBackingInt(reason.code);
    }

    pub fn replyText(reason: *const CloseReason) []const u8 {
        return reason.text.slice();
    }

    pub fn format(reason: CloseReason, w: *std.Io.Writer) std.Io.Writer.Error!void {
        try w.print("{t}", .{reason.initiator});
        if (reason.code != 0) try w.print(" {d}", .{reason.code});
        if (reason.text.len != 0) try w.print(" \"{s}\"", .{reason.text.slice()});
    }
};

/// Errors from using a channel after it, or its connection, was closed.
pub const ChannelError = error{
    /// 403: the user may not do this.
    AccessRefused,
    /// 404: the queue or exchange does not exist.
    NotFound,
    /// 405: for example, the queue is exclusive to another connection.
    ResourceLocked,
    /// 406: for example, a queue was redeclared with different arguments, or an
    /// unknown delivery tag was acknowledged.
    PreconditionFailed,
    /// 311: the message is larger than the broker accepts.
    ContentTooLarge,
    /// The channel closed for another reason. See `Channel.closeReason`.
    ChannelClosed,
    /// See `Connection.closeReason`.
    ConnectionClosed,
};

/// Returns the error for a `channel.close` with this reply code.
pub fn fromChannelClose(code: u16) ChannelError {
    return switch (@as(protocol.ReplyCode, @fromBackingInt(code))) {
        .access_refused => error.AccessRefused,
        .not_found => error.NotFound,
        .resource_locked => error.ResourceLocked,
        .precondition_failed => error.PreconditionFailed,
        .content_too_large => error.ContentTooLarge,
        else => error.ChannelClosed,
    };
}

const testing = std.testing;

test "ShortText truncates" {
    const long: [300]u8 = @splat('x');
    try testing.expectEqual(255, ShortText.init(&long).len);
    try testing.expectEqualStrings("NOT_FOUND", ShortText.init("NOT_FOUND").slice());
}

test "soft errors map to specific errors" {
    try testing.expectEqual(error.NotFound, fromChannelClose(404));
    try testing.expectEqual(error.AccessRefused, fromChannelClose(403));
    try testing.expectEqual(error.ResourceLocked, fromChannelClose(405));
    try testing.expectEqual(error.PreconditionFailed, fromChannelClose(406));
    try testing.expectEqual(error.ContentTooLarge, fromChannelClose(311));
    try testing.expectEqual(error.ChannelClosed, fromChannelClose(200));
    try testing.expectEqual(error.ChannelClosed, fromChannelClose(504));
}

test "CloseReason formats" {
    var buf: [64]u8 = undefined;
    const text = try std.fmt.bufPrint(&buf, "{f}", .{CloseReason{ .initiator = .server, .code = 404, .text = .init("NOT_FOUND - no queue") }});
    try testing.expectEqualStrings("server 404 \"NOT_FOUND - no queue\"", text);
}
