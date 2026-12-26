//! RabbitMQ connection URIs (https://www.rabbitmq.com/docs/uri-spec).

const std = @import("std");
const Allocator = std.mem.Allocator;
const sasl = @import("sasl.zig");

pub const default_port = 5672;
pub const default_tls_port = 5671;

pub const Uri = struct {
    tls: bool = false,
    host: []const u8 = "localhost",
    port: u16 = default_port,
    username: []const u8 = "guest",
    password: []const u8 = "guest",
    vhost: []const u8 = "/",
    heartbeat_s: ?u16 = null,
    channel_max: ?u16 = null,
    frame_max: ?u32 = null,
    /// `connection_timeout` in the query.
    connect_timeout_ms: ?u32 = null,
    auth_mechanism: ?sasl.Mechanism = null,
};

pub const ParseError = Allocator.Error || error{
    InvalidUri,
    /// The scheme is neither `amqp` nor `amqps`.
    UnsupportedScheme,
    InvalidQueryParameter,
    UnsupportedAuthMechanism,
};

/// Parses `amqp[s]://user:pass@host:port/vhost?key=value&...`. Everything after
/// the scheme is optional, and defaults to the values in `Uri`. Unknown query
/// parameters are ignored.
///
/// Special characters must be percent-encoded, so the vhost `/a` is `%2Fa`. An
/// empty vhost means `/`.
///
/// Strings in the result point into `text` or are allocated from `arena`.
pub fn parse(arena: Allocator, text: []const u8) ParseError!Uri {
    for (text) |c| switch (c) {
        // Other URI parsers end the vhost at a '#', so an unescaped one is ambiguous.
        ' ', '#' => return error.InvalidUri,
        else => if (std.ascii.isControl(c)) return error.InvalidUri,
    };
    const scheme, const rest = std.mem.cut(u8, text, "://") orelse return error.InvalidUri;

    var uri: Uri = .{};
    if (std.ascii.eqlIgnoreCase(scheme, "amqps")) {
        uri.tls = true;
        uri.port = default_tls_port;
    } else if (!std.ascii.eqlIgnoreCase(scheme, "amqp")) return error.UnsupportedScheme;

    const hierarchy, const query = std.mem.cutScalar(u8, rest, '?') orelse .{ rest, "" };
    const authority, const vhost = std.mem.cutScalar(u8, hierarchy, '/') orelse .{ hierarchy, "" };

    var address = authority;
    if (std.mem.cutScalarLast(u8, authority, '@')) |parts| {
        const userinfo, address = parts;
        if (std.mem.cutScalar(u8, userinfo, ':')) |credentials| {
            const username, const password = credentials;
            uri.username = try percentDecode(arena, username);
            uri.password = try percentDecode(arena, password);
        } else {
            uri.username = try percentDecode(arena, userinfo);
        }
    }

    var host = address;
    var port: []const u8 = "";
    if (std.mem.cutPrefix(u8, address, "[")) |bracketed| {
        host, const after = std.mem.cutScalar(u8, bracketed, ']') orelse return error.InvalidUri;
        if (host.len == 0) return error.InvalidUri;
        if (after.len != 0) port = std.mem.cutPrefix(u8, after, ":") orelse return error.InvalidUri;
    } else if (std.mem.cutScalar(u8, address, ':')) |parts| {
        host, port = parts;
    }
    if (host.len != 0) uri.host = try percentDecode(arena, host);
    if (port.len != 0) uri.port = parseDecimal(u16, port) orelse return error.InvalidUri;

    if (std.mem.findScalar(u8, vhost, '/') != null) return error.InvalidUri;
    if (vhost.len != 0) uri.vhost = try percentDecode(arena, vhost);

    var pairs = std.mem.tokenizeScalar(u8, query, '&');
    while (pairs.next()) |pair| {
        const key, const value = std.mem.cutScalar(u8, pair, '=') orelse .{ pair, "" };
        if (std.mem.eql(u8, key, "heartbeat")) {
            uri.heartbeat_s = parseDecimal(u16, value) orelse return error.InvalidQueryParameter;
        } else if (std.mem.eql(u8, key, "channel_max")) {
            uri.channel_max = parseDecimal(u16, value) orelse return error.InvalidQueryParameter;
        } else if (std.mem.eql(u8, key, "frame_max")) {
            uri.frame_max = parseDecimal(u32, value) orelse return error.InvalidQueryParameter;
        } else if (std.mem.eql(u8, key, "connection_timeout")) {
            uri.connect_timeout_ms = parseDecimal(u32, value) orelse return error.InvalidQueryParameter;
        } else if (std.mem.eql(u8, key, "auth_mechanism")) {
            uri.auth_mechanism = sasl.Mechanism.fromName(value) orelse return error.UnsupportedAuthMechanism;
        }
    }
    return uri;
}

// `std.fmt.parseInt` also accepts a sign and underscores.
fn parseDecimal(comptime T: type, text: []const u8) ?T {
    for (text) |c| if (!std.ascii.isDigit(c)) return null;
    return std.fmt.parseInt(T, text, 10) catch null;
}

fn percentDecode(arena: Allocator, text: []const u8) ParseError![]const u8 {
    var rest = text;
    while (std.mem.cutScalar(u8, rest, '%')) |parts| {
        _, rest = parts;
        // `percentDecodeInPlace` accepts malformed escapes.
        if (rest.len < 2 or !std.ascii.isHex(rest[0]) or !std.ascii.isHex(rest[1])) return error.InvalidUri;
        rest = rest[2..];
    }
    if (rest.len == text.len) return text;
    return std.Uri.percentDecodeInPlace(try arena.dupe(u8, text));
}

const testing = std.testing;

fn expectParse(text: []const u8, expected: Uri) !void {
    var arena: std.heap.ArenaAllocator = .init(testing.allocator);
    defer arena.deinit();
    try testing.expectEqualDeep(expected, try parse(arena.allocator(), text));
}

// Appendix A, except that here an empty vhost means "/".
test "examples from RabbitMQ's specification" {
    try expectParse("amqp://user:pass@host:10000/vhost", .{
        .host = "host",
        .port = 10000,
        .username = "user",
        .password = "pass",
        .vhost = "vhost",
    });
    try expectParse("amqp://user:passw%23rd@host:10000/vhost", .{
        .host = "host",
        .port = 10000,
        .username = "user",
        .password = "passw#rd",
        .vhost = "vhost",
    });
    try expectParse("amqp://user%61:%61pass@ho%61st:10000/v%2fhost", .{
        .host = "hoast",
        .port = 10000,
        .username = "usera",
        .password = "apass",
        .vhost = "v/host",
    });
    try expectParse("amqp://", .{});
    try expectParse("amqp://:@/", .{ .username = "", .password = "" });
    try expectParse("amqp://user@", .{ .username = "user" });
    try expectParse("amqp://user:pass@", .{ .username = "user", .password = "pass" });
    try expectParse("amqp://host", .{ .host = "host" });
    try expectParse("amqp://:10000", .{ .port = 10000 });
    try expectParse("amqp:///vhost", .{ .vhost = "vhost" });
    try expectParse("amqp://host/", .{ .host = "host" });
    try expectParse("amqp://host/%2f", .{ .host = "host", .vhost = "/" });
    try expectParse("amqp://[::1]", .{ .host = "::1" });
}

test "defaults" {
    try expectParse("amqp://host", .{ .host = "host" });
    try expectParse("amqp://user@host", .{ .host = "host", .username = "user" });
    try expectParse("amqp://user:@host", .{ .host = "host", .username = "user", .password = "" });
    try expectParse("amqps://host", .{ .tls = true, .host = "host", .port = default_tls_port });
    try expectParse("amqps://host:5673", .{ .tls = true, .host = "host", .port = 5673 });
    try expectParse("AMQP://host", .{ .host = "host" });
}

test "vhost is percent-decoded" {
    try expectParse("amqp://host/%2F", .{ .host = "host", .vhost = "/" });
    try expectParse("amqp://host/%2F%2F", .{ .host = "host", .vhost = "//" });
    try expectParse("amqp://host/%2Fslash%2F", .{ .host = "host", .vhost = "/slash/" });
    try expectParse("amqp://host/my%20vhost", .{ .host = "host", .vhost = "my vhost" });
}

test "credentials are percent-decoded" {
    try expectParse("amqp://us%40er:p%3Ass%2Fword@host", .{ .host = "host", .username = "us@er", .password = "p:ss/word" });
}

test "addresses" {
    try expectParse("amqp://192.168.1.1:1000/", .{ .host = "192.168.1.1", .port = 1000 });
    try expectParse("amqp://host:", .{ .host = "host" });
    try expectParse("amqp://[::1]:5673/v", .{ .host = "::1", .port = 5673, .vhost = "v" });
}

test "query parameters" {
    try expectParse("amqp://host/?heartbeat=10&channel_max=16&frame_max=8192&connection_timeout=500&auth_mechanism=amqplain&unknown=1", .{
        .host = "host",
        .heartbeat_s = 10,
        .channel_max = 16,
        .frame_max = 8192,
        .connect_timeout_ms = 500,
        .auth_mechanism = .amqplain,
    });
}

test "invalid URIs" {
    var arena: std.heap.ArenaAllocator = .init(testing.allocator);
    defer arena.deinit();
    const a = arena.allocator();
    try testing.expectError(error.UnsupportedScheme, parse(a, "http://host"));
    try testing.expectError(error.InvalidUri, parse(a, "amqp://host/a/b"));
    try testing.expectError(error.InvalidUri, parse(a, "amqp://ho st"));
    try testing.expectError(error.InvalidUri, parse(a, "amqp:host"));
    try testing.expectError(error.InvalidUri, parse(a, "amqp://host/my#vhost"));
    try testing.expectError(error.InvalidUri, parse(a, "amqp://host/a\x00b"));
    try testing.expectError(error.InvalidUri, parse(a, "amqp://user:100%@host"));
    try testing.expectError(error.InvalidUri, parse(a, "amqp://host/%2"));
    try testing.expectError(error.InvalidUri, parse(a, "amqp://host/%+5"));
    try testing.expectError(error.InvalidUri, parse(a, "amqp://host:70000"));
    try testing.expectError(error.InvalidUri, parse(a, "amqp://host:+5"));
    try testing.expectError(error.InvalidUri, parse(a, "amqp://::1"));
    try testing.expectError(error.InvalidUri, parse(a, "amqp://[::1"));
    try testing.expectError(error.InvalidUri, parse(a, "amqp://[]"));
    try testing.expectError(error.InvalidUri, parse(a, "amqp://[::1]5672"));
    try testing.expectError(error.InvalidQueryParameter, parse(a, "amqp://host?heartbeat"));
    try testing.expectError(error.InvalidQueryParameter, parse(a, "amqp://host?heartbeat=soon"));
    try testing.expectError(error.InvalidQueryParameter, parse(a, "amqp://host?channel_max=70000"));
    try testing.expectError(error.InvalidQueryParameter, parse(a, "amqp://host?channel_max=1_0"));
    try testing.expectError(error.UnsupportedAuthMechanism, parse(a, "amqp://host?auth_mechanism=external"));
}
