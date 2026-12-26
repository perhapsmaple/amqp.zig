//! SASL mechanisms for `connection.start-ok`.

const std = @import("std");
const Allocator = std.mem.Allocator;

pub const Mechanism = enum {
    plain,
    amqplain,

    pub fn name(mechanism: Mechanism) []const u8 {
        return switch (mechanism) {
            .plain => "PLAIN",
            .amqplain => "AMQPLAIN",
        };
    }

    /// Ignores case.
    pub fn fromName(text: []const u8) ?Mechanism {
        for (std.enums.values(Mechanism)) |mechanism| {
            if (std.ascii.eqlIgnoreCase(text, mechanism.name())) return mechanism;
        }
        return null;
    }
};

/// Whether `mechanism` is in the broker's space-separated list.
pub fn isOffered(server_mechanisms: []const u8, mechanism: Mechanism) bool {
    var it = std.mem.tokenizeScalar(u8, server_mechanisms, ' ');
    while (it.next()) |offered| {
        if (std.mem.eql(u8, offered, mechanism.name())) return true;
    }
    return false;
}

pub const ResponseError = Allocator.Error || error{CredentialsTooLong};

/// Returns the `response` argument of `connection.start-ok`. Caller owns the
/// returned memory, which contains the password.
pub fn response(gpa: Allocator, mechanism: Mechanism, username: []const u8, password: []const u8) ResponseError![]u8 {
    if (username.len > std.math.maxInt(u16) or password.len > std.math.maxInt(u16)) return error.CredentialsTooLong;
    switch (mechanism) {
        // RFC 4616, with an empty authorization identity.
        .plain => return std.mem.concat(gpa, u8, &.{ "\x00", username, "\x00", password }),
        // A field table without its length.
        .amqplain => {
            var username_len: [4]u8 = undefined;
            var password_len: [4]u8 = undefined;
            std.mem.writeInt(u32, &username_len, @intCast(username.len), .big);
            std.mem.writeInt(u32, &password_len, @intCast(password.len), .big);
            return std.mem.concat(gpa, u8, &.{
                "\x05LOGINS",    &username_len, username,
                "\x08PASSWORDS", &password_len, password,
            });
        },
    }
}

const testing = std.testing;

test "PLAIN response" {
    const bytes = try response(testing.allocator, .plain, "guest", "secret");
    defer testing.allocator.free(bytes);
    try testing.expectEqualSlices(u8, "\x00guest\x00secret", bytes);
}

test "AMQPLAIN response" {
    const bytes = try response(testing.allocator, .amqplain, "guest", "secret");
    defer testing.allocator.free(bytes);
    try testing.expectEqualSlices(
        u8,
        "\x05LOGINS\x00\x00\x00\x05guest" ++ "\x08PASSWORDS\x00\x00\x00\x06secret",
        bytes,
    );
}

test "mechanism lookup" {
    try testing.expect(isOffered("AMQPLAIN PLAIN", .plain));
    try testing.expect(isOffered("AMQPLAIN PLAIN", .amqplain));
    try testing.expect(!isOffered("EXTERNAL", .plain));
    try testing.expect(!isOffered("PLAINTEXT", .plain));
    try testing.expectEqual(Mechanism.amqplain, Mechanism.fromName("amqplain").?);
    try testing.expectEqual(null, Mechanism.fromName("EXTERNAL"));
}
