//! amqp.zig: an AMQP 0-9-1 (RabbitMQ) client built on `std.Io`.

const std = @import("std");

/// Wire codec internals. Public for tests and tools; not a stable API.
pub const wire = struct {
    pub const frame = @import("wire/frame.zig");
    pub const field_table = @import("wire/field_table.zig");
    pub const content = @import("wire/content.zig");
    pub const primitives = @import("wire/primitives.zig");
};

/// Generated AMQP methods. Public for tests and tools; not a stable API.
pub const protocol = @import("protocol/spec.zig");

pub const errors = @import("errors.zig");
pub const handshake = @import("handshake.zig");
pub const sasl = @import("sasl.zig");
pub const uri = @import("uri.zig");

test {
    _ = @import("protocol/tests.zig");
    std.testing.refAllDecls(@This());
    std.testing.refAllDecls(wire);
}
