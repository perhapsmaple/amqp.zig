const std = @import("std");

pub fn build(b: *std.Build) void {
    const target = b.standardTargetOptions(.{});
    const optimize = b.standardOptimizeOption(.{});

    const amqp_module = b.addModule("amqp", .{
        .root_source_file = b.path("src/amqp.zig"),
        .target = target,
        .optimize = optimize,
    });

    const test_step = b.step("test", "Run unit tests");
    const amqp_tests = b.addTest(.{ .root_module = amqp_module });
    test_step.dependOn(&b.addRunArtifact(amqp_tests).step);

    const codegen_module = b.createModule(.{
        .root_source_file = b.path("tools/codegen.zig"),
        .target = b.graph.host,
    });
    const codegen_exe = b.addExecutable(.{ .name = "codegen", .root_module = codegen_module });
    const codegen_args: []const []const u8 = &.{ "spec/amqp-rabbitmq-0.9.1.json", "src/protocol/spec.zig" };

    const codegen_run = b.addRunArtifact(codegen_exe);
    codegen_run.setCwd(b.path("."));
    codegen_run.addArgs(codegen_args);
    codegen_run.has_side_effects = true;
    const codegen_step = b.step("codegen", "Regenerate src/protocol/spec.zig");
    codegen_step.dependOn(&codegen_run.step);

    const codegen_check_run = b.addRunArtifact(codegen_exe);
    codegen_check_run.setCwd(b.path("."));
    codegen_check_run.addArgs(codegen_args);
    codegen_check_run.addArg("--check");
    codegen_check_run.has_side_effects = true;
    const codegen_check_step = b.step("codegen-check", "Fail if src/protocol/spec.zig is out of date");
    codegen_check_step.dependOn(&codegen_check_run.step);

    const codegen_tests = b.addTest(.{ .root_module = codegen_module });
    test_step.dependOn(&b.addRunArtifact(codegen_tests).step);

    const fmt_step = b.step("fmt", "Check formatting");
    fmt_step.dependOn(&b.addFmt(.{
        .paths = &.{ b.path("build.zig"), b.path("build.zig.zon"), b.path("src"), b.path("tools") },
        .check = true,
    }).step);
}
