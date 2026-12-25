//! Parity tests for `inheritParentDir` and `inheritParentFile`, new in Zig 0.17: a child process
//! turns a descriptor its parent left open into a `Dir` or `File` and marks it close-on-exec.
//!
//! Both are forwarded to `Io.Threaded` on the calling thread (one `fcntl`, never the offload
//! pool). Under `.fail` they are `Io.failing`'s, which refuses.

const std = @import("std");
const builtin = @import("builtin");
const Io = std.Io;
const posix = std.posix;
const Runtime = @import("sirocco").Runtime;
const fixtures = @import("fixtures.zig");
const harness = @import("harness.zig");

const Inherited = struct { same_handle: bool, nonblocking: bool, before: bool, after: bool };

fn is_cloexec(fd: posix.fd_t) bool {
    const flags = posix.system.fcntl(fd, posix.F.GETFD, @as(usize, 0));
    return @as(usize, @intCast(flags)) & posix.FD_CLOEXEC != 0;
}

fn inherit_file(io: Io) !Inherited {
    var ends: [2]posix.fd_t = undefined;
    const rc = posix.system.pipe(&ends);
    try std.testing.expectEqual(posix.E.SUCCESS, posix.errno(rc));
    defer for (ends) |fd| {
        _ = posix.system.close(fd);
    };

    const before = is_cloexec(ends[0]);
    const file = try io.vtable.inheritParentFile(io.userdata, ends[0], .{ .nonblocking = true });
    return .{
        .same_handle = file.handle == ends[0],
        .nonblocking = file.flags.nonblocking,
        .before = before,
        .after = is_cloexec(ends[0]),
    };
}

/// The directory's kind, read through the inherited handle.
fn inherit_dir(io: Io) !Io.File.Kind {
    const opened = try Io.Dir.cwd().openDir(io, ".", .{});
    const dir = try io.vtable.inheritParentDir(io.userdata, opened.handle);
    defer dir.close(io);

    try std.testing.expectEqual(opened.handle, dir.handle);
    return (try dir.statFile(io, ".", .{})).kind;
}

test "an inherited file keeps its handle and flags and becomes close-on-exec, as the baseline" {
    // The descriptor under test comes from `pipe` and is read back with `fcntl`.
    if (builtin.os.tag == .windows) return error.SkipZigTest;
    var rt = try fixtures.init_runtime(.forward);
    defer rt.deinit();

    try harness.expectSameResult(&rt, inherit_file, .{});
    try harness.expectSameResultInFiber(&rt, inherit_file, .{});
    const expected: Inherited = .{
        .same_handle = true,
        .nonblocking = true,
        .before = false,
        .after = true,
    };
    try std.testing.expectEqual(expected, try inherit_file(rt.io()));
}

test "an inherited directory is usable, as the baseline" {
    var rt = try fixtures.init_runtime(.forward);
    defer rt.deinit();

    try harness.expectSameResult(&rt, inherit_dir, .{});
    try harness.expectSameResultInFiber(&rt, inherit_dir, .{});
    try std.testing.expectEqual(Io.File.Kind.directory, try inherit_dir(rt.io()));
}

test "the inherit slots refuse under .fail, so no test leans on the fallback" {
    // The descriptor under test comes from `pipe` and is read back with `fcntl`.
    if (builtin.os.tag == .windows) return error.SkipZigTest;
    var rt: Runtime = try fixtures.init_runtime(.fail);
    defer rt.deinit();

    try std.testing.expectError(error.UnsupportedOperation, inherit_file(rt.io()));
}
