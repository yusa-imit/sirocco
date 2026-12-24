//! Ancillary data on the socket data path: `net_read.control` and `net_write.control`, which Zig
//! 0.17 added when the data-path slots became operations of `operate`. A descriptor passed with
//! `SCM_RIGHTS` over a Unix stream shows that the bytes, the control length and the truncation flag
//! are `Io.Threaded`'s, and that a read which parks first still delivers the control data.
//!
//! The scenarios build their own sockets from the `Io` they are given and return values without
//! pointers, as in `net_data.zig`.

const std = @import("std");
const Io = std.Io;
const posix = std.posix;
const cmsg = Io.net.cmsg;
const Runtime = @import("sirocco").Runtime;
const fixtures = @import("fixtures.zig");
const harness = @import("harness.zig");

const fibers_supported = Runtime.fibers_supported;
const evented = fixtures.backend != .threaded;

const Stream = Io.net.Stream;
const UnixAddress = Io.net.UnixAddress;

/// `SCM_RIGHTS` is 1 on every target sirocco's fibers run on; std does not name it on Darwin.
const scm_rights: c_int = 1;
const control_len_max: usize = cmsg.space(@sizeOf(posix.fd_t));

const ControlBuffer = [control_len_max]u8;

/// One `SCM_RIGHTS` message that carries `fd`.
fn rights_message(fd: posix.fd_t) ControlBuffer {
    var storage: ControlBuffer align(Io.net.cmsg_align) = @splat(0);
    const header: *align(Io.net.cmsg_align) posix.cmsghdr = @ptrCast(&storage);
    header.* = .{
        .len = @intCast(cmsg.len(@sizeOf(posix.fd_t))),
        .level = posix.SOL.SOCKET,
        .type = scm_rights,
    };
    @memcpy(cmsg.data(header), std.mem.asBytes(&fd));
    return storage;
}

fn accept_one(io: Io, server: *Io.net.Server) Io.net.Server.AcceptError!Stream {
    return server.accept(io);
}

fn connect_unix(io: Io, address: UnixAddress) UnixAddress.ConnectError!Stream {
    return address.connect(io);
}

const Pair = struct {
    client: Stream,
    served: Stream,

    fn open(io: Io) !Pair {
        var path_buffer: [96]u8 = undefined;
        // The stack address differs per process (ASLR) and per fiber, which keeps runs apart.
        const path = try std.fmt.bufPrint(&path_buffer, "/tmp/sirocco-control-{x}.sock", .{
            @intFromPtr(&path_buffer),
        });
        Io.Dir.deleteFileAbsolute(io, path) catch {};
        defer Io.Dir.deleteFileAbsolute(io, path) catch {};

        const address = try UnixAddress.init(path);
        var server = try address.listen(io, .{});
        defer server.deinit(io);

        var accepting = io.async(accept_one, .{ io, &server });
        var connecting = io.async(connect_unix, .{ io, address });
        const client = try connecting.await(io);
        errdefer client.close(io);

        return .{ .client = client, .served = try accepting.await(io) };
    }

    fn close(pair: Pair, io: Io) void {
        pair.client.close(io);
        pair.served.close(io);
    }
};

/// Writes one byte with a descriptor attached.
fn send_descriptor(io: Io, stream: Stream, fd: posix.fd_t) !usize {
    const control = rights_message(fd);
    const result = try io.operate(.{ .net_write = .{
        .socket_handle = stream.socket.handle,
        .data = &.{"d"},
        .control = &control,
    } });
    return try result.net_write;
}

const Outcome = struct {
    sent: usize,
    data_len: usize,
    control_len: usize,
    truncated: bool,
    /// The byte that came out of the pipe after it was written to the received descriptor.
    piped: u8,
    cloexec: bool,
};

/// Reads the byte and the descriptor, then writes through the descriptor.
fn receive_descriptor(io: Io, stream: Stream) !Outcome {
    var byte: [4]u8 = undefined;
    var bufs = [_][]u8{&byte};
    var control: ControlBuffer align(Io.net.cmsg_align) = undefined;
    const got = try stream.readWithControl(io, &bufs, &control);
    var out: Outcome = .{
        .sent = 0,
        .data_len = got.data_len,
        .control_len = got.control_len,
        .truncated = got.control_truncated,
        .piped = 0,
        .cloexec = false,
    };
    var messages: cmsg.Iterator = .{ .control = control[0..got.control_len] };
    const message = messages.next() orelse return out;
    try std.testing.expectEqual(scm_rights, message.header.type);
    const fd = std.mem.bytesToValue(posix.fd_t, message.data[0..@sizeOf(posix.fd_t)]);
    defer _ = posix.system.close(fd);

    const flags = posix.system.fcntl(fd, posix.F.GETFD, @as(usize, 0));
    out.cloexec = @as(usize, @intCast(flags)) & posix.FD_CLOEXEC != 0;
    try std.testing.expect(posix.system.write(fd, "p", 1) == 1);
    return out;
}

const Pipe = struct {
    ends: [2]posix.fd_t,

    fn open() !Pipe {
        var ends: [2]posix.fd_t = undefined;
        const rc = posix.system.pipe(&ends);
        try std.testing.expectEqual(posix.E.SUCCESS, posix.errno(rc));
        return .{ .ends = ends };
    }

    fn close(pipe: Pipe) void {
        for (pipe.ends) |fd| _ = posix.system.close(fd);
    }

    fn read_byte(pipe: Pipe) !u8 {
        var byte: [1]u8 = undefined;
        try std.testing.expect(posix.system.read(pipe.ends[0], &byte, 1) == 1);
        return byte[0];
    }
};

/// The descriptor is on its way before the read starts.
fn pass_descriptor(io: Io) !Outcome {
    const pair = try Pair.open(io);
    defer pair.close(io);

    const pipe = try Pipe.open();
    defer pipe.close();

    const sent = try send_descriptor(io, pair.client, pipe.ends[1]);
    var out = try receive_descriptor(io, pair.served);
    out.sent = sent;
    out.piped = try pipe.read_byte();
    return out;
}

test "a descriptor sent as ancillary data arrives usable, as the baseline" {
    if (!fibers_supported) return error.SkipZigTest;
    var rt = try fixtures.init_runtime(.forward);
    defer rt.deinit();

    try harness.expectSameResultInFiber(&rt, pass_descriptor, .{});
    const got = try harness.call_in_fiber(rt.io(), pass_descriptor, .{});
    try std.testing.expectEqual(@as(usize, 1), got.sent);
    try std.testing.expectEqual(@as(usize, 1), got.data_len);
    try std.testing.expect(got.control_len >= cmsg.len(@sizeOf(posix.fd_t)));
    try std.testing.expect(!got.truncated);
    try std.testing.expectEqual(@as(u8, 'p'), got.piped);
    if (@hasDecl(posix.MSG, "CMSG_CLOEXEC")) try std.testing.expect(got.cloexec);
}

/// The reader offers room for the message header alone: the byte arrives, the descriptor does not.
fn pass_truncated(io: Io) !Io.net.Stream.ReadResult {
    const pair = try Pair.open(io);
    defer pair.close(io);

    const pipe = try Pipe.open();
    defer pipe.close();

    try std.testing.expectEqual(@as(usize, 1), try send_descriptor(io, pair.client, pipe.ends[1]));
    var byte: [4]u8 = undefined;
    var bufs = [_][]u8{&byte};
    var control: [@sizeOf(posix.cmsghdr)]u8 align(Io.net.cmsg_align) = undefined;
    return pair.served.readWithControl(io, &bufs, &control);
}

test "ancillary data without room for it is cut and flagged, as the baseline" {
    if (!fibers_supported) return error.SkipZigTest;
    var rt = try fixtures.init_runtime(.forward);
    defer rt.deinit();

    try harness.expectSameResultInFiber(&rt, pass_truncated, .{});
    const got = try harness.call_in_fiber(rt.io(), pass_truncated, .{});
    try std.testing.expectEqual(@as(usize, 1), got.data_len);
    try std.testing.expect(got.control_truncated);
}

/// The read is parked before the descriptor is sent.
fn pass_late(io: Io, rt: *Runtime) !Outcome {
    const pair = try Pair.open(io);
    defer pair.close(io);

    const pipe = try Pipe.open();
    defer pipe.close();

    var receiving = io.async(receive_descriptor, .{ io, pair.served });
    try io.sleep(.fromMilliseconds(2), .awake); // Lets the reader run into the would-block.
    try std.testing.expect(rt.sched.armed_any());
    const sent = try send_descriptor(io, pair.client, pipe.ends[1]);
    var out = try receiving.await(io);
    out.sent = sent;
    out.piped = try pipe.read_byte();
    return out;
}

test "a read that parks before the descriptor is sent still delivers it" {
    if (!fibers_supported or !evented) return error.SkipZigTest;
    var rt = try fixtures.init_runtime(.forward);
    defer rt.deinit();

    const got = try harness.call_in_fiber(rt.io(), pass_late, .{&rt});
    try std.testing.expectEqual(@as(usize, 1), got.sent);
    try std.testing.expectEqual(@as(usize, 1), got.data_len);
    try std.testing.expect(!got.truncated);
    try std.testing.expectEqual(@as(u8, 'p'), got.piped);
    try std.testing.expect(!rt.sched.armed_any());
}
