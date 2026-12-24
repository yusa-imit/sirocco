//! Stream reads, writes and sends inside an `Io.Batch`. Since Zig 0.17 `net_read`, `net_write` and
//! `net_send` are operations, so a batch, and with it `Io.operateTimeout`, can hold them. On the
//! evented backends they park like a batch of `net_receive`s (`src/batch_park.zig`), each on its
//! own direction of its socket: other fibers run, and a deadline, a cancel or a close ends it.
//!
//! The rules of `batch.zig` apply, the oracle caveat included: the baseline is awaited with
//! `awaitAsync`, or concurrently only on operations that are idle at entry.

const std = @import("std");
const Io = std.Io;
const posix = std.posix;
const Runtime = @import("sirocco").Runtime;
const fixtures = @import("fixtures.zig");
const harness = @import("harness.zig");
const data = @import("net_data.zig");

const fibers_supported = Runtime.fibers_supported;
const evented = fixtures.backend != .threaded;

const Address = Io.net.IpAddress;
const Handle = Io.net.Socket.Handle;
const Stream = Io.net.Stream;
const Kind = data.Kind;
const init_rt = data.init_rt;
const connect_pair = data.connect_pair;
const pair_close = data.pair_close;
const raw_write = data.raw_write;
const read_some = data.read_some;

const awaits_max: u32 = 1 << 16;

fn milliseconds(count: i64) Io.Timeout {
    return .{ .duration = .{ .raw = .fromMilliseconds(count), .clock = .awake } };
}

// ---------------------------------------------------------------- (1) one batch, all three

const Mixed = struct { read: usize, wrote: usize, sent: usize, failed: u32, arrived: usize };

/// A read with data waiting, a write with room and a datagram, in one batch.
fn scenario_mixed(io: Io) !Mixed {
    const pair = try connect_pair(io);
    defer pair_close(io, pair);

    const any_port: Address = .{ .ip4 = .loopback(0) };
    const receiver = try any_port.bind(io, .{ .mode = .dgram });
    defer receiver.close(io);

    const sender = try any_port.bind(io, .{ .mode = .dgram });
    defer sender.close(io);

    _ = try raw_write(io, pair.client.socket.handle, "abcde");
    var buffer: [16]u8 = undefined;
    var bufs = [_][]u8{&buffer};
    var messages = [_]Io.net.OutgoingMessage{
        .{ .address = &receiver.address, .data_ptr = "gram", .data_len = 4 },
    };
    var storage: [3]Io.Operation.Storage = undefined;
    var batch: Io.Batch = .init(&storage);
    defer batch.cancel(io);

    batch.addAt(0, .{ .net_read = .{ .socket_handle = pair.served.socket.handle, .data = &bufs } });
    batch.addAt(1, .{ .net_write = .{
        .socket_handle = pair.served.socket.handle,
        .header = "he",
        .data = &.{ "ad", "x" },
        .splat = 3,
    } });
    batch.addAt(2, .{ .net_send = .{
        .socket_handle = sender.handle,
        .messages = &messages,
        .flags = .{},
    } });
    var out: Mixed = .{ .read = 0, .wrote = 0, .sent = 0, .failed = 0, .arrived = 0 };
    var done: u32 = 0;
    for (0..awaits_max) |_| {
        if (done == 3) break;
        try batch.awaitAsync(io);
        while (batch.next()) |completion| {
            done += 1;
            switch (completion.result) {
                .net_read => |result| out.read = (try result).data_len,
                .net_write => |result| out.wrote = try result,
                .net_send => |result| {
                    if (result[0] != null) out.failed += 1;
                    out.sent = result[1];
                },
                else => return error.TestUnexpectedResult,
            }
        }
    }
    out.arrived = try read_some(io, pair.client.socket.handle);
    return out;
}

test "a stream read, a stream write and a datagram complete in one batch, as the baseline" {
    if (!fibers_supported) return error.SkipZigTest;
    var rt = try init_rt();
    defer rt.deinit();

    try harness.expectSameResultInFiber(&rt, scenario_mixed, .{});
    const got = try harness.call_in_fiber(rt.io(), scenario_mixed, .{});
    const expected: Mixed = .{ .read = 5, .wrote = 7, .sent = 1, .failed = 0, .arrived = 7 };
    try std.testing.expectEqual(expected, got);
    try std.testing.expectEqual(@as(u32, 0), rt.sockets.count());
}

// ---------------------------------------------------------------- (2) a timed read

fn read_timed(io: Io, handle: Handle, timeout: Io.Timeout) !usize {
    var buffer: [16]u8 = undefined;
    var bufs = [_][]u8{&buffer};
    const operation: Io.Operation = .{ .net_read = .{ .socket_handle = handle, .data = &bufs } };
    const result = try io.operateTimeout(operation, timeout);
    return (try result.net_read).data_len;
}

const Idle = struct { timed_out: bool, later: usize };

fn scenario_read_idle(io: Io) !Idle {
    const pair = try connect_pair(io);
    defer pair_close(io, pair);

    const handle = pair.served.socket.handle;
    var out: Idle = .{ .timed_out = false, .later = 0 };
    if (read_timed(io, handle, milliseconds(10))) |_| {} else |err| switch (err) {
        error.Timeout => out.timed_out = true,
        else => return err,
    }
    // The timed-out read took nothing: the next one gets every byte.
    _ = try raw_write(io, pair.client.socket.handle, "late");
    out.later = try read_timed(io, handle, milliseconds(5_000));
    return out;
}

test "an idle timed read ends in Timeout and loses no byte, as the baseline" {
    if (!fibers_supported) return error.SkipZigTest;
    var rt = try init_rt();
    defer rt.deinit();

    try harness.expectSameResultInFiber(&rt, scenario_read_idle, .{});
    const got = try harness.call_in_fiber(rt.io(), scenario_read_idle, .{});
    try std.testing.expect(got.timed_out);
    try std.testing.expectEqual(@as(usize, 4), got.later);
    if (evented) try std.testing.expect(!rt.sched.armed_any());
}

fn write_later(io: Io, handle: Handle, delay_ms: i64) !usize {
    try io.sleep(.fromMilliseconds(delay_ms), .awake);
    return raw_write(io, handle, "wake");
}

fn scenario_read_late(io: Io) !usize {
    const pair = try connect_pair(io);
    defer pair_close(io, pair);

    var writing = io.async(write_later, .{ io, pair.client.socket.handle, @as(i64, 5) });
    const got = try read_timed(io, pair.served.socket.handle, milliseconds(5_000));
    try std.testing.expectEqual(@as(usize, 4), try writing.await(io));
    return got;
}

test "a timed read wakes when another fiber of the same carrier writes" {
    if (!fibers_supported or !evented) return error.SkipZigTest;
    var rt = try init_rt();
    defer rt.deinit();

    const got = try harness.call_in_fiber(rt.io(), scenario_read_late, .{});
    try std.testing.expectEqual(@as(usize, 4), got);
    try std.testing.expect(!rt.sched.armed_any());
}

// ---------------------------------------------------------------- (3) cancel and close

fn read_kind(io: Io, handle: Handle) Kind {
    return data.kind_of_result(read_timed(io, handle, milliseconds(5_000)));
}

fn scenario_read_cancel(io: Io) !Kind {
    const pair = try connect_pair(io);
    defer pair_close(io, pair);

    var reading = io.async(read_kind, .{ io, pair.served.socket.handle });
    try io.sleep(.fromMilliseconds(3), .awake);
    return reading.cancel(io);
}

test "a cancel ends a timed read with Canceled" {
    if (!fibers_supported or !evented) return error.SkipZigTest;
    var rt = try init_rt();
    defer rt.deinit();

    try harness.expectSameResultInFiber(&rt, scenario_read_cancel, .{});
    const got = try harness.call_in_fiber(rt.io(), scenario_read_cancel, .{});
    try std.testing.expectEqual(Kind.Canceled, got);
    try std.testing.expect(!rt.sched.armed_any());
    try std.testing.expectEqual(@as(u32, 0), rt.sockets.count());
}

/// The socket is closed while the read waits, and its fd number is reused at once by a stream that
/// has bytes to read: the waiting read must see the close, never those bytes.
fn scenario_read_reused(io: Io) !Kind {
    const pair = try connect_pair(io);
    defer pair.client.close(io);

    const handle = pair.served.socket.handle;
    var reading = io.async(read_kind, .{ io, handle });
    try io.sleep(.fromMilliseconds(3), .awake);
    pair.served.close(io);
    const next = try connect_pair(io);
    defer pair_close(io, next);

    _ = try raw_write(io, next.client.socket.handle, "other");
    _ = try raw_write(io, next.served.socket.handle, "other");
    const reused = next.client.socket.handle == handle or next.served.socket.handle == handle;
    try std.testing.expect(reused);
    return reading.await(io);
}

test "a timed read on a closed socket is SocketUnconnected even when the fd is reused" {
    if (!fibers_supported or !evented) return error.SkipZigTest;
    var rt = try init_rt();
    defer rt.deinit();

    const got = try harness.call_in_fiber(rt.io(), scenario_read_reused, .{});
    try std.testing.expectEqual(Kind.SocketUnconnected, got);
    try std.testing.expect(!rt.sched.armed_any());
}

// ---------------------------------------------------------------- (4) a full socket

const chunk: [64 * 1024]u8 = @splat('w');

fn write_timed(io: Io, handle: Handle, timeout: Io.Timeout) !usize {
    const operation: Io.Operation = .{ .net_write = .{
        .socket_handle = handle,
        .data = &.{&chunk},
    } };
    return (try io.operateTimeout(operation, timeout)).net_write;
}

const Full = struct { offered: u64, received: u64, resumed: usize };

/// Fills the socket until a timed write runs out of time, then drains it under a second one.
fn scenario_write_full(io: Io) !Full {
    const pair = try connect_pair(io);
    defer pair_close(io, pair);

    var out: Full = .{ .offered = 0, .received = 0, .resumed = 0 };
    for (0..awaits_max) |_| {
        out.offered += write_timed(io, pair.client.socket.handle, milliseconds(20)) catch |err|
            switch (err) {
                error.Timeout => break,
                else => return err,
            };
    } else return error.TestUnexpectedResult;
    var draining = io.async(drain, .{ io, pair.served.socket.handle });
    out.resumed = try write_timed(io, pair.client.socket.handle, milliseconds(5_000));
    out.offered += out.resumed;
    try data.raw_shutdown(io, pair.client.socket.handle, .send);
    out.received = try draining.await(io);
    return out;
}

fn drain(io: Io, handle: Handle) !u64 {
    var buffer: [32 * 1024]u8 = undefined;
    var bufs = [_][]u8{&buffer};
    var total: u64 = 0;
    for (0..1 << 24) |_| {
        const count = try data.raw_read(io, handle, &bufs);
        if (count == 0) return total;
        total += count;
    }
    return error.TestUnexpectedResult;
}

test "a timed write to a full socket ends in Timeout and resumes when the peer reads" {
    if (!fibers_supported or !evented) return error.SkipZigTest;
    var rt = try init_rt();
    defer rt.deinit();

    const got = try harness.call_in_fiber(rt.io(), scenario_write_full, .{});
    try std.testing.expect(got.resumed > 0);
    try std.testing.expectEqual(got.offered, got.received);
    try std.testing.expect(!rt.sched.armed_any());
}

// ---------------------------------------------------------------- (5) a timed send

fn scenario_send_timed(io: Io) !usize {
    const any_port: Address = .{ .ip4 = .loopback(0) };
    const receiver = try any_port.bind(io, .{ .mode = .dgram });
    defer receiver.close(io);

    const sender = try any_port.bind(io, .{ .mode = .dgram });
    defer sender.close(io);

    try sender.sendTimeout(io, &receiver.address, "timed", milliseconds(5_000));
    var buffer: [16]u8 = undefined;
    return (try receiver.receive(io, &buffer)).data.len;
}

test "Socket.sendTimeout delivers its datagram, as the baseline" {
    if (!fibers_supported) return error.SkipZigTest;
    var rt = try init_rt();
    defer rt.deinit();

    try harness.expectSameResultInFiber(&rt, scenario_send_timed, .{});
    const got = try harness.call_in_fiber(rt.io(), scenario_send_timed, .{});
    try std.testing.expectEqual(@as(usize, 5), got);
}
