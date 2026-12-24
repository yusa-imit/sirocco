//! sirocco.net_data — the native socket data path on the evented poller (plan 004 item 5,
//! ADR 0003 section 3): the `net_read` (`recvmsg`), `net_write` (`sendmsg` over `header`, `data`
//! and `splat`) and `net_send` (`sendmsg` per datagram, partial count) operations, which
//! `src/submit.zig` dispatches from the `operate` slot, and the `netShutdown` slot. `netClose`,
//! which disarms and unparks waiters before `close(2)`, lives in `src/net.zig` with the creation
//! slots.
//!
//! Purpose: a read or write on a socket in the `sockets_max` registry is one non-blocking syscall.
//! A would-block arms the poller and parks the fiber (`net.wait_for`); the event, a cancel or a
//! close ends the park, and the call retries. A close under the call ends it with
//! `error.SocketUnconnected` without touching the fd again. Dispatch per ADR: registered handle on
//! a fiber: park on would-block; registered handle off a fiber: `poll(2)` on would-block; a foreign
//! handle (or any handle under `.threaded`, whose registry is empty) takes the `operate` offload
//! thunk. A close under an off-fiber caller blocked in `poll(2)` is a caller bug: it has no
//! registry entry to wake it. So is a call that starts after a close: the handle is no longer in
//! the registry, so it takes the foreign path. Only a call already parked is ended by a close.
//! `netShutdown`, which never blocks, calls the baseline slot directly.
//!
//! The `*_once` functions are one attempt each, `error.WouldBlock` when nothing moved; the waiting
//! forms loop over them and `src/batch_sweep.zig` calls them for the operations of a batch.
//! Ancillary data (`control`) goes to the kernel as the caller's own buffer, both ways.
//!
//! Invariants: no allocation after init, no recursion, every retry loop bounded by
//! `net.wakeups_max`. A write returns the bytes the kernel took, which may be fewer than offered,
//! as `Io.net.Stream.Writer` expects. `header` and `data` reach the kernel as iovecs of the
//! caller's own buffers; only a one-byte `splat` pattern is materialized, into a stack fill of
//! `fill_len` bytes (as `Io.Threaded` does), so one call carries up to `sys.iovecs_max` x
//! `fill_len` repeated bytes. Cost per call: one syscall, at most `sys.iovecs_max` x 16 bytes of
//! iovec plus `fill_len` bytes of stack.

const std = @import("std");
const stdx = @import("stdx.zig");
const Sched = @import("sched.zig");
const Runtime = @import("runtime.zig");
const concurrency = @import("concurrency.zig");
const net = @import("net.zig");
const sys = @import("backend/sys.zig");

const Io = std.Io;
const posix = std.posix;
const assert = stdx.assert;
const fd_t = sys.fd_t;
const Socket = Io.net.Socket;
const Stream = Io.net.Stream;
const NetRead = Io.Operation.NetRead;
const NetWrite = Io.Operation.NetWrite;
const NetSend = Io.Operation.NetSend;

/// Bytes of the stack fill a one-byte `splat` pattern is expanded into.
pub const fill_len: u32 = 256;

/// `net_read`: attempts `read_once` until it moves something, waiting for readiness in between.
/// Preconditions: `r` is not `.fallback` and its pending cancel was already checked.
pub fn read(rt: *Runtime, r: net.Route, o: NetRead) Io.Cancelable!NetRead.Result {
    const E = Stream.Reader.Error;
    const R = NetRead.Result;
    const closed = error.SocketUnconnected;
    assert(r != .fallback);
    assert(o.socket_handle >= 0);
    for (0..net.wakeups_max) |_| {
        if (read_once(o)) |result| {
            return result;
        } else |err| switch (err) {
            error.WouldBlock => {
                net.wait_for(E, rt, r, o.socket_handle, .read, closed) catch |wait_err| {
                    switch (wait_err) {
                        error.Canceled => return error.Canceled,
                        else => |e| return @as(R, e),
                    }
                };
            },
        }
    }
    return @as(R, net.narrow(NetRead.Error, error.WouldBlock));
}

/// One non-blocking `recvmsg` into the non-empty buffers of `o.data` and into `o.control`: the
/// result `Io.Threaded` reports (0 bytes is end of stream), or `error.WouldBlock`.
pub fn read_once(o: NetRead) error{WouldBlock}!NetRead.Result {
    const R = NetRead.Result;
    assert(o.socket_handle >= 0);
    var iovecs: [sys.iovecs_max]posix.iovec = undefined; // `iovecs_read` fills what it returns.
    const iov = iovecs_read(o.data, &iovecs);
    var msg: posix.msghdr = .{
        .name = null,
        .namelen = 0,
        .iov = &iovecs,
        .iovlen = @intCast(iov.len),
        // The kernel checks the pointer only for a non-zero length; `Io.Threaded` passes it as is.
        .control = o.control.ptr,
        .controllen = @intCast(o.control.len),
        .flags = 0,
    };
    for (0..net.wakeups_max) |_| {
        if (sys.recvmsg(o.socket_handle, &msg, read_bits)) |count| {
            assert(msg.controllen <= o.control.len);
            return @as(R, .{
                .data_len = count,
                .control_len = @intCast(msg.controllen),
                .control_truncated = (msg.flags & posix.MSG.CTRUNC) != 0,
            });
        } else |err| switch (err) {
            error.WouldBlock => return error.WouldBlock,
            error.Interrupted => continue,
            else => return @as(R, net.narrow(NetRead.Error, err)),
        }
    }
    return error.WouldBlock;
}

/// The `MSG` bits of a `net_read`: a descriptor received in `control` is close-on-exec where the
/// kernel can do it in the call, as `Io.Threaded` asks.
const read_bits: u32 = if (@hasDecl(posix.MSG, "CMSG_CLOEXEC")) posix.MSG.CMSG_CLOEXEC else 0;

/// `net_write`: attempts `write_once` until the kernel takes something, waiting for readiness in
/// between. Preconditions as `read`.
pub fn write(rt: *Runtime, r: net.Route, o: NetWrite) Io.Cancelable!NetWrite.Result {
    const E = Stream.Writer.Error;
    const R = NetWrite.Result;
    const closed = error.SocketUnconnected;
    assert(r != .fallback);
    assert(o.socket_handle >= 0);
    for (0..net.wakeups_max) |_| {
        if (write_once(o)) |result| {
            return result;
        } else |err| switch (err) {
            error.WouldBlock => {
                net.wait_for(E, rt, r, o.socket_handle, .write, closed) catch |wait_err| {
                    switch (wait_err) {
                        error.Canceled => return error.Canceled,
                        else => |e| return @as(R, e),
                    }
                };
            },
        }
    }
    return @as(R, net.narrow(NetWrite.Error, error.WouldBlock));
}

/// One non-blocking `sendmsg` of `o`: the bytes the kernel took, or `error.WouldBlock`.
pub fn write_once(o: NetWrite) error{WouldBlock}!NetWrite.Result {
    const R = NetWrite.Result;
    assert(o.socket_handle >= 0);
    var iovecs: [sys.iovecs_max]posix.iovec_const = undefined; // `count` entries are filled.
    var fill: [fill_len]u8 = undefined; // Written by `iovecs_write` before any iovec views it.
    const count = iovecs_write(&iovecs, &fill, o.header, o.data, o.splat);
    const msg = msghdr_of(iovecs[0..count], o.control);
    for (0..net.wakeups_max) |_| {
        if (sys.sendmsg(o.socket_handle, &msg, 0)) |sent| {
            return @as(R, sent);
        } else |err| switch (err) {
            error.WouldBlock => return error.WouldBlock,
            error.Interrupted => continue,
            else => return @as(R, net.narrow(NetWrite.Error, err)),
        }
    }
    return error.WouldBlock;
}

/// `net_send`: every message in order, waiting for readiness where one would block. Preconditions
/// as `read`. As `Io.Threaded`: a cancel before the first message went out is `error.Canceled`;
/// after that the count is reported and the request stays pending for the next cancelation point.
pub fn send(rt: *Runtime, r: net.Route, o: NetSend) Io.Cancelable!NetSend.Result {
    assert(r != .fallback);
    assert(o.socket_handle >= 0);
    const bits = send_flags(o.flags);
    for (o.messages, 0..) |*message, index| {
        send_wait(rt, r, o.socket_handle, message, bits) catch |err| switch (err) {
            error.Canceled => {
                if (index == 0) return error.Canceled;
                rt.io().recancel();
                return .{ null, index };
            },
            else => |e| return .{ e, index },
        };
    }
    return .{ null, o.messages.len };
}

/// One pass over the messages of `o` that never waits: the count that went out before the first
/// would-block, or `error.WouldBlock` when that is none of them.
pub fn send_once(o: NetSend) error{WouldBlock}!NetSend.Result {
    assert(o.socket_handle >= 0);
    const bits = send_flags(o.flags);
    for (o.messages, 0..) |*message, index| {
        send_message(o.socket_handle, message, bits) catch |err| switch (err) {
            error.WouldBlock => {
                if (index == 0) return error.WouldBlock;
                return .{ null, index };
            },
            else => |e| return .{ e, index },
        };
    }
    return .{ null, o.messages.len };
}

fn send_wait(
    rt: *Runtime,
    r: net.Route,
    fd: fd_t,
    message: *Io.net.OutgoingMessage,
    bits: u32,
) Socket.SendError!void {
    const E = Socket.SendError;
    assert(r != .fallback);
    for (0..net.wakeups_max) |_| {
        send_message(fd, message, bits) catch |err| switch (err) {
            error.WouldBlock => {
                try net.wait_for(E, rt, r, fd, .write, error.SocketUnconnected);
                continue;
            },
            else => |e| return e,
        };
        return;
    }
    return net.narrow(E, error.WouldBlock);
}

/// One datagram (or stream write) through `sendmsg`; on success `message.data_len` is the number of
/// bytes the kernel took, as `Io.Threaded` reports it.
fn send_message(
    fd: fd_t,
    message: *Io.net.OutgoingMessage,
    bits: u32,
) (error{WouldBlock} || NetSend.Error)!void {
    assert(fd >= 0);
    var addr = sys.addr_from_ip(message.address.*);
    assert(addr.len > 0);
    var iov = [1]posix.iovec_const{.{ .base = message.data_ptr, .len = message.data_len }};
    var msg = msghdr_of(&iov, message.control);
    msg.name = @ptrCast(&addr.storage);
    msg.namelen = addr.len;
    for (0..net.wakeups_max) |_| {
        if (sys.sendmsg(fd, &msg, bits)) |sent| {
            message.data_len = sent;
            return;
        } else |err| switch (err) {
            error.WouldBlock => return error.WouldBlock,
            error.Interrupted => continue,
            else => return net.narrow(NetSend.Error, err),
        }
    }
    return error.WouldBlock;
}

fn slot_shutdown(
    userdata: ?*anyopaque,
    handle: Socket.Handle,
    how: Io.net.ShutdownHow,
) Io.net.ShutdownError!void {
    const E = Io.net.ShutdownError;
    const rt = concurrency.runtime_of(userdata);
    const r = net.route(rt, handle);
    if (r == .fallback) {
        const baseline = rt.baselineIo();
        return baseline.vtable.netShutdown(baseline.userdata, handle, how);
    }
    try net.cancel_check(r);

    const sys_how: sys.ShutdownHow = switch (how) {
        .recv => .recv,
        .send => .send,
        .both => .both,
    };
    sys.shutdown(handle, sys_how) catch |err| return net.narrow(E, err);
}

/// The non-empty buffers of `data` (at most `out.len`) as iovecs: the kernel reads the iovec base
/// before its length, so an empty buffer must not be passed. Precondition, as `Io.Threaded`'s:
/// `data` holds at least one non-empty buffer.
pub fn iovecs_read(data: []const []u8, out: *[sys.iovecs_max]posix.iovec) []const posix.iovec {
    assert(data.len > 0);
    var count: u32 = 0;
    for (data) |buffer| {
        if (count == out.len) break;
        if (buffer.len == 0) continue;
        out[count] = .{ .base = buffer.ptr, .len = buffer.len };
        count += 1;
    }
    assert(count > 0); // No non-empty buffer: a caller bug, the kernel would return 0 as EOF.
    assert(count <= out.len);
    return out[0..count];
}

/// Lays `header`, every element of `data` but the last, then `splat` copies of the last element
/// (the pattern) into `out`, skipping empty buffers and stopping when `out` is full. A partial
/// layout is correct: a write may take fewer bytes than offered. Returns the entry count.
pub fn iovecs_write(
    out: *[sys.iovecs_max]posix.iovec_const,
    fill: *[fill_len]u8,
    header: []const u8,
    data: []const []const u8,
    splat: usize,
) u32 {
    assert(data.len > 0); // The last element is the splat pattern.
    var count: u32 = iovec_add(out, 0, header);
    for (data[0 .. data.len - 1]) |bytes| count = iovec_add(out, count, bytes);
    const pattern = data[data.len - 1];
    if (count < out.len) count = iovecs_pattern(out, count, fill, pattern, splat);
    assert(count <= out.len);
    return count;
}

fn iovecs_pattern(
    out: *[sys.iovecs_max]posix.iovec_const,
    first: u32,
    fill: *[fill_len]u8,
    pattern: []const u8,
    splat: usize,
) u32 {
    assert(first < out.len);
    var count = first;
    switch (splat) {
        0 => {},
        1 => count = iovec_add(out, count, pattern),
        else => switch (pattern.len) {
            0 => {},
            1 => {
                @memset(fill, pattern[0]);
                var remaining = splat;
                for (0..out.len) |_| {
                    if (remaining == 0 or count == out.len) break;
                    const take = @min(remaining, fill.len);
                    count = iovec_add(out, count, fill[0..take]);
                    remaining -= take;
                }
            },
            else => for (0..@min(splat, out.len - count)) |_| {
                count = iovec_add(out, count, pattern);
            },
        },
    }
    assert(count >= first);
    return count;
}

/// Appends `bytes` as the next iovec unless it is empty or `out` is full; returns the new count.
fn iovec_add(out: *[sys.iovecs_max]posix.iovec_const, count: u32, bytes: []const u8) u32 {
    assert(count <= out.len);
    if (bytes.len == 0) return count;
    if (count == out.len) return count;
    out[count] = .{ .base = bytes.ptr, .len = bytes.len };
    return count + 1;
}

fn msghdr_of(iov: []const posix.iovec_const, control: []const u8) posix.msghdr_const {
    assert(iov.len <= sys.iovecs_max);
    return .{
        .name = null,
        .namelen = 0,
        .iov = iov.ptr,
        .iovlen = @intCast(iov.len),
        // The kernel checks the pointer even when the length is zero.
        .control = if (control.len == 0) null else @constCast(control.ptr),
        .controllen = @intCast(control.len),
        .flags = 0,
    };
}

/// The `MSG` bits of `Io.net.SendFlags` this target has (`sys.sendmsg` adds `NOSIGNAL`).
fn send_flags(flags: Io.net.SendFlags) u32 {
    var bits: u32 = 0;
    if (@hasDecl(posix.MSG, "CONFIRM") and flags.confirm) bits |= posix.MSG.CONFIRM;
    if (@hasDecl(posix.MSG, "DONTROUTE") and flags.dont_route) bits |= posix.MSG.DONTROUTE;
    if (@hasDecl(posix.MSG, "EOR") and flags.eor) bits |= posix.MSG.EOR;
    if (@hasDecl(posix.MSG, "OOB") and flags.oob) bits |= posix.MSG.OOB;
    if (@hasDecl(posix.MSG, "FASTOPEN") and flags.fastopen) bits |= posix.MSG.FASTOPEN;
    return bits;
}

/// Overwrites the `netShutdown` slot of `vtable`; the three operations are reached through
/// `submit.install`'s `operate`. Precondition: `Sched.supported`, `vtable` holds the baseline's
/// functions.
pub fn install(vtable: *Io.VTable) void {
    assert(Sched.supported);
    assert(vtable.netShutdown != slot_shutdown);
    vtable.netShutdown = slot_shutdown;
}

/// The slots this file replaces.
pub fn is_native(comptime name: []const u8) bool {
    return comptime std.mem.eql(u8, name, "netShutdown");
}

test "iovecs_write views header and data, expands a one-byte splat and skips empty buffers" {
    var out: [sys.iovecs_max]posix.iovec_const = undefined;
    var fill: [fill_len]u8 = undefined;
    const data = [_][]const u8{ "", "mid", "q" };
    const count = iovecs_write(&out, &fill, "head", &data, 300);
    try std.testing.expectEqual(@as(u32, 4), count);
    try std.testing.expectEqual(@as(usize, 4), out[0].len);
    try std.testing.expectEqual(@as(usize, 3), out[1].len);
    try std.testing.expectEqual(@as(usize, fill_len), out[2].len);
    try std.testing.expectEqual(@as(usize, 300 - fill_len), out[3].len);
    try std.testing.expect(out[0].base == "head".ptr);
    try std.testing.expect(std.mem.allEqual(u8, fill[0..], 'q'));
}

test "iovecs_write repeats a multi-byte pattern by reference and stops when full" {
    var out: [sys.iovecs_max]posix.iovec_const = undefined;
    var fill: [fill_len]u8 = undefined;
    const data = [_][]const u8{"abc"};
    try std.testing.expectEqual(@as(u32, 3), iovecs_write(&out, &fill, "", &data, 3));
    try std.testing.expect(out[2].base == data[0].ptr);
    const full = iovecs_write(&out, &fill, "", &data, 1 << 20);
    try std.testing.expectEqual(@as(u32, sys.iovecs_max), full);
    try std.testing.expectEqual(@as(u32, 0), iovecs_write(&out, &fill, "", &data, 0));
}

test "iovecs_read skips empty buffers and caps at iovecs_max" {
    var a: [4]u8 = undefined;
    var empty: [0]u8 = undefined;
    var out: [sys.iovecs_max]posix.iovec = undefined;
    const data = [_][]u8{ &empty, &a, &a };
    const iov = iovecs_read(&data, &out);
    try std.testing.expectEqual(@as(usize, 2), iov.len);
    try std.testing.expectEqual(@as(usize, 4), iov[0].len);
}

test "iovecs_read stops at iovecs_max and leaves the extra buffers for the next call" {
    var bytes: [4]u8 = undefined;
    var out: [sys.iovecs_max]posix.iovec = undefined;
    var data: [sys.iovecs_max + 4][]u8 = undefined;
    for (&data) |*buffer| buffer.* = &bytes;
    const iov = iovecs_read(&data, &out);
    try std.testing.expectEqual(@as(usize, sys.iovecs_max), iov.len);
    try std.testing.expectEqual(@as(usize, 4), iov[sys.iovecs_max - 1].len);
}

test "iovecs_write caps header plus data at iovecs_max" {
    var out: [sys.iovecs_max]posix.iovec_const = undefined;
    var fill: [fill_len]u8 = undefined;
    var data: [sys.iovecs_max + 4][]const u8 = undefined;
    for (&data) |*buffer| buffer.* = "ab";
    const count = iovecs_write(&out, &fill, "head", &data, 1);
    try std.testing.expectEqual(@as(u32, sys.iovecs_max), count);
    try std.testing.expect(out[0].base == "head".ptr);
}
