//! Entry point of the differential suite (`zig build test`): one file per slot group.

test {
    _ = @import("fixtures.zig");
    _ = @import("harness.zig");
    _ = @import("slots.zig");
    _ = @import("time.zig");
    _ = @import("dir.zig");
    _ = @import("inherit.zig");
    _ = @import("offload.zig");
    _ = @import("net.zig");
    _ = @import("net_close.zig");
    _ = @import("net_data.zig");
    _ = @import("net_data_edges.zig");
    _ = @import("net_data_control.zig");
    _ = @import("operate.zig");
    _ = @import("operate_files.zig");
    _ = @import("batch.zig");
    _ = @import("batch_stream.zig");
    _ = @import("concurrency.zig");
    _ = @import("cancel.zig");
    _ = @import("group.zig");
    _ = @import("scene.zig");
    _ = @import("futex.zig");
    _ = @import("futex_model.zig");
    _ = @import("futex_sync.zig");
}
