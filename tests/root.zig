//! The public behavior of `zparq`, one folder for each surface: reading, Arrow exchange, writing,
//! and Arrow IPC.

test {
    _ = @import("read/test_footer.zig");
    _ = @import("read/test_columns.zig");
    _ = @import("read/test_stream.zig");
    _ = @import("read/test_pruning.zig");
    _ = @import("read/test_projection.zig");
    _ = @import("read/test_ranges.zig");
    _ = @import("read/test_records.zig");
    _ = @import("read/test_dictionary.zig");
    _ = @import("read/test_views.zig");
    _ = @import("arrow/test_arrow.zig");
    _ = @import("write/test_writer.zig");
    _ = @import("write/test_writer_layout.zig");
    _ = @import("write/test_record_writer.zig");
    _ = @import("write/test_record_blocks.zig");
    _ = @import("write/test_auto_dictionaries.zig");
    _ = @import("write/test_auto_encodings.zig");
    _ = @import("ipc/test_ipc.zig");
}
