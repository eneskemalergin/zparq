//! Tests of the public API of `zparq`, one file per subject.

test {
    _ = @import("test_footer.zig");
    _ = @import("test_columns.zig");
    _ = @import("test_cursors.zig");
    _ = @import("test_records.zig");
    _ = @import("test_filters.zig");
    _ = @import("test_writer.zig");
    _ = @import("test_record_writer.zig");
    _ = @import("test_table.zig");
    _ = @import("test_arrow.zig");
    _ = @import("test_ipc.zig");
}
