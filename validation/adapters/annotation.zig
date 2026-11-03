//! The text annotation of a schema node, shared by the adapters that write
//! Parquet columns back out. A byte-array column is UTF-8 when its logical
//! type (or, without one, its converted type) is a string.

const zarrow = @import("zarrow");

pub const Annotation = enum {
    /// No logical or converted type.
    none,
    /// A UTF-8 string.
    text,
    /// Any other logical or converted type.
    other,
};

pub fn annotation(node: zarrow.metadata.SchemaNode) Annotation {
    if (node.logical_type) |logical| return if (logical == .string) .text else .other;
    if (node.converted_type) |converted| return if (converted == .utf8) .text else .other;
    return .none;
}
