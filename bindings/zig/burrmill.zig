//! Burrmill from Zig, directly against the generated header (crates/burrmill-c/include).

const std = @import("std");
pub const c = @cImport(@cInclude("burrmill.h"));

pub const Error = error{ Burrmill, ArrowStream };

/// Why the last call returned `error.Burrmill`: the `BurrmillStatus` and its message.
pub const Diagnostic = struct {
    status: c.BurrmillStatus = c.BURRMILL_STATUS_OK,
    message: ?[*:0]u8 = null,

    pub fn text(self: Diagnostic) []const u8 {
        return if (self.message) |m| std.mem.span(m) else "";
    }

    pub fn deinit(self: *Diagnostic) void {
        c.burrmill_string_free(self.message);
        self.message = null;
    }

    fn check(self: *Diagnostic, status: c.BurrmillStatus, message: [*c]u8) Error!void {
        self.deinit();
        self.status = status;
        self.message = message;
        if (status != c.BURRMILL_STATUS_OK) return error.Burrmill;
    }
};

pub const Engine = struct {
    handle: *c.BurrmillEngine,

    /// A nest root when `table` is null, else a Parquet file or directory as `table`.
    pub fn open(path: [*:0]const u8, table: ?[*:0]const u8, diag: *Diagnostic) Error!Engine {
        var handle: ?*c.BurrmillEngine = null;
        var message: [*c]u8 = null;
        try diag.check(c.burrmill_open(path, table, &handle, &message), message);
        return .{ .handle = handle.? };
    }

    /// Not to be called while another thread is in a call on the engine.
    pub fn close(self: Engine) void {
        c.burrmill_close(self.handle);
    }

    /// The answer with every column as text.
    pub fn sql(self: Engine, statement: [*:0]const u8, diag: *Diagnostic) Error!Answer {
        var answer: Answer = undefined;
        var message: [*c]u8 = null;
        try diag.check(c.burrmill_sql_text(self.handle, statement, &answer.stream, &message), message);
        if (answer.stream.get_schema.?(&answer.stream, &answer.schema) != 0) {
            answer.stream.release.?(&answer.stream);
            return error.ArrowStream;
        }
        return answer;
    }

    /// The statement's receipt, one line of JSON; release it with `freeReceipt`.
    pub fn receipt(self: Engine, statement: [*:0]const u8, diag: *Diagnostic) Error![:0]u8 {
        var out: [*c]u8 = null;
        var message: [*c]u8 = null;
        try diag.check(c.burrmill_receipt(self.handle, statement, null, &out, &message), message);
        return std.mem.span(@as([*:0]u8, @ptrCast(out)));
    }

    pub fn freeReceipt(text: [:0]u8) void {
        c.burrmill_string_free(text.ptr);
    }

    pub fn verify(self: Engine, text: [*:0]const u8, diag: *Diagnostic) Error!void {
        var message: [*c]u8 = null;
        try diag.check(c.burrmill_verify(self.handle, text, &message), message);
    }
};

pub const Answer = struct {
    stream: c.struct_ArrowArrayStream,
    schema: c.struct_ArrowSchema,

    pub fn deinit(self: *Answer) void {
        self.schema.release.?(&self.schema);
        self.stream.release.?(&self.stream);
    }

    pub fn columns(self: Answer) usize {
        return @intCast(self.schema.n_children);
    }

    pub fn name(self: Answer, column: usize) []const u8 {
        return std.mem.span(@as([*:0]const u8, @ptrCast(self.schema.children[column].*.name)));
    }

    /// The next batch, to `deinit`, or null at the end.
    pub fn next(self: *Answer) Error!?Batch {
        var batch = Batch{ .array = undefined };
        if (self.stream.get_next.?(&self.stream, &batch.array) != 0) return error.ArrowStream;
        return if (batch.array.release == null) null else batch;
    }
};

pub const Batch = struct {
    array: c.struct_ArrowArray,

    pub fn deinit(self: *Batch) void {
        self.array.release.?(&self.array);
    }

    pub fn rows(self: Batch) usize {
        return @intCast(self.array.length);
    }

    /// The text at `column`, `row`, valid until the batch is released; null for NULL.
    pub fn cell(self: Batch, column: usize, row: usize) ?[]const u8 {
        const a = self.array.children[column].*;
        const i: usize = @intCast(a.offset + self.array.offset + @as(i64, @intCast(row)));
        if (a.buffers[0]) |p| {
            const valid: [*]const u8 = @ptrCast(p);
            if (valid[i / 8] & (@as(u8, 1) << @intCast(i % 8)) == 0) return null;
        }
        const offsets: [*]const i32 = @ptrCast(@alignCast(a.buffers[1].?));
        const start: usize = @intCast(offsets[i]);
        const end: usize = @intCast(offsets[i + 1]);
        if (start == end) return "";
        const bytes: [*]const u8 = @ptrCast(a.buffers[2].?);
        return bytes[start..end];
    }
};
