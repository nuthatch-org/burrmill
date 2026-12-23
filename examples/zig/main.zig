//! A query over a Parquet directory, and a receipt check: examples/run.sh zig

const std = @import("std");
const burrmill = @import("burrmill");

const query = "SELECT addr, sum(value) AS total FROM t GROUP BY addr ORDER BY addr";

pub fn main() !void {
    var debug: std.heap.DebugAllocator(.{}) = .init;
    defer _ = debug.deinit();
    const gpa = debug.allocator();
    const args = try std.process.argsAlloc(gpa);
    defer std.process.argsFree(gpa, args);

    var buffer: [4096]u8 = undefined;
    var stdout = std.fs.File.stdout().writer(&buffer);
    const out = &stdout.interface;

    var diag: burrmill.Diagnostic = .{};
    defer diag.deinit();
    errdefer std.debug.print("burrmill: {s}\n", .{diag.text()});

    const engine = try burrmill.Engine.open(args[1], "t", &diag);
    defer engine.close();

    var answer = try engine.sql(query, &diag);
    defer answer.deinit();
    for (0..answer.columns()) |i| {
        try out.print("{s}{s}", .{ if (i == 0) "" else " ", answer.name(i) });
    }
    try out.writeByte('\n');
    while (try answer.next()) |next| {
        var batch = next;
        defer batch.deinit();
        for (0..batch.rows()) |row| {
            for (0..answer.columns()) |i| {
                try out.print("{s}{s}", .{ if (i == 0) "" else " ", batch.cell(i, row) orelse "NULL" });
            }
            try out.writeByte('\n');
        }
    }

    const receipt = try engine.receipt(query, &diag);
    defer burrmill.Engine.freeReceipt(receipt);
    try engine.verify(receipt, &diag);
    try out.writeAll("receipt verified\n");

    const mark = "\"answer\":\"";
    const at = std.mem.indexOf(u8, receipt, mark).? + mark.len;
    const tampered = try std.fmt.allocPrintSentinel(gpa, "{s}0{s}", .{ receipt[0..at], receipt[at..] }, 0);
    defer gpa.free(tampered);
    if (engine.verify(tampered, &diag)) |_| {
        return error.TamperedReceiptVerified;
    } else |_| {
        try out.writeAll("tampered receipt refused\n");
    }
    try out.flush();
}
