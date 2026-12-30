const std = @import("std");

pub fn build(b: *std.Build) void {
    // Target configuration
    const target = b.standardTargetOptions(.{});
    const optimize = b.standardOptimizeOption(.{});

    // Import sailor dependency
    const sailor_dep = b.dependency("sailor", .{
        .target = target,
        .optimize = optimize,
    });
    const sailor_mod = sailor_dep.module("sailor");

    // Import zuda dependency
    const zuda_dep = b.dependency("zuda", .{
        .target = target,
        .optimize = optimize,
    });
    const zuda_mod = zuda_dep.module("zuda");

    const sigil_dep = b.dependency("sigil", .{
        .target = target,
        .optimize = optimize,
    });
    const sigil_mod = sigil_dep.module("sigil");

    const strata_dep = b.dependency("strata", .{
        .target = target,
        .optimize = optimize,
    });
    const strata_mod = strata_dep.module("strata");

    const synod_dep = b.dependency("synod", .{
        .target = target,
        .optimize = optimize,
    });
    const synod_mod = synod_dep.module("synod");
    // The part that keeps its log on a disk, with the same strata as ours
    const synod_strata_mod = synod_dep.module("synod_strata");
    synod_strata_mod.addImport("strata", strata_mod);

    const version_options = b.addOptions();
    version_options.addOption([]const u8, "version", @import("build.zig.zon").version);
    const version_mod = version_options.createModule();

    // Create main module for sharing across tests
    const zoltraak_mod = b.createModule(.{
        .root_source_file = b.path("src/main.zig"),
        .target = target,
        .optimize = optimize,
    });
    zoltraak_mod.addImport("sailor", sailor_mod);
    zoltraak_mod.addImport("zuda", zuda_mod);
    zoltraak_mod.addImport("sigil", sigil_mod);
    zoltraak_mod.addImport("strata", strata_mod);
    zoltraak_mod.addImport("synod", synod_mod);
    zoltraak_mod.addImport("synod_strata", synod_strata_mod);
    zoltraak_mod.addImport("build_options", version_mod);

    // Force async unwind tables on Linux: LuaJIT's lua_error() performs a
    // longjmp/unwind that must cross our Zig-compiled C callback frames
    // (redis.call, redis.setresp, etc.). Without unwind tables for those
    // frames, the unwind can't find its way back to the enclosing lua_pcall,
    // and LuaJIT falls back to its default panic ("PANIC: unprotected error
    // in call to Lua API") even though a pcall boundary genuinely exists.
    // Observed as two CI-only (never reproduced on macOS) failures:
    // EVAL_RO write-block and redis.setresp(invalid version) — both raise a
    // Lua error directly from a Zig callback.
    if (target.result.os.tag == .linux) {
        zoltraak_mod.unwind_tables = .async;
    }

    // Executable: zoltraak (server)
    const exe = b.addExecutable(.{
        .name = "zoltraak",
        .root_module = zoltraak_mod,
    });

    // Link LuaJIT for Lua scripting support
    link_luajit(exe, target);

    // Executable: zoltraak-cli (REPL client)
    const cli = b.addExecutable(.{
        .name = "zoltraak-cli",
        .root_module = b.createModule(.{
            .root_source_file = b.path("src/cli.zig"),
            .target = target,
            .optimize = optimize,
        }),
    });
    cli.root_module.addImport("sailor", sailor_mod);
    cli.root_module.addImport("build_options", version_mod);

    const cli_tests = b.addTest(.{
        .root_module = b.createModule(.{
            .root_source_file = b.path("src/cli.zig"),
            .target = target,
            .optimize = optimize,
        }),
    });
    cli_tests.root_module.addImport("sailor", sailor_mod);
    cli_tests.root_module.addImport("build_options", version_mod);
    const run_cli_tests = b.addRunArtifact(cli_tests);

    // Install both executables
    b.installArtifact(exe);
    b.installArtifact(cli);

    // Run step
    const run_cmd = b.addRunArtifact(exe);
    run_cmd.step.dependOn(b.getInstallStep());

    // Allow passing arguments to the application
    run_cmd.addPassthruArgs();

    const run_step = b.step("run", "Run zoltraak");
    run_step.dependOn(&run_cmd.step);

    // Test suite - Unit tests
    const unit_tests = b.addTest(.{
        .root_module = b.createModule(.{
            .root_source_file = b.path("src/main.zig"),
            .target = target,
            .optimize = optimize,
        }),
    });
    unit_tests.root_module.addImport("sailor", sailor_mod);
    unit_tests.root_module.addImport("zuda", zuda_mod);
    unit_tests.root_module.addImport("sigil", sigil_mod);
    unit_tests.root_module.addImport("strata", strata_mod);
    unit_tests.root_module.addImport("synod", synod_mod);
    unit_tests.root_module.addImport("synod_strata", synod_strata_mod);
    unit_tests.root_module.addImport("build_options", version_mod);
    if (target.result.os.tag == .linux) {
        unit_tests.root_module.unwind_tables = .async;
    }

    // Link LuaJIT for Lua scripting tests
    link_luajit(unit_tests, target);

    const run_unit_tests = b.addRunArtifact(unit_tests);
    const test_step = b.step("test", "Run unit tests");
    test_step.dependOn(&run_unit_tests.step);
    test_step.dependOn(&run_cli_tests.step);

    // Tidy: Tiger Style mechanical checks (line/function length, ban list, //! headers)
    // gated against a shrink-only baseline. See tools/tidy.zig and tidy-baseline.zon.
    const tidy_tool = b.addExecutable(.{
        .name = "tidy",
        .root_module = b.createModule(.{
            .root_source_file = b.path("tools/tidy.zig"),
            .target = b.graph.host,
        }),
    });

    const tidy_check = b.addRunArtifact(tidy_tool);
    tidy_check.addArgs(&.{ "check", "src", "tidy-baseline.zon" });
    const tidy_step = b.step("tidy", "Run Tiger Style tidy checks against the baseline");
    tidy_step.dependOn(&tidy_check.step);
    test_step.dependOn(tidy_step);

    const tidy_record = b.addRunArtifact(tidy_tool);
    tidy_record.addArgs(&.{ "record", "src", "tidy-baseline.zon" });
    const tidy_record_step = b.step("tidy-record", "Regenerate tidy-baseline.zon from the current tree");
    tidy_record_step.dependOn(&tidy_record.step);

    // Random commands to redis-server and to this server. Needs redis-server in the path.
    const compare_tool = b.addExecutable(.{
        .name = "compare",
        .root_module = b.createModule(.{
            .root_source_file = b.path("tools/compare.zig"),
            .target = b.graph.host,
            .optimize = .safe,
        }),
    });
    const compare_run = b.addRunArtifact(compare_tool);
    compare_run.addArtifactArg(exe);
    compare_run.addPassthruArgs();
    const compare_step = b.step("compare", "Send random commands to redis-server and zoltraak");
    compare_step.dependOn(&compare_run.step);
    const compare_tests = b.addTest(.{ .root_module = compare_tool.root_module });
    test_step.dependOn(&b.addRunArtifact(compare_tests).step);

    const tidy_tests = b.addTest(.{
        .root_module = b.createModule(.{
            .root_source_file = b.path("tools/tidy.zig"),
            .target = target,
            .optimize = optimize,
        }),
    });
    const run_tidy_tests = b.addRunArtifact(tidy_tests);
    test_step.dependOn(&run_tidy_tests.step);

    // Everything in `tests/all.zig` is one program: to build one for each file takes ten minutes
    const exe_options = b.addOptions();
    exe_options.addOptionPath("zoltraak_path", exe.getEmittedBin());
    const all_tests = b.addTest(.{
        .root_module = b.createModule(.{
            .root_source_file = b.path("tests/all.zig"),
            .target = target,
            .optimize = optimize,
            .link_libc = true,
            .imports = &.{
                .{ .name = "zoltraak", .module = zoltraak_mod },
                .{ .name = "sailor", .module = sailor_mod },
                .{ .name = "strata", .module = strata_mod },
                .{ .name = "build_options", .module = exe_options.createModule() },
            },
        }),
    });
    all_tests.root_module.addAnonymousImport("readme", .{
        .root_source_file = b.path("README.md"),
    });
    link_luajit(all_tests, target);
    test_step.dependOn(&b.addRunArtifact(all_tests).step);

    // Servers that are killed and frozen, and networks that are cut or slow
    const failures_mod = synod_dep.module("synod_failures");
    failures_mod.addImport("strata", strata_mod);
    const group_failures = b.addExecutable(.{
        .name = "group-failures",
        .root_module = b.createModule(.{
            .root_source_file = b.path("tests/group_failures.zig"),
            .target = target,
            .optimize = .ReleaseSafe,
            .imports = &.{.{ .name = "synod_failures", .module = failures_mod }},
        }),
    });
    // And one on a disk whose power can go off
    const power_server = b.addExecutable(.{
        .name = "power-server",
        .root_module = b.createModule(.{
            .root_source_file = b.path("tests/power_server.zig"),
            .target = target,
            .optimize = optimize,
            .link_libc = true,
            .imports = &.{
                .{ .name = "zoltraak", .module = zoltraak_mod },
                .{ .name = "synod_failures", .module = failures_mod },
            },
        }),
    });
    link_luajit(power_server, target);
    const group_turns = b.option(u32, "turns", "How often test-group stops it") orelse 100;
    const groups = b.option(u32, "groups", "Only the part of test-group with 1 or 2 groups");
    const failures_step = b.step("test-group", "Stop three servers 100 times in each way");
    var before: ?*std.Build.Step = null;
    const all_failures = [_][]const u8{ "kill", "freeze", "cut", "power", "slow" };
    // A second time with two groups between which slots move, but not in a slow network
    for (0..2 * all_failures.len - 1) |place| {
        const failure = all_failures[place % all_failures.len];
        const is_cluster = place >= all_failures.len;
        if (groups) |count| if (is_cluster != (count == 2)) continue;
        const run_failures = b.addRunArtifact(group_failures);
        const is_power = std.mem.eql(u8, failure, "power");
        run_failures.addArtifactArg(if (is_power) power_server else exe);
        // A turn takes six times as long in a slow network
        const is_slow = std.mem.eql(u8, failure, "slow");
        const turns = if (is_slow) @max(1, group_turns / 5) else group_turns;
        run_failures.addArgs(&.{ failure, b.fmt("{d}", .{turns}) });
        if (is_cluster) run_failures.addArg("cluster");
        const is_cut = std.mem.eql(u8, failure, "freeze") or std.mem.eql(u8, failure, "cut");
        if (is_cluster and is_cut) run_failures.addArg("1gb");
        // They take all of the machine
        if (before) |step| run_failures.step.dependOn(step);
        before = &run_failures.step;
        failures_step.dependOn(&run_failures.step);
    }
}

// Links LuaJIT into `step` for Lua scripting support, including the
// platform-specific include/library search paths brew and apt install into.
fn link_luajit(step: *std.Build.Step.Compile, target: std.Build.ResolvedTarget) void {
    step.root_module.linkSystemLibrary("luajit-5.1", .{});
    step.root_module.link_libc = true;
    if (target.result.os.tag == .macos) {
        step.root_module.addIncludePath(
            .{ .cwd_relative = "/opt/homebrew/opt/luajit/include/luajit-2.1" },
        );
        step.root_module.addLibraryPath(.{ .cwd_relative = "/opt/homebrew/opt/luajit/lib" });
    } else if (target.result.os.tag == .linux) {
        step.root_module.addIncludePath(.{ .cwd_relative = "/usr/include/luajit-2.1" });
    }
}
