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

    // TUI snapshot tests (sailor v1.5.0)
    const tui_snapshot_tests = b.addTest(.{
        .root_module = b.createModule(.{
            .root_source_file = b.path("tests/test_tui_snapshot.zig"),
            .target = target,
            .optimize = optimize,
        }),
    });
    tui_snapshot_tests.root_module.addImport("sailor", sailor_mod);

    const run_tui_snapshot_tests = b.addRunArtifact(tui_snapshot_tests);
    test_step.dependOn(&run_tui_snapshot_tests.step);

    // What needs nothing but the server as a module
    for (server_test_paths) |path| {
        const tests = b.addTest(.{
            .root_module = b.createModule(.{
                .root_source_file = b.path(path),
                .target = target,
                .optimize = optimize,
                .imports = &.{.{ .name = "zoltraak", .module = zoltraak_mod }},
            }),
        });
        link_luajit(tests, target);
        test_step.dependOn(&b.addRunArtifact(tests).step);
    }

    // What the server says about its commands, over TCP
    const command_table_tests = b.addTest(.{
        .root_module = b.createModule(.{
            .root_source_file = b.path("tests/test_command_table.zig"),
            .target = target,
            .optimize = optimize,
            .imports = &.{
                .{ .name = "zoltraak", .module = zoltraak_mod },
            },
        }),
    });
    command_table_tests.root_module.addAnonymousImport("readme", .{
        .root_source_file = b.path("README.md"),
    });
    link_luajit(command_table_tests, target);

    const run_command_table_tests = b.addRunArtifact(command_table_tests);
    test_step.dependOn(&run_command_table_tests.step);

    // Iteration 395: RESP3 double type for GEOPOS + sailor v2.73.0
    const iter395_tests = b.addTest(.{
        .root_module = b.createModule(.{
            .root_source_file = b.path("tests/test_iter395.zig"),
            .target = target,
            .optimize = optimize,
            .imports = &.{
                .{ .name = "zoltraak", .module = zoltraak_mod },
                .{ .name = "sailor", .module = sailor_mod },
            },
        }),
    });
    link_luajit(iter395_tests, target);

    const run_iter395_tests = b.addRunArtifact(iter395_tests);
    test_step.dependOn(&run_iter395_tests.step);

    const iter399_tests = b.addTest(.{
        .root_module = b.createModule(.{
            .root_source_file = b.path("tests/test_iter399.zig"),
            .target = target,
            .optimize = optimize,
            .imports = &.{
                .{ .name = "zoltraak", .module = zoltraak_mod },
                .{ .name = "sailor", .module = sailor_mod },
            },
        }),
    });
    link_luajit(iter399_tests, target);

    const run_iter399_tests = b.addRunArtifact(iter399_tests);
    test_step.dependOn(&run_iter399_tests.step);

    const iter400_tests = b.addTest(.{
        .root_module = b.createModule(.{
            .root_source_file = b.path("tests/test_iter400.zig"),
            .target = target,
            .optimize = optimize,
            .imports = &.{
                .{ .name = "zoltraak", .module = zoltraak_mod },
                .{ .name = "sailor", .module = sailor_mod },
            },
        }),
    });
    link_luajit(iter400_tests, target);

    const run_iter400_tests = b.addRunArtifact(iter400_tests);
    test_step.dependOn(&run_iter400_tests.step);

    // Iteration 401: RESP3 verbatim string for DEBUG OBJECT
    const iter401_tests = b.addTest(.{
        .root_module = b.createModule(.{
            .root_source_file = b.path("tests/test_iter401.zig"),
            .target = target,
            .optimize = optimize,
            .imports = &.{
                .{ .name = "zoltraak", .module = zoltraak_mod },
                .{ .name = "sailor", .module = sailor_mod },
            },
        }),
    });
    link_luajit(iter401_tests, target);

    const run_iter401_tests = b.addRunArtifact(iter401_tests);
    test_step.dependOn(&run_iter401_tests.step);

    // Iteration 402: sailor v2.79.0 + StreamGraph TUI widget
    const iter402_tests = b.addTest(.{
        .root_module = b.createModule(.{
            .root_source_file = b.path("tests/test_iter402.zig"),
            .target = target,
            .optimize = optimize,
            .imports = &.{
                .{ .name = "zoltraak", .module = zoltraak_mod },
                .{ .name = "sailor", .module = sailor_mod },
            },
        }),
    });
    link_luajit(iter402_tests, target);

    const run_iter402_tests = b.addRunArtifact(iter402_tests);
    test_step.dependOn(&run_iter402_tests.step);

    // Iteration 403: sailor v2.80.0 + ViolinPlot TUI widget
    const iter403_tests = b.addTest(.{
        .root_module = b.createModule(.{
            .root_source_file = b.path("tests/test_iter403.zig"),
            .target = target,
            .optimize = optimize,
            .imports = &.{
                .{ .name = "zoltraak", .module = zoltraak_mod },
                .{ .name = "sailor", .module = sailor_mod },
            },
        }),
    });
    link_luajit(iter403_tests, target);

    const run_iter403_tests = b.addRunArtifact(iter403_tests);
    test_step.dependOn(&run_iter403_tests.step);

    // Iteration 405: sailor v2.81.0 + SunburstChart TUI widget
    const iter405_tests = b.addTest(.{
        .root_module = b.createModule(.{
            .root_source_file = b.path("tests/test_iter405.zig"),
            .target = target,
            .optimize = optimize,
            .imports = &.{
                .{ .name = "zoltraak", .module = zoltraak_mod },
                .{ .name = "sailor", .module = sailor_mod },
            },
        }),
    });
    link_luajit(iter405_tests, target);

    const run_iter405_tests = b.addRunArtifact(iter405_tests);
    test_step.dependOn(&run_iter405_tests.step);

    // Iteration 406: sailor v2.82.0 + BoxPlot TUI widget
    const iter406_tests = b.addTest(.{
        .root_module = b.createModule(.{
            .root_source_file = b.path("tests/test_iter406.zig"),
            .target = target,
            .optimize = optimize,
            .imports = &.{
                .{ .name = "zoltraak", .module = zoltraak_mod },
                .{ .name = "sailor", .module = sailor_mod },
            },
        }),
    });
    link_luajit(iter406_tests, target);

    const run_iter406_tests = b.addRunArtifact(iter406_tests);
    test_step.dependOn(&run_iter406_tests.step);

    // Iteration 408: sailor v2.83.0 + CandlestickChart TUI widget
    const iter408_tests = b.addTest(.{
        .root_module = b.createModule(.{
            .root_source_file = b.path("tests/test_iter408.zig"),
            .target = target,
            .optimize = optimize,
            .imports = &.{
                .{ .name = "zoltraak", .module = zoltraak_mod },
                .{ .name = "sailor", .module = sailor_mod },
            },
        }),
    });
    link_luajit(iter408_tests, target);

    const run_iter408_tests = b.addRunArtifact(iter408_tests);
    test_step.dependOn(&run_iter408_tests.step);

    const iter411_tests = b.addTest(.{
        .root_module = b.createModule(.{
            .root_source_file = b.path("tests/test_iter411.zig"),
            .target = target,
            .optimize = optimize,
            .imports = &.{
                .{ .name = "zoltraak", .module = zoltraak_mod },
                .{ .name = "sailor", .module = sailor_mod },
            },
        }),
    });
    link_luajit(iter411_tests, target);

    const run_iter411_tests = b.addRunArtifact(iter411_tests);
    test_step.dependOn(&run_iter411_tests.step);

    const iter412_tests = b.addTest(.{
        .root_module = b.createModule(.{
            .root_source_file = b.path("tests/test_iter412.zig"),
            .target = target,
            .optimize = optimize,
            .imports = &.{
                .{ .name = "zoltraak", .module = zoltraak_mod },
                .{ .name = "sailor", .module = sailor_mod },
            },
        }),
    });
    link_luajit(iter412_tests, target);

    const run_iter412_tests = b.addRunArtifact(iter412_tests);
    test_step.dependOn(&run_iter412_tests.step);

    const iter413_tests = b.addTest(.{
        .root_module = b.createModule(.{
            .root_source_file = b.path("tests/test_iter413.zig"),
            .target = target,
            .optimize = optimize,
            .imports = &.{
                .{ .name = "zoltraak", .module = zoltraak_mod },
                .{ .name = "sailor", .module = sailor_mod },
            },
        }),
    });
    link_luajit(iter413_tests, target);

    const run_iter413_tests = b.addRunArtifact(iter413_tests);
    test_step.dependOn(&run_iter413_tests.step);

    const iter414_tests = b.addTest(.{
        .root_module = b.createModule(.{
            .root_source_file = b.path("tests/test_iter414.zig"),
            .target = target,
            .optimize = optimize,
            .imports = &.{
                .{ .name = "zoltraak", .module = zoltraak_mod },
                .{ .name = "sailor", .module = sailor_mod },
            },
        }),
    });
    link_luajit(iter414_tests, target);

    const run_iter414_tests = b.addRunArtifact(iter414_tests);
    test_step.dependOn(&run_iter414_tests.step);

    const iter415_tests = b.addTest(.{
        .root_module = b.createModule(.{
            .root_source_file = b.path("tests/test_iter415.zig"),
            .target = target,
            .optimize = optimize,
            .imports = &.{
                .{ .name = "zoltraak", .module = zoltraak_mod },
                .{ .name = "sailor", .module = sailor_mod },
            },
        }),
    });
    link_luajit(iter415_tests, target);

    const run_iter415_tests = b.addRunArtifact(iter415_tests);
    test_step.dependOn(&run_iter415_tests.step);

    const iter416_tests = b.addTest(.{
        .root_module = b.createModule(.{
            .root_source_file = b.path("tests/test_iter416.zig"),
            .target = target,
            .optimize = optimize,
            .imports = &.{
                .{ .name = "zoltraak", .module = zoltraak_mod },
                .{ .name = "sailor", .module = sailor_mod },
            },
        }),
    });
    link_luajit(iter416_tests, target);

    const run_iter416_tests = b.addRunArtifact(iter416_tests);
    test_step.dependOn(&run_iter416_tests.step);

    const iter417_tests = b.addTest(.{
        .root_module = b.createModule(.{
            .root_source_file = b.path("tests/test_iter417.zig"),
            .target = target,
            .optimize = optimize,
            .imports = &.{
                .{ .name = "zoltraak", .module = zoltraak_mod },
                .{ .name = "sailor", .module = sailor_mod },
            },
        }),
    });
    link_luajit(iter417_tests, target);

    const run_iter417_tests = b.addRunArtifact(iter417_tests);
    test_step.dependOn(&run_iter417_tests.step);

    // Iteration 419: sailor v2.90.0 + MosaicPlot TUI widget
    const iter419_tests = b.addTest(.{
        .root_module = b.createModule(.{
            .root_source_file = b.path("tests/test_iter419.zig"),
            .target = target,
            .optimize = optimize,
            .imports = &.{
                .{ .name = "zoltraak", .module = zoltraak_mod },
                .{ .name = "sailor", .module = sailor_mod },
            },
        }),
    });
    link_luajit(iter419_tests, target);

    const run_iter419_tests = b.addRunArtifact(iter419_tests);
    test_step.dependOn(&run_iter419_tests.step);

    // Iteration 420: sailor v2.91.0 + IcicleChart TUI widget
    const iter420_tests = b.addTest(.{
        .root_module = b.createModule(.{
            .root_source_file = b.path("tests/test_iter420.zig"),
            .target = target,
            .optimize = optimize,
            .imports = &.{
                .{ .name = "zoltraak", .module = zoltraak_mod },
                .{ .name = "sailor", .module = sailor_mod },
            },
        }),
    });
    link_luajit(iter420_tests, target);

    const run_iter420_tests = b.addRunArtifact(iter420_tests);
    test_step.dependOn(&run_iter420_tests.step);

    // Iteration 421: sailor v2.92.0 + ToggleSwitch TUI widget
    const iter421_tests = b.addTest(.{
        .root_module = b.createModule(.{
            .root_source_file = b.path("tests/test_iter421.zig"),
            .target = target,
            .optimize = optimize,
            .imports = &.{
                .{ .name = "zoltraak", .module = zoltraak_mod },
                .{ .name = "sailor", .module = sailor_mod },
            },
        }),
    });
    link_luajit(iter421_tests, target);

    const run_iter421_tests = b.addRunArtifact(iter421_tests);
    test_step.dependOn(&run_iter421_tests.step);

    // Iteration 423: sailor v2.93.0 + CalendarHeatmap TUI widget
    const iter423_tests = b.addTest(.{
        .root_module = b.createModule(.{
            .root_source_file = b.path("tests/test_iter423.zig"),
            .target = target,
            .optimize = optimize,
            .imports = &.{
                .{ .name = "zoltraak", .module = zoltraak_mod },
                .{ .name = "sailor", .module = sailor_mod },
            },
        }),
    });
    link_luajit(iter423_tests, target);

    const run_iter423_tests = b.addRunArtifact(iter423_tests);
    test_step.dependOn(&run_iter423_tests.step);

    // Iteration 424: sailor v2.94.0 + DonutChart TUI widget
    const iter424_tests = b.addTest(.{
        .root_module = b.createModule(.{
            .root_source_file = b.path("tests/test_iter424.zig"),
            .target = target,
            .optimize = optimize,
            .imports = &.{
                .{ .name = "zoltraak", .module = zoltraak_mod },
                .{ .name = "sailor", .module = sailor_mod },
            },
        }),
    });
    link_luajit(iter424_tests, target);

    const run_iter424_tests = b.addRunArtifact(iter424_tests);
    test_step.dependOn(&run_iter424_tests.step);

    // Iteration 432: RDB persistence — stream serialization + type-byte collision fix
    const iter432_tests = b.addTest(.{
        .root_module = b.createModule(.{
            .root_source_file = b.path("tests/test_iter432.zig"),
            .target = target,
            .optimize = optimize,
            .imports = &.{
                .{ .name = "zoltraak", .module = zoltraak_mod },
                .{ .name = "sailor", .module = sailor_mod },
            },
        }),
    });
    link_luajit(iter432_tests, target);

    const run_iter432_tests = b.addRunArtifact(iter432_tests);
    test_step.dependOn(&run_iter432_tests.step);

    // Iteration 437: RDB persistence — Time Series + Vector Set real serialization
    const iter437_tests = b.addTest(.{
        .root_module = b.createModule(.{
            .root_source_file = b.path("tests/test_iter437.zig"),
            .target = target,
            .optimize = optimize,
            .imports = &.{
                .{ .name = "zoltraak", .module = zoltraak_mod },
                .{ .name = "sailor", .module = sailor_mod },
            },
        }),
    });
    link_luajit(iter437_tests, target);

    const run_iter437_tests = b.addRunArtifact(iter437_tests);
    test_step.dependOn(&run_iter437_tests.step);

    // Iteration 442: AOF rewrite (BGREWRITEAOF) data loss for stream/HyperLogLog/JSON/
    // timeseries/bloom/cuckoo/count-min-sketch/top-k/t-digest/vector-set keys
    const iter442_tests = b.addTest(.{
        .root_module = b.createModule(.{
            .root_source_file = b.path("tests/test_iter442.zig"),
            .target = target,
            .optimize = optimize,
            .imports = &.{
                .{ .name = "zoltraak", .module = zoltraak_mod },
                .{ .name = "sailor", .module = sailor_mod },
            },
        }),
    });
    link_luajit(iter442_tests, target);

    const run_iter442_tests = b.addRunArtifact(iter442_tests);
    test_step.dependOn(&run_iter442_tests.step);

    // Iteration 443: Storage.deinit() leaked the duped key string for interrupted
    // CF.LOADCHUNK sequences (cuckoo_load_contexts freed the LoadContext value but
    // not the map key), unlike the sibling bloom_load_contexts cleanup which already
    // frees both.
    const iter443_tests = b.addTest(.{
        .root_module = b.createModule(.{
            .root_source_file = b.path("tests/test_iter443.zig"),
            .target = target,
            .optimize = optimize,
            .imports = &.{
                .{ .name = "zoltraak", .module = zoltraak_mod },
                .{ .name = "sailor", .module = sailor_mod },
            },
        }),
    });
    link_luajit(iter443_tests, target);

    const run_iter443_tests = b.addRunArtifact(iter443_tests);
    test_step.dependOn(&run_iter443_tests.step);

    // Sailor v1.13.0 feature tests (Iteration 102)
    const sailor_v1_13_0_tests = b.addTest(.{
        .root_module = b.createModule(.{
            .root_source_file = b.path("tests/test_sailor_v1_13_0.zig"),
            .target = target,
            .optimize = optimize,
        }),
    });
    sailor_v1_13_0_tests.root_module.addImport("sailor", sailor_mod);

    const run_sailor_v1_13_0_tests = b.addRunArtifact(sailor_v1_13_0_tests);
    test_step.dependOn(&run_sailor_v1_13_0_tests.step);

    // Sailor v1.14.0 feature tests (Iteration 103)
    const sailor_v1_14_0_tests = b.addTest(.{
        .root_module = b.createModule(.{
            .root_source_file = b.path("tests/test_sailor_v1_14_0.zig"),
            .target = target,
            .optimize = optimize,
        }),
    });
    sailor_v1_14_0_tests.root_module.addImport("sailor", sailor_mod);

    const run_sailor_v1_14_0_tests = b.addRunArtifact(sailor_v1_14_0_tests);
    test_step.dependOn(&run_sailor_v1_14_0_tests.step);

    // Sailor v1.15.0 feature tests (Iteration 106)
    const sailor_v1_15_0_tests = b.addTest(.{
        .root_module = b.createModule(.{
            .root_source_file = b.path("tests/test_sailor_v1_15_0.zig"),
            .target = target,
            .optimize = optimize,
        }),
    });
    sailor_v1_15_0_tests.root_module.addImport("sailor", sailor_mod);

    const run_sailor_v1_15_0_tests = b.addRunArtifact(sailor_v1_15_0_tests);
    test_step.dependOn(&run_sailor_v1_15_0_tests.step);

    // Sailor v1.16.0 feature tests (Iteration 110)
    const sailor_v1_16_0_tests = b.addTest(.{
        .root_module = b.createModule(.{
            .root_source_file = b.path("tests/test_sailor_v1_16_0.zig"),
            .target = target,
            .optimize = optimize,
        }),
    });
    sailor_v1_16_0_tests.root_module.addImport("sailor", sailor_mod);

    const run_sailor_v1_16_0_tests = b.addRunArtifact(sailor_v1_16_0_tests);
    test_step.dependOn(&run_sailor_v1_16_0_tests.step);

    // Sailor v2.5.0 feature tests (Iteration 251)
    const sailor_v2_5_0_tests = b.addTest(.{
        .root_module = b.createModule(.{
            .root_source_file = b.path("tests/test_sailor_v2_5_0.zig"),
            .target = target,
            .optimize = optimize,
        }),
    });
    sailor_v2_5_0_tests.root_module.addImport("sailor", sailor_mod);

    const run_sailor_v2_5_0_tests = b.addRunArtifact(sailor_v2_5_0_tests);
    test_step.dependOn(&run_sailor_v2_5_0_tests.step);

    // sailor v2.13.0 tests (Middleware, Thunk, Undo, StatePersist, Reactive)
    const sailor_v2_13_0_tests = b.addTest(.{
        .root_module = b.createModule(.{
            .root_source_file = b.path("tests/test_sailor_v2_13_0.zig"),
            .target = target,
            .optimize = optimize,
        }),
    });
    sailor_v2_13_0_tests.root_module.addImport("sailor", sailor_mod);

    const run_sailor_v2_13_0_tests = b.addRunArtifact(sailor_v2_13_0_tests);
    test_step.dependOn(&run_sailor_v2_13_0_tests.step);

    // Data after the server process is killed and started again
    const restart_options = b.addOptions();
    restart_options.addOptionPath("zoltraak_path", exe.getEmittedBin());
    const restart_tests = b.addTest(.{
        .root_module = b.createModule(.{
            .root_source_file = b.path("tests/test_restart.zig"),
            .target = target,
            .optimize = optimize,
            .imports = &.{
                .{ .name = "zoltraak", .module = zoltraak_mod },
                .{ .name = "build_options", .module = restart_options.createModule() },
            },
        }),
    });
    link_luajit(restart_tests, target);

    const run_restart_tests = b.addRunArtifact(restart_tests);
    test_step.dependOn(&run_restart_tests.step);

    // A damaged log, and the program that repairs it
    const repair_tests = b.addTest(.{
        .root_module = b.createModule(.{
            .root_source_file = b.path("tests/test_repair.zig"),
            .target = target,
            .optimize = optimize,
            .imports = &.{
                .{ .name = "zoltraak", .module = zoltraak_mod },
                .{ .name = "build_options", .module = restart_options.createModule() },
            },
        }),
    });
    link_luajit(repair_tests, target);

    const run_repair_tests = b.addRunArtifact(repair_tests);
    test_step.dependOn(&run_repair_tests.step);

    // The same with processes that are killed and frozen, and networks that are cut or slow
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
    const failures_step = b.step("test-group", "Stop three servers 100 times in each way");
    var before: ?*std.Build.Step = null;
    const all_failures = [_][]const u8{ "kill", "freeze", "cut", "power", "slow" };
    // A second time with two groups between which slots move, but not in a slow network
    for (0..2 * all_failures.len - 1) |place| {
        const failure = all_failures[place % all_failures.len];
        const is_cluster = place >= all_failures.len;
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

    // What is left when the power goes off
    const power_tests = b.addTest(.{
        .root_module = b.createModule(.{
            .root_source_file = b.path("tests/test_power.zig"),
            .target = target,
            .optimize = optimize,
            .link_libc = true,
            .imports = &.{
                .{ .name = "zoltraak", .module = zoltraak_mod },
                .{ .name = "strata", .module = strata_mod },
            },
        }),
    });
    link_luajit(power_tests, target);

    const run_power_tests = b.addRunArtifact(power_tests);
    test_step.dependOn(&run_power_tests.step);
}

/// Tests that only need the server as a module. What they are about stands at the top of each.
const server_test_paths = [_][]const u8{
    "tests/test_acl.zig",
    "tests/test_aof.zig",
    "tests/test_arena_escape.zig",
    "tests/test_auth.zig",
    "tests/test_bad_input.zig",
    "tests/test_bitfield.zig",
    "tests/test_bits.zig",
    "tests/test_client.zig",
    "tests/test_cluster.zig",
    "tests/test_cluster_leave.zig",
    "tests/test_cluster_messages.zig",
    "tests/test_cluster_moves.zig",
    "tests/test_cluster_myshardid.zig",
    "tests/test_cluster_table.zig",
    "tests/test_command_turn.zig",
    "tests/test_config.zig",
    "tests/test_connections.zig",
    "tests/test_databases.zig",
    "tests/test_delex.zig",
    "tests/test_events.zig",
    "tests/test_expired_keys.zig",
    "tests/test_functions.zig",
    "tests/test_geo.zig",
    "tests/test_group.zig",
    "tests/test_hashes.zig",
    "tests/test_hyperloglogs.zig",
    "tests/test_integration.zig",
    "tests/test_json.zig",
    "tests/test_keys.zig",
    "tests/test_lists_and_sets.zig",
    "tests/test_many_keys.zig",
    "tests/test_maxmemory.zig",
    "tests/test_persistence.zig",
    "tests/test_pubsub.zig",
    "tests/test_redis_file.zig",
    "tests/test_replication.zig",
    "tests/test_replies.zig",
    "tests/test_requests.zig",
    "tests/test_saves.zig",
    "tests/test_scans.zig",
    "tests/test_scripts.zig",
    "tests/test_server_lifecycle.zig",
    "tests/test_slowlog.zig",
    "tests/test_sort.zig",
    "tests/test_sorted_sets.zig",
    "tests/test_streams.zig",
    "tests/test_strings.zig",
    "tests/test_sync.zig",
    "tests/test_tracking.zig",
    "tests/test_value_codec.zig",
    "tests/test_wait_per_client.zig",
    "tests/test_iter344.zig",
    "tests/test_iter355.zig",
    "tests/test_iter356.zig",
    "tests/test_iter359.zig",
    "tests/test_iter362.zig",
    "tests/test_iter363.zig",
    "tests/test_iter364.zig",
    "tests/test_iter366.zig",
    "tests/test_iter374.zig",
    "tests/test_iter375.zig",
    "tests/test_iter376.zig",
    "tests/test_iter377.zig",
    "tests/test_iter386.zig",
    "tests/test_iter389.zig",
    "tests/test_iter392.zig",
    "tests/test_iter393.zig",
    "tests/test_iter397.zig",
    "tests/test_iter398.zig",
};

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
