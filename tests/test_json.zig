//! The commands for documents of JSON, with what Redis answers.
//!
//! A path that starts with `$` finds any number of places, and the answer has a value for each. Any
//! other path is of the older kind: a command that reads answers for the first place it finds, and
//! one that changes something for the last.

const std = @import("std");
const testing = std.testing;
const answers = @import("answers.zig");
const running_server = @import("running_server.zig");
const stored_data = @import("stored_data.zig");

const Io = std.Io;
const Running = running_server.Running;

const wrong_type = "WRONGTYPE Operation against a key holding the wrong kind of value";
const no_key = "ERR could not perform this operation on a key that doesn't exist";
const no_integer = "ERR value is not an integer or out of range";

/// A command, whose words have one space between them and `_` for each space inside, and the whole
/// answer as `answers.write` writes it.
const Case = [2][]const u8;

fn expectAnswers(cases: []const Case) !void {
    return expectFrom(false, cases);
}

fn expectFrom(is_resp3: bool, cases: []const Case) !void {
    var running: Running = undefined;
    try running.start();
    defer running.deinit();
    const client = try running.connect();
    defer client.close(testing.io);
    if (is_resp3) try running_server.speak_resp3(client);
    var arena_state = std.heap.ArenaAllocator.init(testing.allocator);
    defer arena_state.deinit();
    var wrong_count: usize = 0;
    for (cases) |case| {
        defer _ = arena_state.reset(.retain_capacity);
        const answer = try ask(client, arena_state.allocator(), case[0]);
        if (std.mem.eql(u8, case[1], answer)) continue;
        wrong_count += 1;
        std.debug.print("{s}: {s} and not {s}\n", .{ case[0], answer, case[1] });
    }
    try testing.expectEqual(0, wrong_count);
}

fn ask(client: Io.net.Stream, arena: std.mem.Allocator, line: []const u8) ![]const u8 {
    var words: std.ArrayList([]const u8) = .empty;
    var it = std.mem.splitScalar(u8, line, ' ');
    while (it.next()) |part| {
        const word = try arena.dupe(u8, part);
        std.mem.replaceScalar(u8, word, '_', ' ');
        try words.append(arena, word);
    }
    var text: Io.Writer.Allocating = .init(arena);
    try answers.write(&text.writer, try stored_data.sendWords(client, arena, words.items));
    return text.written();
}

test "a number stays what it is" {
    try expectAnswers(&.{
        .{ "JSON.SET j $ {\"id\":1234567890123456789}", "OK" },
        .{ "JSON.GET j", "{\"id\":1234567890123456789}" },
        .{ "JSON.SET j $ [9007199254740993,-9223372036854775808,18446744073709551615]", "OK" },
        .{ "JSON.GET j", "[9007199254740993,-9223372036854775808,18446744073709551615]" },
        .{ "JSON.GET j $[2]", "[18446744073709551615]" },
        // One with a point or an exponent is a float, also when it has no fraction
        .{ "JSON.SET j $ [1.0,-0.5,1e2,1E400,3]", "ERR invalid JSON: number out of range" },
        .{ "JSON.SET j $ [1.0,-0.5,1e2,1.5e-3,0,-0,-0.0,3]", "OK" },
        .{ "JSON.GET j", "[1.0,-0.5,100.0,0.0015,0,-0.0,-0.0,3]" },
        .{ "JSON.SET j $ [1e15,1e16,123456789012345678901234,1e-5,1e-6,5e-324,1.7e308]", "OK" },
        .{
            "JSON.GET j",
            "[1000000000000000.0,1e16,1.2345678901234569e23,0.00001,1e-6,5e-324,1.7e308]",
        },
        .{ "JSON.TYPE j $[*]", "[number number number number number number number]" },
    });
}

test "a document stays in its order" {
    try expectAnswers(&.{
        .{ "JSON.SET j $ {\"zebra\":1,\"apple\":2,\"mango\":{\"z\":1,\"a\":2}}", "OK" },
        .{ "JSON.GET j", "{\"zebra\":1,\"apple\":2,\"mango\":{\"z\":1,\"a\":2}}" },
        .{ "JSON.OBJKEYS j", "[zebra apple mango]" },
        .{ "JSON.SET j $.apple 3", "OK" },
        .{ "JSON.SET j $.berry 4", "OK" },
        .{ "JSON.DEL j $.zebra", "1" },
        .{ "JSON.GET j", "{\"apple\":3,\"mango\":{\"z\":1,\"a\":2},\"berry\":4}" },
        // The last value of a name counts, in the place of the first
        .{ "JSON.SET j $ {\"a\":1,\"b\":2,\"a\":3}", "OK" },
        .{ "JSON.GET j", "{\"a\":3,\"b\":2}" },
        // More names than are looked through one by one
        .{ "JSON.SET j $ {\"j\":0,\"i\":1,\"h\":2,\"g\":3,\"f\":4,\"e\":5,\"d\":6,\"c\":7,\"b\":8,\"a\":9}", "OK" },
        .{ "JSON.DEL j $.g", "1" },
        .{ "JSON.SET j $.g 10", "OK" },
        .{ "JSON.OBJKEYS j", "[j i h f e d c b a g]" },
        .{ "JSON.GET j $['a','g','i']", "[9,10,1]" },
    });
}

test "a text stays what it is" {
    try expectAnswers(&.{
        .{ "JSON.SET j $ \"q\\\"b\\\\s\\/n\\n\\r\\t\\b\\f\\u0001\\u001f\\u00e9\\ud83d\\ude00é\"", "OK" },
        .{ "JSON.GET j", "\"q\\\"b\\\\s/n\\n\\r\\t\\b\\f\\u0001\\u001fé😀é\"" },
        .{ "JSON.SET j $ {\"a_b\":1,\"\":2,\"x.y\":3,\"k\\\"q\":4}", "OK" },
        .{ "JSON.GET j $['a_b']", "[1]" },
        .{ "JSON.GET j $['']", "[2]" },
        .{ "JSON.GET j $[\"x.y\"]", "[3]" },
        .{ "JSON.GET j $['k\"q']", "[4]" },
        .{ "JSON.GET j $[\"k\\\"q\"]", "[4]" },
        .{ "JSON.GET j", "{\"a b\":1,\"\":2,\"x.y\":3,\"k\\\"q\":4}" },
    });
}

test "what is no JSON is refused, and changes nothing" {
    const invalid = "ERR invalid JSON";
    try expectAnswers(&.{
        .{ "JSON.SET j $ {\"a\":1}", "OK" },
        .{ "JSON.SET j $ {a:1}", invalid },
        .{ "JSON.SET j $ foo", invalid },
        .{ "JSON.SET j $ [1,]", invalid },
        .{ "JSON.SET j $ [1", invalid },
        .{ "JSON.SET j $ 1_2", invalid },
        .{ "JSON.SET j $ 01", invalid },
        .{ "JSON.SET j $ \"\\ud800\"", invalid },
        .{ "JSON.SET j $ \"\xff\"", invalid },
        .{ "JSON.SET j $ NaN", invalid },
        .{ "JSON.SET j $ ", invalid },
        .{ "JSON.SET none $.a foo", invalid },
        .{ "JSON.MERGE j $ foo", invalid },
        .{ "JSON.MSET j $ 1 k $ foo", invalid },
        .{ "JSON.GET j", "{\"a\":1}" },
        .{ "EXISTS none k", "0" },
        .{ "JSON.SET j $ __[1_,_2]__", "OK" },
        .{ "JSON.GET j", "[1,2]" },
    });
}

test "JSON.SET puts a value at every place that it finds, or adds one name" {
    try expectAnswers(&.{
        .{ "JSON.SET j $.a 1", "ERR new objects must be created at the root" },
        .{ "JSON.SET j a 1", "ERR new objects must be created at the root" },
        .{ "JSON.SET j $ {\"a\":{\"x\":1},\"b\":{\"x\":2},\"l\":[1,2,3],\"n\":5}", "OK" },
        .{ "JSON.SET j $.*.x 7", "OK" },
        .{ "JSON.SET j $.a.c 5", "OK" },
        .{ "JSON.SET j $.l[1] \"two\"", "OK" },
        .{ "JSON.SET j $.l[-1] null", "OK" },
        .{ "JSON.GET j", "{\"a\":{\"x\":7,\"c\":5},\"b\":{\"x\":7},\"l\":[1,\"two\",null],\"n\":5}" },
        .{ "JSON.SET j .b.y {\"z\":[]}", "OK" },
        .{ "JSON.SET j b.y.z[0] 1", "ERR array index out of range" },
        .{ "JSON.SET j $.l[3] 1", "ERR array index out of range" },
        // There is no place for it
        .{ "JSON.SET j $.none.x 1", "nil" },
        .{ "JSON.SET j $.n.x 1", "nil" },
        .{ "JSON.SET j $.l.x 1", "nil" },
        .{ "JSON.SET j $.none[*] 1", "ERR wrong static path" },
        .{ "JSON.SET j $..none 1", "ERR wrong static path" },
        .{ "JSON.SET j $['p','q'] 1", "ERR wrong static path" },
        .{ "JSON.GET j $.b $.l", "{\"$.b\":[{\"x\":7,\"y\":{\"z\":[]}}],\"$.l\":[[1,\"two\",null]]}" },
        // A place inside of another one goes with it
        .{ "JSON.SET j $ {\"a\":{\"a\":{\"a\":1}},\"b\":[{\"a\":2}]}", "OK" },
        .{ "JSON.SET j $..a 0", "OK" },
        .{ "JSON.GET j", "{\"a\":0,\"b\":[{\"a\":0}]}" },
        .{ "JSON.SET j . [1]", "OK" },
        .{ "JSON.GET j .", "[1]" },
    });
}

test "JSON.SET takes NX and XX" {
    try expectAnswers(&.{
        .{ "JSON.SET j $ {} XX", "nil" },
        .{ "JSON.SET j $ {\"a\":1} NX", "OK" },
        .{ "JSON.SET j $ {} nx", "nil" },
        .{ "JSON.SET j $.a 2 NX", "nil" },
        .{ "JSON.SET j $.b 2 XX", "nil" },
        .{ "JSON.SET j $.b.c 2 XX", "nil" },
        .{ "JSON.GET j", "{\"a\":1}" },
        .{ "JSON.SET j $.a 2 xx", "OK" },
        .{ "JSON.SET j $.b 3 NX", "OK" },
        .{ "JSON.GET j", "{\"a\":2,\"b\":3}" },
        .{ "JSON.SET j $ [1] XX", "OK" },
        .{ "JSON.SET j $[0] 2 NX", "nil" },
        .{ "JSON.SET j $ 1 NX XX", "ERR syntax error" },
        .{ "JSON.SET j $ 1 NX NX", "ERR syntax error" },
        .{ "JSON.SET j $ 1 other", "ERR syntax error" },
        .{ "JSON.GET j", "[1]" },
    });
}

test "a key keeps its time to live, but not when it is made again" {
    try expectAnswers(&.{
        .{ "JSON.SET j $ {\"a\":1}", "OK" },
        .{ "EXPIRE j 100", "1" },
        .{ "JSON.SET j $ {\"a\":2}", "OK" },
        .{ "TTL j", "100" },
        .{ "JSON.MERGE j $ {\"b\":2}", "OK" },
        .{ "JSON.MSET j $ {\"a\":3} j $.a 4", "OK" },
        .{ "TTL j", "100" },
        .{ "JSON.DEL j", "1" },
        .{ "JSON.SET j $ 1", "OK" },
        .{ "TTL j", "-1" },
    });
}

test "JSON.GET takes several paths, and says how to set the text out" {
    try expectAnswers(&.{
        .{ "JSON.SET j $ {\"a\":[1,{\"b\":[]}],\"c\":{},\"d\":\"x\"}", "OK" },
        .{ "JSON.GET j", "{\"a\":[1,{\"b\":[]}],\"c\":{},\"d\":\"x\"}" },
        .{ "JSON.GET j $", "[{\"a\":[1,{\"b\":[]}],\"c\":{},\"d\":\"x\"}]" },
        .{ "JSON.GET j $.d", "[\"x\"]" },
        .{ "JSON.GET j .d", "\"x\"" },
        .{ "JSON.GET j d", "\"x\"" },
        .{ "JSON.GET j $.none", "[]" },
        .{ "JSON.GET j .none", "ERR Path '$.none' does not exist" },
        .{ "JSON.GET j none", "ERR Path '$.none' does not exist" },
        .{ "JSON.GET j .d .c", "{\".d\":\"x\",\".c\":{}}" },
        .{ "JSON.GET j .d $.none", "{\".d\":[\"x\"],\"$.none\":[]}" },
        .{ "JSON.GET j .d .none", "ERR Path '.none' does not exist" },
        .{ "JSON.GET j $.d $.d", "{\"$.d\":[\"x\"]}" },
        .{ "JSON.GET none", "nil" },
        .{ "JSON.GET none $.a", "nil" },
        .{
            "JSON.GET j INDENT __ NEWLINE | SPACE _",
            "{|  \"a\": [|    1,|    {|      \"b\": []|    }|  ],|  \"c\": {},|  \"d\": \"x\"|}",
        },
        .{ "JSON.GET j newline | $.d", "[|\"x\"|]" },
        .{ "JSON.GET j $.d space _ $.c", "{\"$.d\": [\"x\"],\"$.c\": [{}]}" },
        .{ "JSON.GET j NOESCAPE $.d", "[\"x\"]" },
        .{ "JSON.GET j INDENT", "ERR wrong number of arguments for 'json.get' command" },
    });
}

test "a path finds places by name, place, range and depth" {
    try expectAnswers(&.{
        .{ "JSON.SET j $ {\"a\":[0,1,2,3,4],\"b\":{\"a\":{\"c\":5},\"d\":[{\"a\":6},{\"c\":7}]},\"$x\":8}", "OK" },
        .{ "JSON.GET j $.a[1]", "[1]" },
        .{ "JSON.GET j $.a[-2]", "[3]" },
        .{ "JSON.GET j $.a[5]", "[]" },
        .{ "JSON.GET j $.a[-6]", "[]" },
        .{ "JSON.GET j $.a[0,2,0]", "[0,2,0]" },
        .{ "JSON.GET j $.a[1:3]", "[1,2]" },
        .{ "JSON.GET j $.a[:2]", "[0,1]" },
        .{ "JSON.GET j $.a[3:]", "[3,4]" },
        .{ "JSON.GET j $.a[:]", "[0,1,2,3,4]" },
        .{ "JSON.GET j $.a[::2]", "[0,2,4]" },
        .{ "JSON.GET j $.a[1:-1:2]", "[1,3]" },
        .{ "JSON.GET j $.a[-2:]", "[3,4]" },
        .{ "JSON.GET j $.a[_1_:_3_]", "[1,2]" },
        .{ "JSON.GET j $.a[4:1]", "[]" },
        .{ "JSON.GET j $.a[0:99]", "[0,1,2,3,4]" },
        .{ "JSON.GET j $.a[*]", "[0,1,2,3,4]" },
        .{ "JSON.GET j $.a.*", "[0,1,2,3,4]" },
        .{ "JSON.GET j $.b.*", "[{\"c\":5},[{\"a\":6},{\"c\":7}]]" },
        .{ "JSON.GET j $['b']['a'].c", "[5]" },
        .{ "JSON.GET j $.[\"b\"][\"d\"][0].a", "[6]" },
        .{ "JSON.GET j $.b['d','a']", "[[{\"a\":6},{\"c\":7}],{\"c\":5}]" },
        .{ "JSON.GET j $..c", "[5,7]" },
        .{ "JSON.GET j $..a", "[[0,1,2,3,4],{\"c\":5},6]" },
        .{ "JSON.GET j $.b..a", "[{\"c\":5},6]" },
        .{ "JSON.GET j $..[0]", "[0,{\"a\":6}]" },
        .{ "JSON.GET j $..['c']", "[5,7]" },
        .{ "JSON.GET j $.b..*", "[{\"c\":5},[{\"a\":6},{\"c\":7}],5,{\"a\":6},{\"c\":7},6,7]" },
        .{ "JSON.GET j $.a.x", "[]" },
        .{ "JSON.GET j $.b[0]", "[]" },
        .{ "JSON.GET j $['$x']", "[8]" },
        // Not from the root
        .{ "JSON.GET j $x", "8" },
        // The older kind
        .{ "JSON.GET j a[1]", "1" },
        .{ "JSON.GET j .a[1]", "1" },
        .{ "JSON.GET j ['a'][1]", "1" },
        .{ "JSON.GET j ..c", "5" },
        .{ "JSON.GET j .*.a", "{\"c\":5}" },
        .{ "JSON.GET j .b.d[1].c", "7" },
    });
}

test "a filter chooses among the values of an array or object" {
    const book =
        \\{"book":[{"t":"a","price":5,"tag":["x"]},{"t":"b","price":12.5,"isbn":"1"},
        \\{"t":"c","price":9,"isbn":null},{"t":"d"}],"max":10,"no":{"price":3}}
    ;
    try expectAnswers(&.{
        .{ "JSON.SET j $ " ++ comptime withoutBreaks(book), "OK" },
        .{ "JSON.GET j $.book[?(@.price<10)].t", "[\"a\",\"c\"]" },
        .{ "JSON.GET j $.book[?(@.price_<_10)].t", "[\"a\",\"c\"]" },
        .{ "JSON.GET j $.book[?@.price<=9].t", "[\"a\",\"c\"]" },
        .{ "JSON.GET j $.book[?(@.price>9)].t", "[\"b\"]" },
        .{ "JSON.GET j $.book[?(@.price>=9)].t", "[\"b\",\"c\"]" },
        .{ "JSON.GET j $.book[?(@.price==9.0)].t", "[\"c\"]" },
        // What is not there is not the same as 9 either
        .{ "JSON.GET j $.book[?(@.price!=9)].t", "[\"a\",\"b\",\"d\"]" },
        .{ "JSON.GET j $.book[?(@.t=='b')].price", "[12.5]" },
        .{ "JSON.GET j $.book[?(@.t==\"b\")].price", "[12.5]" },
        .{ "JSON.GET j $.book[?(@.t>\"b\")].t", "[\"c\",\"d\"]" },
        .{ "JSON.GET j $.book[?(@.t<5)].t", "[]" },
        // Whether there is something
        .{ "JSON.GET j $.book[?(@.isbn)].t", "[\"b\",\"c\"]" },
        .{ "JSON.GET j $.book[?(!@.isbn)].t", "[\"a\",\"d\"]" },
        .{ "JSON.GET j $.book[?(@.isbn==null)].t", "[\"c\"]" },
        // `&&` binds more than `||`
        .{ "JSON.GET j $.book[?(@.t=='a'||@.t=='b'&&@.price<10)].t", "[\"a\"]" },
        .{ "JSON.GET j $.book[?((@.t=='a'||@.t=='b')&&@.price>10)].t", "[\"b\"]" },
        .{ "JSON.GET j $.book[?(@.price<$.max)].t", "[\"a\",\"c\"]" },
        .{ "JSON.GET j $.book[?(@.tag[0]=='x')].t", "[\"a\"]" },
        .{ "JSON.GET j $..[?(@.price<9)].price", "[3,5]" },
        .{ "JSON.GET j $.no[?(@==3)]", "[3]" },
        .{ "JSON.SET j $.book[?(@.price<10)].price 1", "OK" },
        .{ "JSON.GET j $..price", "[1,12.5,1,3]" },
        .{ "JSON.SET j $ [true,false,-1.5,\"it's\"]", "OK" },
        .{ "JSON.GET j $[?(@==true)]", "[true]" },
        .{ "JSON.GET j $[?(@==-1.5)]", "[-1.5]" },
        .{ "JSON.GET j $[?(@=='it\\'s')]", "[\"it's\"]" },
    });
}

test "a filter looks in texts with a regular expression" {
    const doc =
        \\{"a":["alloy","metal","AL","x9",7,null,["al"]],"p":"(?i)^al","bad":"[a","no":5,
        \\"o":[{"t":"one","p":"^o"},{"t":"two","p":"^o"},{"t":"six","p":"x$"},{"t":"al"}]}
    ;
    try expectAnswers(&.{
        .{ "JSON.SET j $ " ++ comptime withoutBreaks(doc), "OK" },
        .{ "JSON.GET j $.a[?(@=~'al')]", "[\"alloy\",\"metal\"]" },
        .{ "JSON.GET j $.a[?(@_=~_\"(?i)al\")]", "[\"alloy\",\"metal\",\"AL\"]" },
        .{ "JSON.GET j $.a[?@=~'^al']", "[\"alloy\"]" },
        // A backslash in quotes is written twice, and a bar or bracket in quotes ends nothing
        .{ "JSON.GET j $.a[?(@=~'^x\\\\d$')]", "[\"x9\"]" },
        .{ "JSON.GET j $.a[?(@=~'^(AL|x[0-9])$'&&@!='AL')]", "[\"x9\"]" },
        .{ "JSON.GET j $.a[?(!(@=~'a'))]", "[\"AL\",\"x9\",7,null,[\"al\"]]" },
        // The expression can be in the document
        .{ "JSON.GET j $.a[?(@=~$.p)]", "[\"alloy\",\"AL\"]" },
        .{ "JSON.GET j $.o[?(@.t=~@.p)].t", "[\"one\",\"six\"]" },
        // and is then no reason for an error
        .{ "JSON.GET j $.a[?(@=~$.bad)]", "[]" },
        .{ "JSON.GET j $.a[?(@=~$.no)]", "[]" },
        .{ "JSON.GET j $.a[?(@=~$.nothing)]", "[]" },
        .{ "JSON.GET j $.a[?(@=~'[a')]", "ERR invalid path at position 9: '$.a[?(@=~'[a')]'" },
        .{ "JSON.GET j $.a[?(@=~5)]", "ERR invalid path at position 9: '$.a[?(@=~5)]'" },
        .{ "JSON.GET j $.a[?(@=~)]", "ERR invalid path at position 9: '$.a[?(@=~)]'" },
        .{ "JSON.DEL j $.o[?(@.t=~'^[ot]')]", "2" },
        .{ "JSON.GET j $.o[*].t", "[\"six\",\"al\"]" },
    });
}

fn withoutBreaks(comptime text: []const u8) []const u8 {
    comptime {
        @setEvalBranchQuota(10_000);
        var joined: []const u8 = "";
        var it = std.mem.splitScalar(u8, text, '\n');
        while (it.next()) |line| joined = joined ++ line;
        return joined;
    }
}

test "a path that cannot be read is refused" {
    try expectAnswers(&.{
        .{ "JSON.SET j $ {\"a\":[1]}", "OK" },
        .{ "JSON.GET j $.", "ERR invalid path at position 2: '$.'" },
        .{ "JSON.GET j $..", "ERR invalid path at position 3: '$..'" },
        .{ "JSON.GET j $.a.", "ERR invalid path at position 4: '$.a.'" },
        .{ "JSON.GET j $.a[", "ERR invalid path at position 4: '$.a['" },
        .{ "JSON.GET j $.a[0", "ERR invalid path at position 5: '$.a[0'" },
        .{ "JSON.GET j $.a[x]", "ERR invalid path at position 4: '$.a[x]'" },
        .{ "JSON.GET j $.a['x]", "ERR invalid path at position 7: '$.a['x]'" },
        .{ "JSON.GET j $.a[0:2:0]", "ERR invalid path at position 8: '$.a[0:2:0]'" },
        .{ "JSON.GET j $.a[?(@.b]", "ERR invalid path at position 9: '$.a[?(@.b]'" },
        .{ "JSON.GET j $.a[?(@.b=1)]", "ERR invalid path at position 9: '$.a[?(@.b=1)]'" },
        .{ "JSON.GET j $.a[99999999999999999999]", "ERR invalid path at position 4: '$.a[99999999999999999999]'" },
        // The position counts from the start of what they wrote
        .{ "JSON.GET j a[", "ERR invalid path at position 2: 'a['" },
        .{ "JSON.GET j .a[", "ERR invalid path at position 3: '.a['" },
        .{ "JSON.DEL j $.a[", "ERR invalid path at position 4: '$.a['" },
        .{ "JSON.SET j $.a[ 1", "ERR invalid path at position 4: '$.a['" },
        .{ "JSON.GET j", "{\"a\":[1]}" },
    });
}

test "JSON.DEL removes every place that it finds, or the key" {
    const document = "JSON.SET j $ {\"a\":1,\"n\":{\"a\":2,\"b\":3},\"l\":[0,1,2,3,4,{\"a\":5}]}";
    try expectAnswers(&.{
        .{ document, "OK" },
        .{ "JSON.DEL j $.a", "1" },
        .{ "JSON.DEL j $.a", "0" },
        .{ "JSON.GET j", "{\"n\":{\"a\":2,\"b\":3},\"l\":[0,1,2,3,4,{\"a\":5}]}" },
        .{ document, "OK" },
        .{ "JSON.DEL j $..a", "3" },
        .{ "JSON.GET j", "{\"n\":{\"b\":3},\"l\":[0,1,2,3,4,{}]}" },
        .{ "JSON.DEL j $.l[0,2,-1,2]", "3" },
        .{ "JSON.GET j $.l", "[[1,3,4]]" },
        .{ "JSON.FORGET j .l[1:]", "2" },
        .{ "JSON.FORGET j n", "1" },
        .{ "JSON.GET j", "{\"l\":[1]}" },
        // A place inside of another one goes with it and does not count
        .{ "JSON.SET j $ {\"a\":{\"a\":2,\"b\":3},\"b\":[\"a\",\"b\"],\"n\":{\"b\":[true]}}", "OK" },
        .{ "JSON.DEL j $..a", "1" },
        .{ "JSON.GET j", "{\"b\":[\"a\",\"b\"],\"n\":{\"b\":[true]}}" },
        .{ "JSON.DEL j $..*", "2" },
        .{ "JSON.GET j", "{}" },
        .{ "JSON.DEL j", "1" },
        .{ "EXISTS j", "0" },
        .{ "JSON.DEL j", "0" },
        .{ "JSON.DEL j $.a", "0" },
        .{ "JSON.SET j $ 1", "OK" },
        .{ "JSON.DEL j $", "1" },
        .{ "JSON.SET j $ 1", "OK" },
        .{ "JSON.FORGET j .", "1" },
        .{ "EXISTS j", "0" },
    });
}

test "JSON.TYPE" {
    const all = "{\"o\":{},\"a\":[],\"s\":\"x\",\"i\":1,\"f\":1.5,\"b\":true,\"z\":null}";
    try expectAnswers(&.{
        .{ "JSON.SET j $ " ++ all, "OK" },
        .{ "JSON.TYPE j", "object" },
        .{ "JSON.TYPE j $", "[object]" },
        .{ "JSON.TYPE j $.*", "[object array string integer number boolean null]" },
        .{ "JSON.TYPE j .f", "number" },
        .{ "JSON.TYPE j .*", "object" },
        .{ "JSON.TYPE j $.none", "[]" },
        .{ "JSON.TYPE j .none", "nil" },
        .{ "JSON.TYPE none", "nil" },
        .{ "JSON.TYPE none $", "nil" },
    });
}

test "numbers are added and multiplied" {
    const set = "JSON.SET j $ {\"a\":\"b\",\"b\":[{\"a\":2},{\"a\":5.0},{\"a\":\"c\"}]}";
    try expectAnswers(&.{
        .{ set, "OK" },
        .{ "JSON.NUMINCRBY j $..a 2", "[null,4,7.0,null]" },
        .{ "JSON.NUMINCRBY j $..a 2.5", "[null,6.5,9.5,null]" },
        .{ "JSON.NUMINCRBY j $.b[1].a 2", "[11.5]" },
        .{ "JSON.NUMINCRBY j $.b[2].a 2", "[null]" },
        .{ "JSON.NUMINCRBY j $.none 2", "[]" },
        .{ set, "OK" },
        .{ "JSON.NUMMULTBY j $..a 2", "[null,4,10.0,null]" },
        .{ "JSON.NUMMULTBY j .b[0].a -3", "-12" },
        .{ "JSON.NUMINCRBY j .b[1].a 1", "11.0" },
        .{ "JSON.NUMINCRBY j ..a 1", "12.0" },
        .{ "JSON.GET j", "{\"a\":\"b\",\"b\":[{\"a\":-11},{\"a\":12.0},{\"a\":\"c\"}]}" },
        .{ "JSON.NUMINCRBY j .a 1", "ERR Path '.a' does not exist or does not contains a number" },
        .{ "JSON.NUMINCRBY j .none 1", "ERR Path '.none' does not exist or does not contains a number" },
        .{ "JSON.NUMINCRBY j $..a \"1\"", "ERR bad input number" },
        .{ "JSON.NUMINCRBY j $..a one", "ERR invalid JSON" },
        .{ "JSON.NUMINCRBY none $ 1", no_key },
        .{ "JSON.NUMINCRBY none . 1", no_key },
        // Nothing is rounded without a word, and if one number cannot change none does
        .{ "JSON.SET j $ [1,9007199254740993,18446744073709551615]", "OK" },
        .{ "JSON.NUMINCRBY j $[1] 1", "[9007199254740994]" },
        .{ "JSON.NUMINCRBY j $[*] 1", "ERR numeric overflow" },
        .{ "JSON.NUMMULTBY j $[*] 3", "ERR numeric overflow" },
        .{ "JSON.NUMMULTBY j $[2] 1e308", "ERR result is not a number" },
        .{ "JSON.GET j", "[1,9007199254740994,18446744073709551615]" },
        .{ "JSON.NUMINCRBY j $[2] -9223372036854775808", "[9223372036854775807]" },
        .{ "JSON.NUMMULTBY j $[1] -1000", "[-9007199254740994000]" },
        .{ "JSON.NUMMULTBY j $[1] -2", "[18014398509481988000]" },
        .{ "JSON.NUMMULTBY j $[1] -1", "ERR numeric overflow" },
    });
}

test "JSON.STRAPPEND and JSON.STRLEN" {
    try expectAnswers(&.{
        .{ "JSON.SET j $ {\"a\":\"foo\",\"n\":{\"a\":\"hello\"},\"m\":{\"a\":31}}", "OK" },
        .{ "JSON.STRAPPEND j $..a \"bar\"", "[6 8 nil]" },
        .{ "JSON.STRLEN j $..a", "[6 8 nil]" },
        .{ "JSON.STRAPPEND j ..a \"é\"", "10" },
        .{ "JSON.GET j", "{\"a\":\"foobaré\",\"n\":{\"a\":\"hellobaré\"},\"m\":{\"a\":31}}" },
        .{ "JSON.STRLEN j .n.a", "10" },
        .{ "JSON.STRLEN j ..a", "8" },
        .{ "JSON.STRLEN j .none", "ERR Path '$.none' does not exist" },
        .{ "JSON.STRLEN j $.none", "[]" },
        .{ "JSON.STRLEN j .m.a", "WRONGTYPE wrong type of path value - expected string but found integer" },
        .{ "JSON.STRLEN j", "WRONGTYPE wrong type of path value - expected string but found object" },
        .{ "JSON.STRAPPEND j .m.a \"x\"", "ERR Path '.m.a' does not exist or not a string" },
        .{ "JSON.STRAPPEND j .none \"x\"", "ERR Path '.none' does not exist or not a string" },
        .{ "JSON.STRAPPEND j $.a 5", "WRONGTYPE wrong type of path value - expected string but found integer" },
        .{ "JSON.STRAPPEND j $.a x", "ERR invalid JSON" },
        .{ "JSON.STRAPPEND none $.a \"x\"", no_key },
        .{ "JSON.STRAPPEND none \"x\"", no_key },
        .{ "JSON.STRLEN none", "nil" },
        .{ "JSON.STRLEN none .a", "nil" },
        .{ "JSON.STRLEN none $.a", no_key },
        .{ "JSON.SET s $ \"foo\"", "OK" },
        .{ "JSON.STRAPPEND s \"bar\"", "6" },
        .{ "JSON.STRLEN s", "6" },
        .{ "JSON.GET s", "\"foobar\"" },
    });
}

test "JSON.TOGGLE" {
    try expectAnswers(&.{
        .{ "JSON.SET j $ {\"a\":[],\"n\":{\"a\":false},\"m\":{\"a\":1},\"o\":{\"a\":true}}", "OK" },
        .{ "JSON.TOGGLE j $..a", "[nil 1 nil 0]" },
        .{ "JSON.TOGGLE j ..a", "true" },
        .{ "JSON.TOGGLE j .n.a", "true" },
        .{ "JSON.GET j $..a", "[[],true,1,true]" },
        .{ "JSON.TOGGLE j $.none", "[]" },
        .{ "JSON.TOGGLE j .none", "ERR Path '.none' does not exist or not a bool" },
        .{ "JSON.TOGGLE j .m.a", "ERR Path '.m.a' does not exist or not a bool" },
        .{ "JSON.TOGGLE none $", no_key },
        .{ "JSON.TOGGLE none", no_key },
        .{ "JSON.SET b $ false", "OK" },
        .{ "JSON.TOGGLE b", "true" },
        .{ "JSON.TOGGLE b", "false" },
    });
}

test "an array gets longer" {
    const set = "JSON.SET j $ {\"a\":[1],\"n\":{\"a\":[1,null,3]},\"m\":{\"a\":31}}";
    const no_array = "does not exist or not an array";
    try expectAnswers(&.{
        .{ set, "OK" },
        .{ "JSON.ARRAPPEND j $..a \"x\" {\"y\":[]}", "[3 5 nil]" },
        .{ "JSON.ARRAPPEND j ..a 9", "6" },
        .{ "JSON.GET j $..a", "[[1,\"x\",{\"y\":[]},9],[1,null,3,\"x\",{\"y\":[]},9],31]" },
        .{ "JSON.ARRAPPEND j $.none 1", "[]" },
        .{ "JSON.ARRAPPEND j .none 1", "ERR Path '.none' " ++ no_array },
        .{ "JSON.ARRAPPEND j .m.a 1", "ERR Path '.m.a' " ++ no_array },
        .{ "JSON.ARRAPPEND j $.a 1 x", "ERR invalid JSON" },
        .{ "JSON.ARRAPPEND none $ 1", no_key },
        .{ "JSON.ARRAPPEND none . 1", no_key },
        .{ set, "OK" },
        .{ "JSON.ARRINSERT j $..a 1 \"x\" 2", "[3 5 nil]" },
        .{ "JSON.ARRINSERT j $..a -1 0", "[4 6 nil]" },
        .{ "JSON.GET j $..a", "[[1,\"x\",0,2],[1,\"x\",2,null,0,3],31]" },
        .{ "JSON.ARRINSERT j ..a 0 7", "7" },
        // One of them is too short, so none changes
        .{ "JSON.ARRINSERT j $..a 6 5", "ERR index out of bounds" },
        .{ "JSON.ARRINSERT j $..a -6 5", "ERR index out of bounds" },
        .{ "JSON.ARRLEN j $..a", "[5 7 nil]" },
        .{ "JSON.ARRINSERT j $.a 5 5", "[6]" },
        .{ "JSON.ARRINSERT j $.a -6 6", "[7]" },
        .{ "JSON.GET j $.a", "[[6,7,1,\"x\",0,2,5]]" },
        .{ "JSON.ARRINSERT j $.a one 6", no_integer },
        .{ "JSON.ARRINSERT j .m.a 0 6", "ERR Path '.m.a' " ++ no_array },
        .{ "JSON.ARRINSERT j $.m.a 0 6", "[nil]" },
        .{ "JSON.ARRINSERT none $ 0 6", no_key },
        // An array inside of one that grows
        .{ "JSON.SET j $ {\"a\":[{\"a\":[{\"a\":[]}]}]}", "OK" },
        .{ "JSON.ARRAPPEND j $..a 1 2 3", "[4 4 3]" },
        .{ "JSON.ARRINSERT j $..a 0 0", "[5 5 4]" },
        .{ "JSON.GET j", "{\"a\":[0,{\"a\":[0,{\"a\":[0,1,2,3]},1,2,3]},1,2,3]}" },
        // Those inside of one move with its items, and are not where they were any more
        .{ "JSON.SET j $ [[[]],[[]],[]]", "OK" },
        .{ "JSON.ARRINSERT j $..* 0 1 2 3 4 5 6 7 8 9 10 11 12", "[13 13 12 12 12]" },
    });
}

test "an array gets shorter" {
    const set = "JSON.SET j $ {\"a\":[1],\"n\":{\"a\":[1,null,3]},\"m\":{\"a\":31}}";
    try expectAnswers(&.{
        .{ set, "OK" },
        .{ "JSON.ARRPOP j $..a", "[1 3 nil]" },
        .{ "JSON.ARRPOP j $..a 0", "[nil 1 nil]" },
        .{ "JSON.ARRPOP j ..a", "null" },
        .{ "JSON.ARRPOP j .a", "nil" },
        .{ "JSON.ARRPOP j .m.a", "ERR Path '.m.a' does not exist or not an array" },
        .{ "JSON.ARRPOP j", "ERR Path '.' does not exist or not an array" },
        .{ "JSON.ARRPOP none", no_key },
        .{ "JSON.ARRPOP none $", no_key },
        .{ "JSON.SET l $ [0,\"a\",{\"b\":2.0},3,4]", "OK" },
        .{ "JSON.ARRPOP l $ 1", "[\"a\"]" },
        .{ "JSON.ARRPOP l . 1", "{\"b\":2.0}" },
        .{ "JSON.ARRPOP l . 99", "4" },
        .{ "JSON.ARRPOP l . -99", "0" },
        .{ "JSON.ARRPOP l", "3" },
        .{ "JSON.ARRPOP l . x", no_integer },
        .{ set, "OK" },
        .{ "JSON.ARRTRIM j $..a 1 -1", "[0 2 nil]" },
        .{ "JSON.ARRTRIM j ..a 1 1", "1" },
        .{ "JSON.GET j $..a", "[[],[3],31]" },
        .{ "JSON.ARRTRIM j .m.a 0 1", "ERR Path '.m.a' does not exist or not an array" },
        .{ "JSON.ARRTRIM none $ 0 1", no_key },
        .{ "JSON.SET l $ [0,1,2,3,4]", "OK" },
        .{ "JSON.ARRTRIM l $ -4 -2", "[3]" },
        .{ "JSON.GET l", "[1,2,3]" },
        .{ "JSON.ARRTRIM l $ -99 99", "[3]" },
        .{ "JSON.ARRTRIM l $ 1 0", "[0]" },
        .{ "JSON.SET l $ [0,1,2]", "OK" },
        .{ "JSON.ARRTRIM l $ 3 3", "[0]" },
        .{ "JSON.SET l $ [0,1,2]", "OK" },
        .{ "JSON.ARRTRIM l $ 0 -4", "[1]" },
        // What goes and what is inside of it
        .{ "JSON.SET j $ {\"a\":[{\"a\":[1,2]},{\"a\":[3]}]}", "OK" },
        .{ "JSON.ARRPOP j $..a", "[{\"a\":[]} 2 3]" },
        .{ "JSON.GET j", "{\"a\":[{\"a\":[1]}]}" },
        .{ "JSON.SET j $ [[1,2,3],[[1,2],[3,4]]]", "OK" },
        .{ "JSON.ARRTRIM j $..* 1 1", "[1 1 nil nil nil 1 1 nil nil nil nil]" },
        .{ "JSON.GET j", "[[2],[[4]]]" },
    });
}

test "JSON.ARRLEN and JSON.ARRINDEX" {
    const found = "WRONGTYPE wrong type of path value - expected array but found integer";
    try expectAnswers(&.{
        .{ "JSON.SET j $ {\"a\":[1],\"n\":{\"a\":[1,null,3]},\"m\":{\"a\":31}}", "OK" },
        .{ "JSON.ARRLEN j $..a", "[1 3 nil]" },
        .{ "JSON.ARRLEN j ..a", "1" },
        .{ "JSON.ARRLEN j $.none", "[]" },
        .{ "JSON.ARRLEN j .none", "ERR Path '.none' does not exist or not an array" },
        .{ "JSON.ARRLEN j .m.a", "ERR Path '.m.a' does not exist or not an array" },
        .{ "JSON.ARRLEN none", "nil" },
        .{ "JSON.ARRLEN none $", no_key },
        .{ "JSON.ARRINDEX j $..a null", "[-1 1 nil]" },
        .{ "JSON.ARRINDEX j .n.a 3", "2" },
        .{ "JSON.ARRINDEX j .m.a 3", found },
        .{ "JSON.ARRINDEX j .none 3", "ERR Path '$.none' does not exist" },
        .{ "JSON.ARRINDEX none . 3", no_key },
        .{ "JSON.ARRINDEX none $ 3", no_key },
        // 3 is not 3.0, and "3" is neither
        .{ "JSON.SET l $ [0,1,3.0,3,\"3\",{\"a\":[1]},[1,2],1]", "OK" },
        .{ "JSON.ARRINDEX l $ 3", "[3]" },
        .{ "JSON.ARRINDEX l $ 3.0", "[2]" },
        .{ "JSON.ARRINDEX l $ \"3\"", "[4]" },
        .{ "JSON.ARRINDEX l $ {\"a\":[1]}", "[5]" },
        .{ "JSON.ARRINDEX l $ [1,2]", "[6]" },
        .{ "JSON.ARRINDEX l $ [2,1]", "[-1]" },
        // From the first place to the one before the second. Zero as the second means the end
        .{ "JSON.ARRINDEX l . 1 2", "7" },
        .{ "JSON.ARRINDEX l . 1 2 7", "-1" },
        .{ "JSON.ARRINDEX l . 1 2 -1", "-1" },
        .{ "JSON.ARRINDEX l . 1 2 0", "7" },
        .{ "JSON.ARRINDEX l . 1 -2", "7" },
        .{ "JSON.ARRINDEX l . 1 99", "7" },
        .{ "JSON.ARRINDEX l . 1 -99 99", "1" },
        .{ "JSON.ARRINDEX l . 1 5 3", "-1" },
        .{ "JSON.ARRINDEX l . 1 x", no_integer },
        .{ "JSON.ARRINDEX l . x", "ERR invalid JSON" },
    });
}

test "JSON.OBJKEYS and JSON.OBJLEN" {
    const found = "WRONGTYPE wrong type of path value - expected object but found array";
    try expectAnswers(&.{
        .{ "JSON.SET j $ {\"n\":{\"a\":{\"foo\":1,\"bar\":2}},\"a\":[1],\"m\":{\"a\":{\"baz\":3}}}", "OK" },
        .{ "JSON.OBJKEYS j", "[n a m]" },
        .{ "JSON.OBJKEYS j $..a", "[nil [foo bar] [baz]]" },
        .{ "JSON.OBJKEYS j $.none", "[]" },
        .{ "JSON.OBJKEYS j .none", "nil" },
        .{ "JSON.OBJKEYS j .*.a", "[foo bar]" },
        .{ "JSON.OBJKEYS j .a", found },
        .{ "JSON.OBJKEYS none", "nil" },
        .{ "JSON.OBJKEYS none $", no_key },
        .{ "JSON.OBJLEN j", "3" },
        .{ "JSON.OBJLEN j $..a", "[nil 2 1]" },
        .{ "JSON.OBJLEN j $.none", "[]" },
        .{ "JSON.OBJLEN j .none", "nil" },
        .{ "JSON.OBJLEN j .*.a", "2" },
        .{ "JSON.OBJLEN j .a", found },
        .{ "JSON.OBJLEN none", "nil" },
        .{ "JSON.OBJLEN none $", no_key },
    });
}

test "JSON.CLEAR empties arrays and objects, and makes numbers zero" {
    const all = "{\"o\":{\"x\":1},\"a\":[1],\"s\":\"x\",\"i\":1,\"f\":1.5,\"b\":true,\"z\":null,\"e\":[]}";
    try expectAnswers(&.{
        .{ "JSON.SET j $ " ++ all, "OK" },
        .{ "JSON.CLEAR j $.*", "4" },
        .{ "JSON.GET j", "{\"o\":{},\"a\":[],\"s\":\"x\",\"i\":0,\"f\":0,\"b\":true,\"z\":null,\"e\":[]}" },
        .{ "JSON.CLEAR j $.*", "0" },
        .{ "JSON.CLEAR j $.none", "0" },
        .{ "JSON.CLEAR j .none", "0" },
        .{ "JSON.CLEAR j", "1" },
        .{ "JSON.GET j", "{}" },
        .{ "JSON.SET j $ {\"a\":{\"a\":[1]},\"b\":{\"a\":5}}", "OK" },
        .{ "JSON.CLEAR j $..a", "2" },
        .{ "JSON.GET j", "{\"a\":{},\"b\":{\"a\":0}}" },
        .{ "JSON.CLEAR none", no_key },
        .{ "JSON.CLEAR none $.a", no_key },
    });
}

test "JSON.MERGE follows RFC 7396" {
    try expectAnswers(&.{
        .{ "JSON.MERGE j $.a 1", "ERR new objects must be created at the root" },
        .{ "JSON.MERGE j $ {\"a\":2,\"gone\":null,\"o\":{\"x\":null,\"y\":1}}", "OK" },
        .{ "JSON.GET j", "{\"a\":2,\"o\":{\"y\":1}}" },
        .{ "JSON.MERGE j $.b 8", "OK" },
        .{ "JSON.MERGE j $.a 3", "OK" },
        .{ "JSON.MERGE j $ {\"b\":null,\"o\":{\"z\":[null,{\"k\":null}]}}", "OK" },
        .{ "JSON.GET j", "{\"a\":3,\"o\":{\"y\":1,\"z\":[null,{\"k\":null}]}}" },
        .{ "JSON.MERGE j $.o.z [1]", "OK" },
        .{ "JSON.MERGE j $.a {\"now\":{\"an\":\"object\",\"no\":null}}", "OK" },
        .{ "JSON.GET j", "{\"a\":{\"now\":{\"an\":\"object\"}},\"o\":{\"y\":1,\"z\":[1]}}" },
        .{ "JSON.MERGE j $.new {\"p\":1,\"q\":null}", "OK" },
        .{ "JSON.MERGE j $.new.r null", "OK" },
        .{ "JSON.MERGE j $.o null", "OK" },
        .{ "JSON.GET j", "{\"a\":{\"now\":{\"an\":\"object\"}},\"new\":{\"p\":1}}" },
        .{ "JSON.MERGE j $.* {\"c\":1}", "OK" },
        .{ "JSON.GET j", "{\"a\":{\"now\":{\"an\":\"object\"},\"c\":1},\"new\":{\"p\":1,\"c\":1}}" },
        .{ "JSON.MERGE j $..none 1", "ERR wrong static path" },
        .{ "JSON.MERGE j $ [1,2]", "OK" },
        .{ "JSON.MERGE j $[0] {\"a\":1}", "OK" },
        .{ "JSON.GET j", "[{\"a\":1},2]" },
        .{ "JSON.MERGE j $[5] 1", "ERR array index out of range" },
        .{ "JSON.MERGE j $ null", "OK" },
        .{ "JSON.GET j", "null" },
    });
}

test "JSON.MSET does all or nothing, and JSON.MGET takes what it finds" {
    const words = "ERR wrong number of arguments for 'json.mset' command";
    try expectAnswers(&.{
        .{ "JSON.MSET a $ {\"x\":1} b . [1,2]", "OK" },
        .{ "JSON.MSET a $.x 2 b [0] 5 c $ 3 a $.y 4", "OK" },
        .{ "JSON.GET a", "{\"x\":2,\"y\":4}" },
        .{ "JSON.GET b", "[5,2]" },
        .{ "JSON.GET c", "3" },
        .{ "JSON.MSET a $.x 9 none $.x 1", "ERR new objects must be created at the root" },
        .{ "JSON.MSET a $.x 9 b $[7] 1", "ERR array index out of range" },
        .{ "JSON.MSET a $.x 9 b $..x 1", "ERR wrong static path" },
        .{ "JSON.MSET a $.x 9 b $ x", "ERR invalid JSON" },
        .{ "SET text t", "OK" },
        .{ "JSON.MSET a $.x 9 text $ 1", wrong_type },
        .{ "JSON.MSET a $.x 9 b $", words },
        .{ "JSON.GET a", "{\"x\":2,\"y\":4}" },
        .{ "JSON.MGET a b none text c $.x", "[[2] [] nil nil []]" },
        .{ "JSON.MGET a b none c .x", "[2 nil nil nil]" },
        .{ "JSON.MGET a c .", "[{\"x\":2,\"y\":4} 3]" },
        .{ "JSON.MGET a c $.[", "ERR invalid path at position 3: '$.['" },
        .{ "JSON.MGET a", "ERR wrong number of arguments for 'json.mget' command" },
    });
}

test "JSON.RESP" {
    try expectAnswers(&.{
        .{ "JSON.SET j $ {\"a\":[1,-1.5,\"x\",null,true,{\"b\":false}],\"big\":18446744073709551615}", "OK" },
        .{ "JSON.RESP j", "[{ a [[ 1 -1.5 x nil true [{ b false]] big 18446744073709551615]" },
        .{ "JSON.RESP j $.a[0:2]", "[1 -1.5]" },
        .{ "JSON.RESP j .a[2]", "x" },
        .{ "JSON.RESP j $.none", "[]" },
        .{ "JSON.RESP j .none", "ERR Path '$.none' does not exist" },
        .{ "JSON.RESP none", "nil" },
        .{ "JSON.RESP none $", "nil" },
    });
}

test "JSON.DEBUG" {
    try expectAnswers(&.{
        .{ "JSON.SET j $ {\"a\":[1,2],\"b\":\"x\"}", "OK" },
        .{ "JSON.DEBUG MEMORY none", "0" },
        .{ "JSON.DEBUG MEMORY none $", "[]" },
        .{ "JSON.DEBUG MEMORY j .none", "ERR Path '$.none' does not exist" },
        .{ "JSON.DEBUG MEMORY j $.none", "[]" },
        .{ "JSON.DEBUG MEMORY", "ERR wrong number of arguments for 'json.debug' command" },
        .{ "JSON.DEBUG OTHER", "ERR unknown subcommand - try `JSON.DEBUG HELP`" },
        .{
            "JSON.DEBUG HELP",
            "[MEMORY <key> [path] - reports memory usage HELP                - this message]",
        },
    });
    var running: Running = undefined;
    try running.start();
    defer running.deinit();
    const client = try running.connect();
    defer client.close(testing.io);
    var arena_state = std.heap.ArenaAllocator.init(testing.allocator);
    defer arena_state.deinit();
    const arena = arena_state.allocator();
    _ = try ask(client, arena, "JSON.SET j $ {\"a\":[1,2],\"b\":\"x\"}");
    const all = try std.fmt.parseInt(u64, try ask(client, arena, "JSON.DEBUG MEMORY j"), 10);
    const part = try std.fmt.parseInt(u64, try ask(client, arena, "JSON.DEBUG MEMORY j .a"), 10);
    try testing.expect(part > 0 and part < all);
    try testing.expect(all < 1024);
}

test "a client that speaks RESP3 gets numbers, and types in an array" {
    try expectFrom(true, &.{
        .{ "JSON.SET j $ {\"a\":2,\"b\":{\"a\":5.5},\"c\":{\"a\":\"x\"},\"d\":[1.0,true]}", "OK" },
        .{ "JSON.NUMINCRBY j $..a 1", "[3 6.5 nil]" },
        .{ "JSON.NUMINCRBY j .a 1", "[4]" },
        .{ "JSON.NUMMULTBY j .b.a 2", "[13]" },
        .{ "JSON.TYPE j", "[object]" },
        .{ "JSON.TYPE j $..a", "[[integer number string]]" },
        .{ "JSON.TYPE none", "[nil]" },
        .{ "JSON.GET j $.b.a", "[13.0]" },
        .{ "JSON.RESP j .d", "[[ 1 true]" },
        .{ "JSON.GET none", "nil" },
    });
}

test "a key of another type, and a command without enough words" {
    var running: Running = undefined;
    try running.start();
    defer running.deinit();
    const client = try running.connect();
    defer client.close(testing.io);
    var arena_state = std.heap.ArenaAllocator.init(testing.allocator);
    defer arena_state.deinit();
    const arena = arena_state.allocator();
    try testing.expectEqualStrings("OK", try ask(client, arena, "SET text t"));
    for ([_][]const u8{
        "JSON.SET text $ 1",       "JSON.GET text $",             "JSON.DEL text $",
        "JSON.FORGET text $.a",    "JSON.TYPE text $",            "JSON.NUMINCRBY text $ 1",
        "JSON.NUMMULTBY text $ 1", "JSON.STRAPPEND text $ \"a\"", "JSON.STRLEN text $",
        "JSON.TOGGLE text $",      "JSON.CLEAR text $",           "JSON.ARRAPPEND text $ 1",
        "JSON.ARRINDEX text $ 1",  "JSON.ARRINSERT text $ 0 1",   "JSON.ARRLEN text $",
        "JSON.ARRPOP text $",      "JSON.ARRTRIM text $ 0 1",     "JSON.OBJKEYS text $",
        "JSON.OBJLEN text $",      "JSON.RESP text $",            "JSON.MERGE text $ 1",
    }) |line| {
        try testing.expectEqualStrings(wrong_type, try ask(client, arena, line));
        const name = line[0..std.mem.indexOfScalar(u8, line, ' ').?];
        const answer = try ask(client, arena, name);
        const lower = try std.ascii.allocLowerString(arena, name);
        const expected = "ERR wrong number of arguments for '{s}' command";
        try testing.expectEqualStrings(try std.fmt.allocPrint(arena, expected, .{lower}), answer);
    }
    try testing.expectEqualStrings("t", try ask(client, arena, "GET text"));
}

test "a command with too many words is refused" {
    var running: Running = undefined;
    try running.start();
    defer running.deinit();
    const client = try running.connect();
    defer client.close(testing.io);
    var arena_state = std.heap.ArenaAllocator.init(testing.allocator);
    defer arena_state.deinit();
    const arena = arena_state.allocator();
    const document = "{\"a\":[1,\"x\",true]}";
    try testing.expectEqualStrings("OK", try ask(client, arena, "JSON.SET j $ " ++ document));
    for ([_][]const u8{
        "json.del j $ x",            "json.forget j $ x",      "json.type j $ x",
        "json.numincrby j $ 1 1",    "json.nummultby j $ 1 1", "json.strappend j $ \"a\" \"b\"",
        "json.strlen j $ x",         "json.toggle j $ x",      "json.clear j $ x",
        "json.arrindex j $ 1 0 0 0", "json.arrlen j $.a x",    "json.arrpop j $.a 0 0",
        "json.arrtrim j $.a 0 0 0",  "json.objkeys j $ x",     "json.objlen j $ x",
        "json.resp j $ x",           "json.merge j $ 1 1",     "json.debug MEMORY j $ x",
    }) |line| {
        const name = line[0..std.mem.indexOfScalar(u8, line, ' ').?];
        const expected = "ERR wrong number of arguments for '{s}' command";
        const answer = try ask(client, arena, line);
        try testing.expectEqualStrings(try std.fmt.allocPrint(arena, expected, .{name}), answer);
    }
    try testing.expectEqualStrings(document, try ask(client, arena, "JSON.GET j"));
}
