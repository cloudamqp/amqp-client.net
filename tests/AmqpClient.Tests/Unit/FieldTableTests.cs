using CloudAMQP.Amqp.Protocol;
using CloudAMQP.Amqp.Tests.Support;
using Xunit;

namespace CloudAMQP.Amqp.Tests.Unit;

public class FieldTableTests
{
    internal static byte[] Encode(IReadOnlyDictionary<string, object?>? table)
    {
        byte[] buffer = new byte[FieldTable.Size(table)];
        int written = FieldTable.Write(buffer, table);
        Assert.Equal(buffer.Length, written);
        return buffer;
    }

    private static object? RoundTrip(object? value) =>
        FieldTable.Read(Encode(new Dictionary<string, object?> { ["k"] = value }).AsSpan(4))["k"];

    private static string Hex(object? value) =>
        Convert.ToHexString(Encode(new Dictionary<string, object?> { ["k"] = value }));

    /// <summary>
    /// The string "x" inside <paramref name="depth"/> tables ('F') and arrays ('A'). The level
    /// picks its kind from <paramref name="kinds"/>, which repeats.
    /// </summary>
    internal static object Nested(int depth, string kinds)
    {
        object value = "x";
        for (int level = depth; level >= 1; level--)
            value =
                kinds[level % kinds.Length] == 'F'
                    ? new Dictionary<string, object?> { ["t"] = value }
                    : new object?[] { value };
        return value;
    }

    [Fact]
    public void Primitive_values_round_trip_with_their_dotnet_type()
    {
        Assert.Equal(true, RoundTrip(true));
        Assert.Equal(false, RoundTrip(false));
        Assert.Equal((sbyte)-5, RoundTrip((sbyte)-5));
        Assert.Equal((byte)250, RoundTrip((byte)250));
        Assert.Equal((short)-1234, RoundTrip((short)-1234));
        Assert.Equal((ushort)65000, RoundTrip((ushort)65000));
        Assert.Equal(-42, RoundTrip(-42));
        Assert.Equal(4_000_000_000u, RoundTrip(4_000_000_000u));
        Assert.Equal(-9_000_000_000L, RoundTrip(-9_000_000_000L));
        Assert.Equal(1.5f, RoundTrip(1.5f));
        Assert.Equal(Math.PI, RoundTrip(Math.PI));
        Assert.Null(RoundTrip(null));
    }

    [Fact]
    public void Each_supported_type_has_its_type_tag_and_decodes_to_its_dotnet_type()
    {
        var time = DateTimeOffset.FromUnixTimeSeconds(1704067200);
        (object? Sent, char Tag, object? Received)[] mapping =
        [
            ("text", 'S', "text"),
            (true, 't', true),
            ((sbyte)-5, 'b', (sbyte)-5),
            ((byte)250, 'B', (byte)250),
            ((short)-1234, 's', (short)-1234),
            ((ushort)65000, 'u', (ushort)65000),
            (-42, 'I', -42),
            (4_000_000_000u, 'i', 4_000_000_000u),
            (-9_000_000_000L, 'l', -9_000_000_000L),
            (1.5f, 'f', 1.5f),
            (Math.PI, 'd', Math.PI),
            (1.5m, 'D', 1.5m),
            (time, 'T', time),
            (time.UtcDateTime, 'T', time),
            (new byte[] { 1, 2 }, 'x', new byte[] { 1, 2 }),
            (new ReadOnlyMemory<byte>([1, 2]), 'x', new byte[] { 1, 2 }),
            (
                new SortedList<string, object?> { ["a"] = 1 },
                'F',
                new Dictionary<string, object?> { ["a"] = 1 }
            ),
            (new List<object?> { 1, "x" }, 'A', new object?[] { 1, "x" }),
            (null, 'V', null),
        ];

        foreach ((object? sent, char tag, object? received) in mapping)
        {
            byte[] encoded = Encode(new Dictionary<string, object?> { ["k"] = sent });
            object? decoded = FieldTable.Read(encoded.AsSpan(4))["k"];

            Assert.Equal(tag, (char)encoded[6]);
            Assert.Equal(received?.GetType(), decoded?.GetType());
            Assert.Equal(received, decoded);
        }
    }

    [Theory]
    [InlineData("1.5")]
    [InlineData("-1.5")]
    [InlineData("0")]
    [InlineData("123.4567")]
    [InlineData("-0.001")]
    [InlineData("2147483647")]
    [InlineData("-2147483647")]
    [InlineData("-2147483648")]
    [InlineData("0.2147483647")]
    public void Decimal_round_trips(string text)
    {
        decimal value = decimal.Parse(text, System.Globalization.CultureInfo.InvariantCulture);
        Assert.Equal(value, RoundTrip(value));
    }

    [Theory]
    [InlineData("2147483648")]
    [InlineData("-2147483649")]
    [InlineData("79228162514264337593543950335")]
    [InlineData("0.3333333333333333333333333333")]
    public void Decimal_that_does_not_fit_32_bits_throws(string text)
    {
        decimal value = decimal.Parse(text, System.Globalization.CultureInfo.InvariantCulture);
        var table = new Dictionary<string, object?> { ["k"] = value };
        Assert.Throws<ArgumentOutOfRangeException>(() => FieldTable.Size(table));
        Assert.Throws<ArgumentOutOfRangeException>(() => FieldTable.Write(new byte[64], table));
        var nested = new Dictionary<string, object?> { ["k"] = new object?[] { table } };
        Assert.Throws<ArgumentOutOfRangeException>(() => FieldTable.Size(nested));
    }

    [Fact]
    public void Strings_round_trip_including_non_ascii_and_empty()
    {
        Assert.Equal("hello", RoundTrip("hello"));
        Assert.Equal("räksmörgås 🦐 日本", RoundTrip("räksmörgås 🦐 日本"));
        Assert.Equal("", RoundTrip(""));
    }

    [Fact]
    public void Byte_array_and_memory_decode_as_byte_array()
    {
        Assert.Equal(new byte[] { 1, 2, 3 }, RoundTrip(new byte[] { 1, 2, 3 }));
        Assert.Equal(new byte[] { 9, 8 }, RoundTrip(new ReadOnlyMemory<byte>([9, 8])));
        Assert.Equal(Array.Empty<byte>(), RoundTrip(Array.Empty<byte>()));
    }

    [Fact]
    public void Timestamps_round_trip_at_second_precision()
    {
        var offset = new DateTimeOffset(2024, 5, 6, 7, 8, 9, 456, TimeSpan.FromHours(2));
        Assert.Equal(offset.AddMilliseconds(-456), RoundTrip(offset));
        var utc = new DateTime(2024, 1, 2, 3, 4, 5, DateTimeKind.Utc);
        Assert.Equal(new DateTimeOffset(utc), RoundTrip(utc));
    }

    [Theory]
    [InlineData("000001948F9A2C00", 253_402_300_799)]
    [InlineData("8000000000000000", -62_135_596_800)]
    public void Timestamp_outside_the_DateTimeOffset_range_is_clamped(string wire, long expected)
    {
        byte[] content = [1, (byte)'k', (byte)'T', .. Convert.FromHexString(wire)];
        Assert.Equal(DateTimeOffset.FromUnixTimeSeconds(expected), FieldTable.Read(content)["k"]);
    }

    [Fact]
    public void Nested_tables_and_arrays_round_trip()
    {
        var table = new Dictionary<string, object?>
        {
            ["inner"] = new Dictionary<string, object?>
            {
                ["x"] = 1,
                ["deeper"] = new Dictionary<string, object?> { ["y"] = "z" },
            },
            ["list"] = new object?[]
            {
                1,
                "two",
                null,
                new object?[] { 3L, true },
                new Dictionary<string, object?> { ["a"] = 1 },
            },
            ["ints"] = new List<int> { 1, 2 },
            ["empty"] = Array.Empty<object?>(),
        };
        var decoded = FieldTable.Read(Encode(table).AsSpan(4));

        var inner = Assert.IsType<Dictionary<string, object?>>(decoded["inner"]);
        Assert.Equal(1, inner["x"]);
        Assert.Equal("z", Assert.IsType<Dictionary<string, object?>>(inner["deeper"])["y"]);
        var list = Assert.IsType<object?[]>(decoded["list"]);
        Assert.Equal(1, list[0]);
        Assert.Equal("two", list[1]);
        Assert.Null(list[2]);
        Assert.Equal(new object?[] { 3L, true }, Assert.IsType<object?[]>(list[3]));
        Assert.Equal(1, Assert.IsType<Dictionary<string, object?>>(list[4])["a"]);
        Assert.Equal(new object?[] { 1, 2 }, decoded["ints"]);
        Assert.Empty(Assert.IsType<object?[]>(decoded["empty"]));
    }

    [Fact]
    public void Arrays_nested_32_levels_deep_decode()
    {
        object? value = FieldTable.Read(RawPublisher.NestedHeaders(32).AsSpan(4))["a"];
        for (int level = 1; level < 32; level++)
            value = Assert.Single(Assert.IsType<object?[]>(value));
        Assert.Empty(Assert.IsType<object?[]>(value));
    }

    [Theory]
    [InlineData(33)]
    [InlineData(6000)]
    public void Arrays_nested_more_than_32_levels_deep_throw_format_exception(int depth)
    {
        byte[] table = RawPublisher.NestedHeaders(depth);
        Assert.Throws<FormatException>(() => FieldTable.Read(table.AsSpan(4)));
    }

    [Fact]
    public void Tables_nested_more_than_32_levels_deep_throw_format_exception()
    {
        var table = new Dictionary<string, object?>();
        for (int level = 1; level < 32; level++)
            table = new Dictionary<string, object?> { ["t"] = table };
        byte[] buffer = new byte[512];
        int written = FieldTable.Write(
            buffer,
            new Dictionary<string, object?>
            {
                ["k"] = new Dictionary<string, object?> { ["t"] = table },
            }
        );
        Assert.Throws<FormatException>(() => FieldTable.Read(buffer.AsSpan(4, written - 4)));
    }

    [Theory]
    [InlineData("F")]
    [InlineData("A")]
    [InlineData("FA")]
    [InlineData("AAF")]
    public void Values_nested_32_levels_deep_round_trip(string kinds)
    {
        object? value = RoundTrip(Nested(32, kinds));
        for (int level = 1; level <= 32; level++)
            value =
                kinds[level % kinds.Length] == 'F'
                    ? Assert.IsType<Dictionary<string, object?>>(value)["t"]
                    : Assert.Single(Assert.IsType<object?[]>(value));
        Assert.Equal("x", value);
    }

    [Theory]
    [InlineData("F")]
    [InlineData("A")]
    [InlineData("FA")]
    [InlineData("AAF")]
    public void Values_nested_more_than_32_levels_deep_throw_argument_exception(string kinds)
    {
        var table = new Dictionary<string, object?> { ["k"] = Nested(33, kinds) };
        var error = Assert.Throws<ArgumentException>(() => FieldTable.Size(table));
        Assert.Contains("more than 32 levels", error.Message, StringComparison.Ordinal);
    }

    [Fact]
    public void Value_that_contains_itself_throws_argument_exception()
    {
        var list = new List<object?> { 1 };
        list.Add(list);
        var table = new Dictionary<string, object?> { ["a"] = 1 };
        table["self"] = table;
        IDictionary<string, object?> plain = new System.Dynamic.ExpandoObject();
        plain["self"] = plain;
        var mixed = new Dictionary<string, object?>();
        mixed["list"] = new object?[] { new SortedList<string, object?> { ["table"] = mixed } };

        Assert.Throws<ArgumentException>(() => FieldTable.Size(table));
        Assert.Throws<ArgumentException>(() => FieldTable.Size(mixed));
        foreach (object value in new object[] { list, plain })
        {
            var holder = new Dictionary<string, object?> { ["k"] = value };
            Assert.Throws<ArgumentException>(() => FieldTable.Size(holder));
        }
    }

    [Fact]
    public void Read_only_dictionary_and_plain_idictionary_both_encode_as_tables()
    {
        IDictionary<string, object?> sorted = new SortedList<string, object?> { ["a"] = 1 };
        var decoded = RoundTrip(sorted);
        Assert.Equal(1, Assert.IsType<Dictionary<string, object?>>(decoded)["a"]);
    }

    [Fact]
    public void A_copy_encodes_like_the_original_and_does_not_change_with_it()
    {
        byte[] bytes = [1, 2];
        byte[] memory = [3, 4];
        var list = new List<object?>
        {
            "a",
            new Dictionary<string, object?> { ["n"] = 1 },
        };
        var inner = new Dictionary<string, object?> { ["bytes"] = bytes, ["list"] = list };
        IDictionary<string, object?> plain = new System.Dynamic.ExpandoObject();
        plain["decimal"] = 1.5m;
        var table = new Dictionary<string, object?>
        {
            ["inner"] = inner,
            ["memory"] = new ReadOnlyMemory<byte>(memory),
            ["plain"] = plain,
            ["ints"] = new[] { 1, 2 },
            ["string"] = "text",
            ["null"] = null,
            ["time"] = DateTimeOffset.FromUnixTimeSeconds(1704067200),
        };
        byte[] encoded = Encode(table);

        Dictionary<string, object?>? copy = FieldTable.Copy(table);
        bytes[0] = 9;
        memory[0] = 9;
        list.Add("b");
        ((Dictionary<string, object?>)list[1]!)["n"] = 2;
        inner["more"] = true;
        plain["decimal"] = 2.5m;
        table.Remove("string");

        Assert.Equal(encoded, Encode(copy));
        Assert.NotEqual(encoded, Encode(table));
        Assert.Null(FieldTable.Copy(null));
    }

    [Fact]
    public void Int_boundaries_keep_their_width()
    {
        Assert.Equal("00000007016B49" + "7FFFFFFF", Hex(int.MaxValue));
        Assert.Equal("00000007016B49" + "80000000", Hex(int.MinValue));
        Assert.Equal("0000000B016B6C" + "0000000080000000", Hex(2147483648L));
        Assert.Equal("0000000B016B6C" + "FFFFFFFF7FFFFFFF", Hex(-2147483649L));
        Assert.Equal(int.MaxValue, RoundTrip(int.MaxValue));
        Assert.Equal(int.MinValue, RoundTrip(int.MinValue));
        Assert.Equal(2147483648L, RoundTrip(2147483648L));
        Assert.Equal(-2147483649L, RoundTrip(-2147483649L));
        Assert.Equal(long.MaxValue, RoundTrip(long.MaxValue));
        Assert.Equal(long.MinValue, RoundTrip(long.MinValue));
    }

    [Fact]
    public void Values_encode_to_the_rabbitmq_type_tags()
    {
        Assert.Equal("00000004016B7401", Hex(true));
        Assert.Equal("00000007016B4900000001", Hex(1));
        Assert.Equal("0000000A016B5300000003" + "68C3A9", Hex("hé"));
        Assert.Equal("00000008016B44" + "01" + "0000000F", Hex(1.5m));
        Assert.Equal("00000008016B44" + "01" + "FFFFFFF1", Hex(-1.5m));
        Assert.Equal("00000003016B56", Hex(null));
        Assert.Equal("00000009016B7800000002" + "0102", Hex(new byte[] { 1, 2 }));
        Assert.Equal(
            "0000000B016B54" + "0000000065920080",
            Hex(DateTimeOffset.FromUnixTimeSeconds(1704067200))
        );
        Assert.Equal(
            "00000012016B41" + "0000000B" + "4900000001" + "530000000178",
            Hex(new object?[] { 1, "x" })
        );
        Assert.Equal(
            "0000000B016B46" + "00000004" + "01617401",
            Hex(new Dictionary<string, object?> { ["a"] = true })
        );
    }

    [Fact]
    public void Null_and_empty_tables_encode_as_zero_length()
    {
        Assert.Equal("00000000", Convert.ToHexString(Encode(null)));
        Assert.Equal("00000000", Convert.ToHexString(Encode(new Dictionary<string, object?>())));
        Assert.Empty(FieldTable.Read([]));
    }

    [Fact]
    public void Size_equals_bytes_written_for_a_mixed_table()
    {
        var table = new Dictionary<string, object?>
        {
            ["s"] = "ünïcödé",
            ["n"] = 1.25m,
            ["t"] = DateTime.UtcNow,
            ["a"] = new object?[]
            {
                1,
                new byte[10],
                new Dictionary<string, object?> { ["x"] = 2.0 },
            },
            ["m"] = new ReadOnlyMemory<byte>(new byte[7]),
            ["ключ"] = (ushort)3,
        };
        byte[] buffer = new byte[FieldTable.Size(table) + 100];
        Assert.Equal(FieldTable.Size(table), FieldTable.Write(buffer, table));
    }

    [Fact]
    public void Type_tags_L_and_U_of_amqp_0_9_decode_as_signed_integers()
    {
        byte[] content =
        [
            .. (byte[])[1, (byte)'a', (byte)'L', 0xFF, 0xFF, 0xFF, 0xFD, 0xE7, 0x8E, 0xE6, 0x00],
            .. (byte[])[1, (byte)'b', (byte)'U', 0xFB, 0x2E],
            .. (byte[])[1, (byte)'c', (byte)'t', 1],
        ];

        Dictionary<string, object?> table = FieldTable.Read(content);

        Assert.Equal(-9_000_000_000L, table["a"]);
        Assert.Equal((short)-1234, table["b"]);
        Assert.Equal(true, table["c"]);
    }

    [Theory]
    [InlineData((byte)'Z')]
    [InlineData((byte)0)]
    public void Unknown_type_tag_throws_format_exception(byte tag)
    {
        byte[] content = [1, (byte)'k', tag, 0, 0, 0, 0];
        var error = Assert.Throws<FormatException>(() => FieldTable.Read(content));
        Assert.Contains($"0x{tag:X2}", error.Message, StringComparison.Ordinal);
    }

    [Fact]
    public void Unsupported_dotnet_type_throws_not_supported()
    {
        var table = new Dictionary<string, object?> { ["g"] = Guid.NewGuid() };
        var error = Assert.Throws<NotSupportedException>(() => FieldTable.Size(table));
        Assert.Contains("System.Guid", error.Message, StringComparison.Ordinal);
        Assert.Throws<NotSupportedException>(() => FieldTable.Write(new byte[64], table));
        Assert.Throws<NotSupportedException>(() => Hex(new object?[] { 1, new object() }));
    }

    [Fact]
    public void Key_longer_than_255_bytes_throws_argument_exception()
    {
        var table = new Dictionary<string, object?> { [new string('k', 256)] = 1 };
        Assert.Throws<ArgumentException>(() => FieldTable.Size(table));
    }
}
