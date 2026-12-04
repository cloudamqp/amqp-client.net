using CloudAMQP.Amqp.Protocol;
using Xunit;

namespace CloudAMQP.Amqp.Tests.Unit;

public class WireTests
{
    [Fact]
    public void Primitives_are_big_endian()
    {
        byte[] buffer = new byte[2 + 4 + 8];
        var w = new WireWriter(buffer);
        w.WriteUInt16(0x0102);
        w.WriteInt32(-2);
        w.WriteUInt64(0x0102030405060708);
        Assert.Equal("0102" + "FFFFFFFE" + "0102030405060708", Convert.ToHexString(buffer));

        var r = new WireReader(buffer);
        Assert.Equal(0x0102, r.ReadUInt16());
        Assert.Equal(-2, r.ReadInt32());
        Assert.Equal(0x0102030405060708UL, r.ReadUInt64());
        Assert.Equal(0, r.Remaining);
    }

    [Fact]
    public void Short_and_long_strings_round_trip_with_utf8_byte_lengths()
    {
        byte[] buffer = new byte[64];
        var w = new WireWriter(buffer);
        w.WriteShortString("é");
        w.WriteShortString(null);
        w.WriteLongString("日");
        Assert.Equal(
            "02C3A9" + "00" + "00000003E697A5",
            Convert.ToHexString(buffer.AsSpan(0, w.Position))
        );

        var r = new WireReader(buffer);
        Assert.Equal("é", r.ReadShortString());
        Assert.Equal("", r.ReadShortString());
        Assert.Equal("日", r.ReadLongString());
    }

    [Fact]
    public void Short_string_size_counts_utf8_bytes_and_caps_at_255()
    {
        Assert.Equal(1, WireWriter.ShortStringSize(null, "x"));
        Assert.Equal(1, WireWriter.ShortStringSize("", "x"));
        Assert.Equal(256, WireWriter.ShortStringSize(new string('a', 255), "x"));
        var error = Assert.Throws<ArgumentException>(() =>
            WireWriter.ShortStringSize(new string('ö', 128), "queue")
        );
        Assert.Equal("queue", error.ParamName);
        Assert.Contains("256", error.Message, StringComparison.Ordinal);
    }

    [Fact]
    public void Short_string_cache_returns_the_same_instance_for_repeated_bytes()
    {
        byte[] bytes =
        [
            3,
            (byte)'a',
            (byte)'b',
            (byte)'c',
            3,
            (byte)'a',
            (byte)'b',
            (byte)'c',
            3,
            (byte)'x',
            (byte)'y',
            (byte)'z',
            0,
        ];
        var cache = new ShortStringCache();
        var r = new WireReader(bytes);
        string first = cache.Read(ref r);
        string second = cache.Read(ref r);
        string third = cache.Read(ref r);
        Assert.Equal("abc", first);
        Assert.Same(first, second);
        Assert.Equal("xyz", third);
        Assert.Equal("", cache.Read(ref r));
        Assert.Equal(0, r.Remaining);
    }
}
