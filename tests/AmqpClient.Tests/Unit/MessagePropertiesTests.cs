using System.Buffers.Binary;
using CloudAMQP.Amqp.Protocol;
using CloudAMQP.Amqp.Tests.Support;
using Xunit;

namespace CloudAMQP.Amqp.Tests.Unit;

public class MessagePropertiesTests
{
    internal static byte[] Encode(MessageProperties properties)
    {
        byte[] buffer = new byte[properties.EncodedSize()];
        var writer = new WireWriter(buffer);
        properties.Encode(ref writer);
        Assert.Equal(buffer.Length, writer.Position);
        return buffer;
    }

    internal static MessageProperties Decode(byte[] bytes)
    {
        var reader = new WireReader(bytes);
        var properties = MessageProperties.Decode(ref reader, out Exception? headersError);
        Assert.Null(headersError);
        Assert.Equal(0, reader.Remaining);
        return properties;
    }

    private static MessageProperties All() =>
        new()
        {
            ContentType = "application/json",
            ContentEncoding = "gzip",
            Headers = new Dictionary<string, object?>
            {
                ["x-count"] = 3,
                ["nested"] = new Dictionary<string, object?> { ["a"] = "b" },
            },
            DeliveryMode = 2,
            Priority = 9,
            CorrelationId = "corr-1",
            ReplyTo = "amq.rabbitmq.reply-to",
            Expiration = "60000",
            MessageId = "msg-ö",
            Timestamp = DateTimeOffset.FromUnixTimeSeconds(1_700_000_000),
            Type = "order.created",
            UserId = "guest",
            AppId = "tests",
        };

    [Fact]
    public void All_13_properties_round_trip()
    {
        MessageProperties expected = All();
        MessageProperties actual = Decode(Encode(expected));

        Assert.Equal(expected.ContentType, actual.ContentType);
        Assert.Equal(expected.ContentEncoding, actual.ContentEncoding);
        Assert.Equal(3, actual.Headers!["x-count"]);
        Assert.Equal(
            "b",
            Assert.IsType<Dictionary<string, object?>>(actual.Headers["nested"])["a"]
        );
        Assert.Equal(expected.DeliveryMode, actual.DeliveryMode);
        Assert.Equal(expected.Priority, actual.Priority);
        Assert.Equal(expected.CorrelationId, actual.CorrelationId);
        Assert.Equal(expected.ReplyTo, actual.ReplyTo);
        Assert.Equal(expected.Expiration, actual.Expiration);
        Assert.Equal(expected.MessageId, actual.MessageId);
        Assert.Equal(expected.Timestamp, actual.Timestamp);
        Assert.Equal(expected.Type, actual.Type);
        Assert.Equal(expected.UserId, actual.UserId);
        Assert.Equal(expected.AppId, actual.AppId);
    }

    [Fact]
    public void All_properties_set_all_13_flag_bits()
    {
        Assert.Equal(0xFFF8, BinaryPrimitives.ReadUInt16BigEndian(Encode(All())));
    }

    [Theory]
    [InlineData(nameof(MessageProperties.ContentType), 0x8000)]
    [InlineData(nameof(MessageProperties.ContentEncoding), 0x4000)]
    [InlineData(nameof(MessageProperties.Headers), 0x2000)]
    [InlineData(nameof(MessageProperties.DeliveryMode), 0x1000)]
    [InlineData(nameof(MessageProperties.Priority), 0x0800)]
    [InlineData(nameof(MessageProperties.CorrelationId), 0x0400)]
    [InlineData(nameof(MessageProperties.ReplyTo), 0x0200)]
    [InlineData(nameof(MessageProperties.Expiration), 0x0100)]
    [InlineData(nameof(MessageProperties.MessageId), 0x0080)]
    [InlineData(nameof(MessageProperties.Timestamp), 0x0040)]
    [InlineData(nameof(MessageProperties.Type), 0x0020)]
    [InlineData(nameof(MessageProperties.UserId), 0x0010)]
    [InlineData(nameof(MessageProperties.AppId), 0x0008)]
    public void Each_property_sets_its_own_flag_bit(string name, int flag)
    {
        MessageProperties p = name switch
        {
            nameof(MessageProperties.ContentType) => new() { ContentType = "x" },
            nameof(MessageProperties.ContentEncoding) => new() { ContentEncoding = "x" },
            nameof(MessageProperties.Headers) => new()
            {
                Headers = new Dictionary<string, object?>(),
            },
            nameof(MessageProperties.DeliveryMode) => new() { DeliveryMode = 1 },
            nameof(MessageProperties.Priority) => new() { Priority = 0 },
            nameof(MessageProperties.CorrelationId) => new() { CorrelationId = "x" },
            nameof(MessageProperties.ReplyTo) => new() { ReplyTo = "x" },
            nameof(MessageProperties.Expiration) => new() { Expiration = "x" },
            nameof(MessageProperties.MessageId) => new() { MessageId = "x" },
            nameof(MessageProperties.Timestamp) => new() { Timestamp = DateTimeOffset.UnixEpoch },
            nameof(MessageProperties.Type) => new() { Type = "x" },
            nameof(MessageProperties.UserId) => new() { UserId = "x" },
            nameof(MessageProperties.AppId) => new() { AppId = "x" },
            _ => throw new ArgumentOutOfRangeException(nameof(name)),
        };
        byte[] bytes = Encode(p);
        Assert.Equal(flag, BinaryPrimitives.ReadUInt16BigEndian(bytes));
        Assert.Equal(p, Decode(bytes) with { Headers = p.Headers });
    }

    [Fact]
    public void Empty_properties_encode_to_two_zero_bytes()
    {
        Assert.Equal("0000", Convert.ToHexString(Encode(new MessageProperties())));
        Assert.Equal(new MessageProperties(), Decode([0, 0]));
    }

    [Fact]
    public void Empty_strings_are_present_but_zero_length()
    {
        byte[] bytes = Encode(new MessageProperties { ContentType = "", AppId = "" });
        Assert.Equal("80080000", Convert.ToHexString(bytes));
        MessageProperties decoded = Decode(bytes);
        Assert.Equal("", decoded.ContentType);
        Assert.Equal("", decoded.AppId);
        Assert.Null(decoded.Type);
    }

    [Fact]
    public void Encodes_values_in_flag_order()
    {
        var p = new MessageProperties
        {
            ContentType = "t",
            DeliveryMode = 2,
            Timestamp = DateTimeOffset.FromUnixTimeSeconds(1),
        };
        Assert.Equal("9040" + "0174" + "02" + "0000000000000001", Convert.ToHexString(Encode(p)));
    }

    [Fact]
    public void Timestamp_is_truncated_to_seconds()
    {
        var p = new MessageProperties
        {
            Timestamp = new DateTimeOffset(2024, 1, 1, 0, 0, 0, 999, TimeSpan.Zero),
        };
        Assert.Equal(
            new DateTimeOffset(2024, 1, 1, 0, 0, 0, TimeSpan.Zero),
            Decode(Encode(p)).Timestamp
        );
    }

    [Theory]
    [InlineData(1_700_000_000_000, 253_402_300_799)]
    [InlineData(long.MaxValue, 253_402_300_799)]
    [InlineData(long.MinValue, -62_135_596_800)]
    public void Timestamp_outside_the_DateTimeOffset_range_is_clamped(long wire, long expected)
    {
        byte[] bytes = new byte[10];
        BinaryPrimitives.WriteUInt16BigEndian(bytes, 0x0040);
        BinaryPrimitives.WriteInt64BigEndian(bytes.AsSpan(2), wire);
        Assert.Equal(DateTimeOffset.FromUnixTimeSeconds(expected), Decode(bytes).Timestamp);
    }

    [Fact]
    public void Undecodable_headers_are_skipped_and_the_other_properties_decode()
    {
        byte[][] tables =
        [
            RawPublisher.UndecodableHeaders,
            RawPublisher.NestedHeaders(33),
            [0, 0, 0, 3, 1, (byte)'k', (byte)'?'],
        ];
        foreach (byte[] table in tables)
        {
            // Content type, headers, delivery mode and message ID
            byte[] bytes = [0xB0, 0x80, 1, (byte)'t', .. table, 2, 1, (byte)'m'];
            var reader = new WireReader(bytes);

            MessageProperties decoded = MessageProperties.Decode(
                ref reader,
                out Exception? headersError
            );

            Assert.IsType<FormatException>(headersError);
            Assert.Equal(0, reader.Remaining);
            Assert.Equal(
                new MessageProperties
                {
                    ContentType = "t",
                    DeliveryMode = 2,
                    MessageId = "m",
                },
                decoded
            );
        }
    }

    [Fact]
    public void Headers_table_longer_than_the_frame_throws()
    {
        Assert.ThrowsAny<ArgumentException>(() =>
        {
            var reader = new WireReader([0x20, 0x00, 0, 0, 0, 100, 1, (byte)'k']);
            MessageProperties.Decode(ref reader, out _);
        });
    }

    [Fact]
    public void Encoded_size_matches_bytes_written_with_non_ascii()
    {
        var p = All() with { CorrelationId = "日本語", AppId = new string('é', 127) };
        Assert.Equal(p.EncodedSize(), Encode(p).Length);
    }

    [Theory]
    [InlineData(nameof(MessageProperties.ContentType))]
    [InlineData(nameof(MessageProperties.CorrelationId))]
    [InlineData(nameof(MessageProperties.ReplyTo))]
    [InlineData(nameof(MessageProperties.MessageId))]
    [InlineData(nameof(MessageProperties.AppId))]
    public void Short_string_over_255_bytes_throws_argument_exception(string name)
    {
        string tooLong = new('é', 128);
        MessageProperties p = name switch
        {
            nameof(MessageProperties.ContentType) => new() { ContentType = tooLong },
            nameof(MessageProperties.CorrelationId) => new() { CorrelationId = tooLong },
            nameof(MessageProperties.ReplyTo) => new() { ReplyTo = tooLong },
            nameof(MessageProperties.MessageId) => new() { MessageId = tooLong },
            _ => new() { AppId = tooLong },
        };
        var error = Assert.Throws<ArgumentException>(() => p.EncodedSize());
        Assert.Equal(name, error.ParamName);
    }

    [Fact]
    public void Short_string_of_exactly_255_bytes_is_allowed()
    {
        var p = new MessageProperties { MessageId = new string('a', 255) };
        Assert.Equal(p.MessageId, Decode(Encode(p)).MessageId);
    }

    [Fact]
    public void Persistent_maps_to_delivery_mode()
    {
        Assert.False(new MessageProperties().Persistent);
        Assert.Equal((byte)2, new MessageProperties { Persistent = true }.DeliveryMode);
        Assert.Equal((byte)1, new MessageProperties { Persistent = false }.DeliveryMode);
        Assert.True(new MessageProperties { DeliveryMode = 2 }.Persistent);
        Assert.False(new MessageProperties { DeliveryMode = 1 }.Persistent);
        Assert.True(Decode(Encode(new MessageProperties { Persistent = true })).Persistent);
    }

    [Fact]
    public void Headers_with_unsupported_value_throw_before_writing()
    {
        var p = new MessageProperties
        {
            Headers = new Dictionary<string, object?> { ["bad"] = new object() },
        };
        Assert.Throws<NotSupportedException>(() => p.EncodedSize());
    }
}
