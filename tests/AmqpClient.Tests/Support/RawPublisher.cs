using System.Buffers.Binary;
using System.Net.Sockets;
using System.Text;

namespace CloudAMQP.Amqp.Tests.Support;

/// <summary>
/// A hand-written AMQP publisher, to send property bytes that the client itself never writes.
/// </summary>
internal static class RawPublisher
{
    public const ushort HeadersFlag = 0x2000;
    public const ushort DeliveryModeFlag = 0x1000;
    public const ushort CorrelationIdFlag = 0x0400;
    public const ushort TimestampFlag = 0x0040;

    /// <summary>
    /// A header table that the broker accepts and the client cannot decode: a decimal with scale
    /// 29, 1 more than a .NET decimal can have.
    /// </summary>
    public static readonly byte[] UndecodableHeaders =
    [
        .. U32(8),
        .. ShortString("d"),
        (byte)'D',
        29,
        .. U32(1),
    ];

    /// <summary>
    /// A header table with 1 key, whose value is arrays nested <paramref name="depth"/> levels
    /// deep.
    /// </summary>
    public static byte[] NestedHeaders(int depth)
    {
        var table = new List<byte>([.. U32((uint)(2 + 5 * depth)), .. ShortString("a")]);
        for (int level = depth; level >= 1; level--)
            table.AddRange([(byte)'A', .. U32((uint)(5 * (level - 1)))]);
        return [.. table];
    }

    /// <summary>
    /// Publishes one message to <paramref name="queue"/> through the default exchange, on its own
    /// connection. Returns when the broker has closed that connection, so the message is routed.
    /// Uses the host, port, user and vhost of the broker URI, without TLS.
    /// </summary>
    public static async Task PublishAsync(
        string queue,
        ushort flags,
        byte[] properties,
        byte[] body,
        CancellationToken ct
    )
    {
        ConnectionOptions broker = ConnectionOptions.Parse(Broker.Uri);
        byte[] response = Encoding.UTF8.GetBytes($"\0{broker.User}\0{broker.Password}");
        using var tcp = new TcpClient();
        await tcp.ConnectAsync(broker.Host, broker.Port, ct);
        NetworkStream stream = tcp.GetStream();
        await stream.WriteAsync((byte[])[.. "AMQP"u8, 0, 0, 9, 1], ct);
        await ReadFrameAsync(stream, ct); // start
        byte[] startOk =
        [
            .. U16(10),
            .. U16(11),
            .. U32(0),
            .. ShortString("PLAIN"),
            .. U32((uint)response.Length),
            .. response,
            .. ShortString("en_US"),
        ];
        await stream.WriteAsync(Frame(1, 0, startOk), ct);
        await ReadFrameAsync(stream, ct); // tune
        byte[] tuneOk = [.. U16(10), .. U16(31), .. U16(256), .. U32(131072), .. U16(0)];
        byte[] open =
        [
            .. U16(10),
            .. U16(40),
            .. ShortString(broker.VirtualHost),
            .. ShortString(""),
            0,
        ];
        await stream.WriteAsync(Frame(1, 0, tuneOk), ct);
        await stream.WriteAsync(Frame(1, 0, open), ct);
        await ReadFrameAsync(stream, ct); // open-ok
        await stream.WriteAsync(Frame(1, 1, [.. U16(20), .. U16(10), .. ShortString("")]), ct);
        await ReadFrameAsync(stream, ct); // channel.open-ok
        byte[] close = [.. U16(10), .. U16(50), .. U16(200), .. ShortString(""), .. U32(0)];
        await stream.WriteAsync(
            PublishFrames(1, "", queue, mandatory: false, flags, properties, body),
            ct
        );
        await stream.WriteAsync(Frame(1, 0, close), ct);
        byte[] reply = await ReadFrameAsync(stream, ct);
        if (!reply.AsSpan(0, 4).SequenceEqual<byte>([0, 10, 0, 51]))
            throw new InvalidOperationException(
                "The broker did not accept the raw publish: " + Encoding.UTF8.GetString(reply)
            );
    }

    /// <summary>
    /// The method, header and body frames of one basic.publish, with the property flags and
    /// values as given.
    /// </summary>
    public static byte[] PublishFrames(
        ushort channel,
        string exchange,
        string routingKey,
        bool mandatory,
        ushort flags,
        byte[] properties,
        byte[] body
    )
    {
        byte[] publish =
        [
            .. U16(60),
            .. U16(40),
            .. U16(0),
            .. ShortString(exchange),
            .. ShortString(routingKey),
            (byte)(mandatory ? 1 : 0),
        ];
        byte[] header =
        [
            .. U16(60),
            .. U16(0),
            .. U32(0),
            .. U32((uint)body.Length),
            .. U16(flags),
            .. properties,
        ];
        return
        [
            .. Frame(1, channel, publish),
            .. Frame(2, channel, header),
            .. Frame(3, channel, body),
        ];
    }

    private static async Task<byte[]> ReadFrameAsync(Stream stream, CancellationToken ct)
    {
        byte[] header = new byte[7];
        await stream.ReadExactlyAsync(header, ct);
        byte[] payload = new byte[BinaryPrimitives.ReadInt32BigEndian(header.AsSpan(3)) + 1];
        await stream.ReadExactlyAsync(payload, ct);
        return payload[..^1];
    }

    private static byte[] Frame(byte type, ushort channel, byte[] payload) =>
        [type, .. U16(channel), .. U32((uint)payload.Length), .. payload, 0xCE];

    private static byte[] U16(ushort value) => [(byte)(value >> 8), (byte)value];

    private static byte[] U32(uint value) =>
        [(byte)(value >> 24), (byte)(value >> 16), (byte)(value >> 8), (byte)value];

    public static byte[] ShortString(string value) =>
        [(byte)Encoding.UTF8.GetByteCount(value), .. Encoding.UTF8.GetBytes(value)];
}
