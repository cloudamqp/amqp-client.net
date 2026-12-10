using System.Buffers.Binary;
using System.Net;
using System.Net.Sockets;
using System.Text;
using CloudAMQP.Amqp.Protocol;

namespace CloudAMQP.Amqp.Tests.Support;

/// <summary>
/// A hand-written broker for 1 connection, to see exactly which frames the client sends. It does
/// the handshake; after that it sends only what the test tells it to.
/// </summary>
internal sealed class FakeBroker : IAsyncDisposable
{
    private readonly TcpListener _listener = new(IPAddress.Loopback, 0);
    private TcpClient? _peer;
    private AmqpConnection? _connection;

    public sealed record Frame(byte Type, ushort Channel, byte[] Payload)
    {
        public uint Method => Type == 1 ? BinaryPrimitives.ReadUInt32BigEndian(Payload) : 0;
    }

    public FakeBroker() => _listener.Start();

    /// <summary>
    /// Connects a client with <paramref name="options"/>. The broker offers
    /// <paramref name="frameMax"/> in its tune.
    /// </summary>
    public async Task<AmqpConnection> ConnectAsync(
        CancellationToken ct,
        ConnectionOptions? options = null,
        uint frameMax = 131_072
    )
    {
        Task handshake = HandshakeAsync(frameMax, ct);
        try
        {
            _connection = await AmqpConnection.ConnectAsync(
                (options ?? new ConnectionOptions()) with
                {
                    Host = "127.0.0.1",
                    Port = ((IPEndPoint)_listener.LocalEndpoint).Port,
                },
                ct
            );
        }
        catch
        {
            handshake.ObserveFault();
            throw;
        }
        await handshake;
        return _connection;
    }

    /// <summary>The URI to connect a client to, for <see cref="AcceptAsync"/>.</summary>
    public string Uri =>
        $"amqp://guest:guest@127.0.0.1:{((IPEndPoint)_listener.LocalEndpoint).Port}";

    /// <summary>
    /// Accepts the connection of a client that connects to <see cref="Uri"/>. Returns the user and
    /// password of its login.
    /// </summary>
    public Task<(string User, string Password)> AcceptAsync(CancellationToken ct) =>
        HandshakeAsync(131_072, ct);

    private async Task<(string User, string Password)> HandshakeAsync(
        uint frameMax,
        CancellationToken ct
    )
    {
        _peer = await _listener.AcceptTcpClientAsync(ct);
        await _peer.GetStream().ReadExactlyAsync(new byte[8], ct);
        byte[] plain = [.. U32(5), .. "PLAIN"u8];
        byte[] locale = [.. U32(5), .. "en_US"u8];
        await SendAsync(0, Method.ConnectionStart, [0, 9, .. U32(0), .. plain, .. locale], ct);
        Frame startOk = await ReadAsync(ct);
        await SendAsync(0, Method.ConnectionTune, [.. U16(2047), .. U32(frameMax), .. U16(0)], ct);
        await ReadAsync(ct); // tune-ok
        await ReadAsync(ct); // open
        await SendAsync(0, Method.ConnectionOpenOk, [0], ct);
        // Client properties, then the mechanism, then the response: "\0user\0password"
        int at = 8 + BinaryPrimitives.ReadInt32BigEndian(startOk.Payload.AsSpan(4));
        at += 1 + startOk.Payload[at];
        string[] login = Encoding
            .UTF8.GetString(
                startOk.Payload,
                at + 4,
                BinaryPrimitives.ReadInt32BigEndian(startOk.Payload.AsSpan(at))
            )
            .Split('\0');
        return (login[1], login[2]);
    }

    public async Task<AmqpChannel> OpenChannelAsync(CancellationToken ct)
    {
        Task<AmqpChannel> open = _connection!.OpenChannelAsync(ct);
        Frame request = await ReadAsync(ct);
        if (request.Method != Method.ChannelOpen)
            throw new InvalidOperationException(
                $"Expected channel.open, got {Method.Name(request.Method)}"
            );
        await SendAsync(request.Channel, Method.ChannelOpenOk, U32(0), ct);
        return await open;
    }

    public async Task<Frame> ReadAsync(CancellationToken ct)
    {
        NetworkStream stream = _peer!.GetStream();
        byte[] header = new byte[7];
        await stream.ReadExactlyAsync(header, ct);
        byte[] payload = new byte[BinaryPrimitives.ReadInt32BigEndian(header.AsSpan(3)) + 1];
        await stream.ReadExactlyAsync(payload, ct);
        return new Frame(
            header[0],
            BinaryPrimitives.ReadUInt16BigEndian(header.AsSpan(1)),
            payload[..^1]
        );
    }

    public async Task SendAsync(ushort channel, uint method, byte[] args, CancellationToken ct) =>
        await _peer!.GetStream().WriteAsync(MethodFrame(channel, method, args), ct);

    /// <summary>Sends connection.close with 320 CONNECTION_FORCED.</summary>
    public Task SendCloseAsync(CancellationToken ct) => SendFramesAsync(ForcedClose, ct);

    /// <summary>Everything the client sends until it closes the socket.</summary>
    public async Task<byte[]> ReadToEndAsync(CancellationToken ct)
    {
        using var received = new MemoryStream();
        try
        {
            await _peer!.GetStream().CopyToAsync(received, ct);
        }
        catch (IOException)
        {
            // The client reset the socket
        }
        return received.ToArray();
    }

    /// <summary>Writes frames that are already encoded, in 1 write.</summary>
    public async Task SendFramesAsync(byte[] frames, CancellationToken ct) =>
        await _peer!.GetStream().WriteAsync(frames, ct);

    /// <summary>Closes the socket without a close handshake.</summary>
    public void Drop() => _peer?.Dispose();

    public static byte[] MethodFrame(ushort channel, uint method, byte[] args)
    {
        byte[] payload = [.. U32(method), .. args];
        return EncodeFrame(FrameType.Method, channel, payload);
    }

    public static byte[] U16(int value) => [(byte)(value >> 8), (byte)value];

    public static byte[] U32(uint value) =>
        [(byte)(value >> 24), (byte)(value >> 16), (byte)(value >> 8), (byte)value];

    public static byte[] U64(ulong value) => [.. U32((uint)(value >> 32)), .. U32((uint)value)];

    public static byte[] ShortString(string text) =>
        [(byte)Encoding.UTF8.GetByteCount(text), .. Encoding.UTF8.GetBytes(text)];

    public static byte[] EncodeFrame(byte type, ushort channel, byte[] payload) =>
        [type, .. U16(channel), .. U32((uint)payload.Length), .. payload, FrameType.End];

    /// <summary>connection.close with 320 CONNECTION_FORCED.</summary>
    public static byte[] ForcedClose =>
        MethodFrame(0, Method.ConnectionClose, [.. U16(320), .. ShortString("FORCED"), 0, 0, 0, 0]);

    public async ValueTask DisposeAsync()
    {
        _peer?.Dispose();
        _listener.Dispose();
        if (_connection is not null)
            await _connection.DisposeAsync().AsTask().WaitAsync(TimeSpan.FromSeconds(10));
    }
}
