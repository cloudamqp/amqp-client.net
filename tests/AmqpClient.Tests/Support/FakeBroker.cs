using System.Buffers.Binary;
using System.Net;
using System.Net.Sockets;
using CloudAMQP.Amqp.Protocol;

namespace CloudAMQP.Amqp.Tests.Support;

/// <summary>
/// A hand-written broker for 1 connection. It does the handshake; after that it sends only what
/// the test tells it to, and the test reads what the client sends.
/// </summary>
internal sealed class FakeBroker : IAsyncDisposable
{
    private static readonly TimeSpan Timeout = TimeSpan.FromSeconds(10);
    private readonly TcpListener _listener = new(IPAddress.Loopback, 0);
    private TcpClient? _peer;
    private AmqpConnection? _connection;

    public FakeBroker() => _listener.Start();

    private static byte[] U16(int value) => [(byte)(value >> 8), (byte)value];

    private static byte[] U32(uint value) =>
        [(byte)(value >> 24), (byte)(value >> 16), (byte)(value >> 8), (byte)value];

    public static byte[] MethodFrame(ushort channel, uint method, byte[] args)
    {
        byte[] payload = [.. U32(method), .. args];
        return [1, .. U16(channel), .. U32((uint)payload.Length), .. payload, 0xCE];
    }

    public async Task<AmqpConnection> ConnectAsync(CancellationToken ct)
    {
        Task handshake = HandshakeAsync(ct);
        _connection = await AmqpConnection.ConnectAsync(
            $"amqp://127.0.0.1:{((IPEndPoint)_listener.LocalEndpoint).Port}/",
            ct
        );
        await handshake;
        return _connection;
    }

    private async Task HandshakeAsync(CancellationToken ct)
    {
        _peer = await _listener.AcceptTcpClientAsync(ct);
        await _peer.GetStream().ReadExactlyAsync(new byte[8], ct);
        byte[] plain = [.. U32(5), .. "PLAIN"u8];
        byte[] locale = [.. U32(5), .. "en_US"u8];
        await SendAsync(0, Method.ConnectionStart, [0, 9, .. U32(0), .. plain, .. locale], ct);
        await SkipFrameAsync(ct); // start-ok
        await SendAsync(0, Method.ConnectionTune, [.. U16(2047), .. U32(131_072), .. U16(0)], ct);
        await SkipFrameAsync(ct); // tune-ok
        await SkipFrameAsync(ct); // open
        await SendAsync(0, Method.ConnectionOpenOk, [0], ct);
    }

    /// <summary>Reads 1 frame from the client and drops it.</summary>
    public async Task SkipFrameAsync(CancellationToken ct)
    {
        NetworkStream stream = _peer!.GetStream();
        byte[] header = new byte[7];
        await stream.ReadExactlyAsync(header, ct);
        await stream.ReadExactlyAsync(
            new byte[BinaryPrimitives.ReadInt32BigEndian(header.AsSpan(3)) + 1],
            ct
        );
    }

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

    private async Task SendAsync(ushort channel, uint method, byte[] args, CancellationToken ct) =>
        await _peer!.GetStream().WriteAsync(MethodFrame(channel, method, args), ct);

    /// <summary>Sends connection.close with 320 CONNECTION_FORCED.</summary>
    public Task SendCloseAsync(CancellationToken ct) =>
        SendAsync(0, Method.ConnectionClose, [.. U16(320), 6, .. "FORCED"u8, 0, 0, 0, 0], ct);

    public async ValueTask DisposeAsync()
    {
        _peer?.Dispose();
        _listener.Dispose();
        if (_connection is not null)
            await _connection.DisposeAsync().AsTask().WaitAsync(Timeout);
    }
}
