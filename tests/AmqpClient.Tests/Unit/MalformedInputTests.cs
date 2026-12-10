using System.Buffers;
using System.Net;
using System.Net.Sockets;
using CloudAMQP.Amqp.Protocol;
using Xunit;

namespace CloudAMQP.Amqp.Tests.Unit;

public class MalformedInputTests
{
    [Fact]
    public void Decimal_scale_over_28_is_a_format_error()
    {
        byte[] content = [1, (byte)'d', (byte)'D', 29, 0, 0, 0, 1];
        Assert.Throws<FormatException>(() => FieldTable.Read(content));
    }

    [Theory]
    [InlineData("abc")]
    [InlineData("-1")]
    [InlineData("0")]
    public void Invalid_connect_timeout_is_an_argument_error(string value) =>
        Assert.Throws<ArgumentException>(() =>
            ConnectionOptions.Parse($"amqp://localhost/?connect_timeout={value}")
        );

    [Fact]
    public void Redact_hides_a_password_that_contains_an_at_sign()
    {
        string redacted = ConnectionOptions.Redact("amqp://user:p@ss@host/");
        Assert.DoesNotContain(
            "ss",
            redacted.Replace("host", "", StringComparison.Ordinal),
            StringComparison.Ordinal
        );
        Assert.EndsWith("@host/", redacted, StringComparison.Ordinal);
    }

    [Fact]
    public async Task Gzip_decode_of_a_tiny_body_with_a_small_limit_works()
    {
        var gzip = new GzipTransform { MaxDecompressedBytes = 1024 };
        var props = new MessageProperties { ContentEncoding = "gzip" };
        var context = new MessageContext(props, "", "q");
        var encoded = await gzip.EncodeAsync(
            "hello"u8.ToArray(),
            context,
            TestContext.Current.CancellationToken
        );
        var decoded = await gzip.DecodeAsync(
            encoded,
            context,
            TestContext.Current.CancellationToken
        );
        Assert.Equal("hello"u8.ToArray(), decoded.ToArray());
    }

    [Fact]
    public async Task Handshake_rejects_an_oversized_frame_instead_of_buffering_it()
    {
        var ct = TestContext.Current.CancellationToken;
        using var listener = new TcpListener(IPAddress.Loopback, 0);
        listener.Start();
        int port = ((IPEndPoint)listener.LocalEndpoint).Port;
        Task server = Task.Run(
            async () =>
            {
                using TcpClient client = await listener.AcceptTcpClientAsync(ct);
                NetworkStream stream = client.GetStream();
                await stream.ReadExactlyAsync(new byte[8], ct);
                await stream.WriteAsync(new byte[] { 1, 0, 0, 0x7F, 0xFF, 0xFF, 0xF0, 0, 0 }, ct);
                await Task.Delay(TimeSpan.FromSeconds(5), ct);
            },
            ct
        );
        var options = ConnectionOptions.Parse($"amqp://127.0.0.1:{port}/") with
        {
            ConnectTimeout = TimeSpan.FromSeconds(10),
        };
        await Assert
            .ThrowsAsync<AmqpProtocolException>(() => AmqpConnection.ConnectAsync(options, ct))
            .WaitAsync(TimeSpan.FromSeconds(5), ct);
    }

    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public async Task Peer_closing_after_the_protocol_header_fails_with_ConnectionClosedException(
        bool reset
    )
    {
        var ct = TestContext.Current.CancellationToken;
        (int port, Task peer) = DroppingPeer(reset, stream =>
            stream.ReadExactlyAsync(new byte[8], ct).AsTask()
        );

        var e = await Assert.ThrowsAsync<ConnectionClosedException>(() =>
            AmqpConnection.ConnectAsync($"amqp://127.0.0.1:{port}/", ct)
        );

        Assert.Contains($"expected {Method.Name(Method.ConnectionStart)}", e.Message);
        Assert.Equal(reset, e.InnerException?.InnerException is SocketException);
        Assert.Contains(e.InnerException!.Message.TrimEnd('.'), e.Message);
        await peer;
    }

    [Theory]
    [InlineData(new byte[] { 0, 0, 9, 1 })]
    [InlineData(new byte[] { 0, 1, 0, 0 })]
    public async Task A_protocol_header_from_the_peer_fails_the_connect_with_its_version(
        byte[] version
    )
    {
        var ct = TestContext.Current.CancellationToken;
        (int port, Task peer) = DroppingPeer(reset: false, async stream =>
        {
            await stream.ReadExactlyAsync(new byte[8], ct);
            await stream.WriteAsync((byte[])[.. "AMQP"u8, .. version], ct);
        });

        var e = await Assert.ThrowsAsync<AmqpProtocolException>(() =>
            AmqpConnection.ConnectAsync($"amqp://127.0.0.1:{port}/", ct)
        );

        Assert.Contains($"protocol header AMQP {string.Join(' ', version)}", e.Message);
        await peer;
    }

    [Fact]
    public async Task Reset_while_the_client_writes_start_ok_fails_with_ConnectionClosedException()
    {
        var ct = TestContext.Current.CancellationToken;
        var start = new ArrayBufferWriter<byte>();
        var w = new WireWriter(FrameWriter.BeginMethod(start, 0, Method.ConnectionStart, 24));
        w.WriteUInt8(0);
        w.WriteUInt8(9);
        w.WriteTable(new Dictionary<string, object?>());
        w.WriteLongString("PLAIN");
        w.WriteLongString("en_US");
        FrameWriter.Finish(start, 24);
        (int port, Task peer) = DroppingPeer(reset: true, async stream =>
        {
            await stream.ReadExactlyAsync(new byte[8], ct);
            await stream.WriteAsync(start.WrittenMemory, ct);
            await stream.ReadExactlyAsync(new byte[1], ct);
        });
        // A start-ok larger than the socket buffers: the client is still writing when the RST comes
        ConnectionOptions options = ConnectionOptions.Parse($"amqp://127.0.0.1:{port}/") with
        {
            Password = new string('x', 8 * 1024 * 1024),
        };

        var e = await Assert.ThrowsAsync<ConnectionClosedException>(() =>
            AmqpConnection.ConnectAsync(options, ct)
        );

        Assert.Contains($"expected {Method.Name(Method.ConnectionTune)}", e.Message);
        Assert.IsType<SocketException>(e.InnerException?.InnerException);
        await peer;
    }

    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public async Task Peer_closing_in_the_TLS_handshake_fails_with_ConnectionClosedException(
        bool reset
    )
    {
        var ct = TestContext.Current.CancellationToken;
        (int port, Task peer) = DroppingPeer(reset, async stream =>
        {
            byte[] recordHeader = new byte[5];
            await stream.ReadExactlyAsync(recordHeader, ct);
            await stream.ReadExactlyAsync(new byte[recordHeader[3] << 8 | recordHeader[4]], ct);
        });

        var e = await Assert.ThrowsAsync<ConnectionClosedException>(() =>
            AmqpConnection.ConnectAsync($"amqps://127.0.0.1:{port}/", ct)
        );

        Assert.Contains("TLS handshake", e.Message);
        Assert.Equal(reset, e.InnerException?.InnerException is SocketException);
        await peer;
    }

    /// <summary>
    /// A peer that accepts 1 connection, runs <paramref name="serve"/> and closes the socket: with
    /// an RST and no FIN if <paramref name="reset"/> is true, else with a FIN.
    /// </summary>
    private static (int Port, Task Served) DroppingPeer(bool reset, Func<NetworkStream, Task> serve)
    {
        var ct = TestContext.Current.CancellationToken;
        var listener = new TcpListener(IPAddress.Loopback, 0);
        // A small receive buffer, so that a large write from the client blocks
        listener.Server.ReceiveBufferSize = 4096;
        listener.Start();
        Task served = Task.Run(
            async () =>
            {
                using (listener)
                using (TcpClient client = await listener.AcceptTcpClientAsync(ct))
                {
                    await serve(client.GetStream());
                    if (reset)
                        client.Client.Close(0);
                }
            },
            ct
        );
        return (((IPEndPoint)listener.LocalEndpoint).Port, served);
    }

    [Fact]
    public void An_array_element_that_ends_after_the_array_is_an_error()
    {
        // A 2-byte array that holds an 'I' value, which needs 5 bytes
        byte[] content = [1, (byte)'a', (byte)'A', 0, 0, 0, 2, (byte)'I', 0, 0, 0, 7];
        Assert.ThrowsAny<ArgumentException>(() => FieldTable.Read(content));
    }
}
