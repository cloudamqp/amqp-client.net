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
        var props = new Properties { ContentEncoding = "gzip" };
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

    [Fact]
    public void An_array_element_that_ends_after_the_array_is_an_error()
    {
        // A 2-byte array that holds an 'I' value, which needs 5 bytes
        byte[] content = [1, (byte)'a', (byte)'A', 0, 0, 0, 2, (byte)'I', 0, 0, 0, 7];
        Assert.ThrowsAny<ArgumentException>(() => FieldTable.Read(content));
    }
}
