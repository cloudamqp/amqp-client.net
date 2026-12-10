using System.IO.Compression;
using Xunit;

namespace CloudAMQP.Amqp.Tests.Unit;

public class GzipTransformTests
{
    private static CancellationToken Ct => TestContext.Current.CancellationToken;

    private static MessageContext Context(MessageProperties p) => new(p, "", "q");

    private static byte[] Compressible(int length) =>
        Enumerable.Range(0, length).Select(i => (byte)('a' + i % 7)).ToArray();

    [Fact]
    public async Task Gzip_content_encoding_round_trips()
    {
        var gzip = new GzipTransform();
        var p = new MessageProperties { ContentEncoding = "gzip" };
        byte[] body = Compressible(10_000);

        ReadOnlyMemory<byte> compressed = await gzip.EncodeAsync(body, Context(p), Ct);
        Assert.True(compressed.Length < body.Length / 10);
        Assert.Equal(new byte[] { 0x1F, 0x8B }, compressed[..2].ToArray());
        Assert.Equal(body, (await gzip.DecodeAsync(compressed, Context(p), Ct)).ToArray());
    }

    [Fact]
    public async Task Empty_body_round_trips()
    {
        var gzip = new GzipTransform { CompressAll = true };
        var p = new MessageProperties();
        ReadOnlyMemory<byte> compressed = await gzip.EncodeAsync(
            ReadOnlyMemory<byte>.Empty,
            Context(p),
            Ct
        );
        Assert.True((await gzip.DecodeAsync(compressed, Context(p), Ct)).IsEmpty);
    }

    [Fact]
    public async Task Without_gzip_encoding_the_body_is_untouched()
    {
        var gzip = new GzipTransform();
        byte[] body = Compressible(1000);
        var none = new MessageProperties();
        var other = new MessageProperties { ContentEncoding = "br" };

        Assert.Equal(body, (await gzip.EncodeAsync(body, Context(none), Ct)).ToArray());
        Assert.Null(none.ContentEncoding);
        Assert.Equal(body, (await gzip.EncodeAsync(body, Context(other), Ct)).ToArray());
        Assert.Equal(body, (await gzip.DecodeAsync(body, Context(none), Ct)).ToArray());
        Assert.Equal(body, (await gzip.DecodeAsync(body, Context(other), Ct)).ToArray());
    }

    [Fact]
    public async Task Compress_all_sets_gzip_encoding()
    {
        var gzip = new GzipTransform { CompressAll = true, Level = CompressionLevel.SmallestSize };
        var p = new MessageProperties();
        byte[] body = Compressible(5000);
        ReadOnlyMemory<byte> compressed = await gzip.EncodeAsync(body, Context(p), Ct);
        Assert.Equal("gzip", p.ContentEncoding);
        Assert.Equal(body, (await gzip.DecodeAsync(compressed, Context(p), Ct)).ToArray());
    }

    [Fact]
    public async Task Compress_all_keeps_another_content_encoding()
    {
        var gzip = new GzipTransform { CompressAll = true };
        var p = new MessageProperties { ContentEncoding = "identity" };
        byte[] body = Compressible(100);
        Assert.Equal(body, (await gzip.EncodeAsync(body, Context(p), Ct)).ToArray());
        Assert.Equal("identity", p.ContentEncoding);
    }

    [Fact]
    public async Task Body_larger_than_the_limit_throws_message_decode_exception()
    {
        var gzip = new GzipTransform { CompressAll = true, MaxDecompressedBytes = 100_000 };
        var p = new MessageProperties();
        ReadOnlyMemory<byte> bomb = await gzip.EncodeAsync(new byte[1_000_000], Context(p), Ct);
        Assert.True(bomb.Length < 10_000);
        var error = await Assert.ThrowsAsync<MessageDecodeException>(() =>
            gzip.DecodeAsync(bomb, Context(p), Ct).AsTask()
        );
        Assert.Contains("100000", error.Message, StringComparison.Ordinal);
    }

    [Fact]
    public async Task Body_of_exactly_the_limit_decompresses()
    {
        var gzip = new GzipTransform { CompressAll = true, MaxDecompressedBytes = 100_000 };
        var p = new MessageProperties();
        ReadOnlyMemory<byte> compressed = await gzip.EncodeAsync(new byte[100_000], Context(p), Ct);
        Assert.Equal(100_000, (await gzip.DecodeAsync(compressed, Context(p), Ct)).Length);
    }

    [Fact]
    public async Task Corrupt_gzip_through_codecs_becomes_message_decode_exception()
    {
        var codecs = new MessageCodecs().AddTransform(new GzipTransform());
        Message message = MessageCodecsTests.Delivered(
            new MessageProperties { ContentEncoding = "gzip" },
            new byte[] { 1, 2, 3, 4 }
        );
        await Assert.ThrowsAsync<MessageDecodeException>(() =>
            codecs.DecodeAsync(message, RpcRole.None, null, Ct).AsTask()
        );
    }
}
