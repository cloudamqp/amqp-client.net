using System.Security.Cryptography;
using Xunit;

namespace CloudAMQP.Amqp.Tests.Unit;

public class AesGcmEncryptionTests
{
    private static readonly byte[] KeyA = RandomNumberGenerator.GetBytes(32);
    private static readonly byte[] KeyB = RandomNumberGenerator.GetBytes(32);
    private static readonly byte[] Plaintext = "attack at dawn, bring snacks"u8.ToArray();

    private static CancellationToken Ct => TestContext.Current.CancellationToken;

    private static MessageContext Context(Properties p) => new(p, "ex", "rk");

    private static Properties OverTheWire(Properties p) =>
        PropertiesTests.Decode(PropertiesTests.Encode(p));

    private static async Task<(ReadOnlyMemory<byte> Body, Properties Properties)> EncryptAsync(
        AesGcmEncryption aes,
        Properties? p = null
    )
    {
        p ??= new Properties { ContentType = "text/plain", MessageId = "m1" };
        ReadOnlyMemory<byte> body = await aes.EncodeAsync(Plaintext, Context(p), Ct);
        return (body, OverTheWire(p));
    }

    [Fact]
    public async Task Encrypted_body_round_trips_after_crossing_the_wire()
    {
        var aes = new AesGcmEncryption("k1", KeyA);
        var (body, p) = await EncryptAsync(aes);
        Assert.Equal(12 + Plaintext.Length + 16, body.Length);
        Assert.Equal(Plaintext, (await aes.DecodeAsync(body, Context(p), Ct)).ToArray());
    }

    [Fact]
    public async Task Empty_body_round_trips()
    {
        var aes = new AesGcmEncryption("k1", KeyA);
        var p = new Properties();
        ReadOnlyMemory<byte> body = await aes.EncodeAsync(
            ReadOnlyMemory<byte>.Empty,
            Context(p),
            Ct
        );
        Assert.Equal(28, body.Length);
        Assert.True((await aes.DecodeAsync(body, Context(p), Ct)).IsEmpty);
    }

    [Fact]
    public async Task Encryption_sets_algorithm_and_key_id_headers()
    {
        var (_, p) = await EncryptAsync(new AesGcmEncryption("key-2024", KeyA));
        Assert.Equal("aes-256-gcm", p.Headers![AesGcmEncryption.AlgorithmHeader]);
        Assert.Equal("key-2024", p.Headers[AesGcmEncryption.KeyIdHeader]);
    }

    [Fact]
    public async Task Caller_headers_dictionary_is_not_mutated()
    {
        var original = new Dictionary<string, object?> { ["app"] = "x" };
        var p = new Properties { Headers = original };
        await new AesGcmEncryption("k1", KeyA).EncodeAsync(Plaintext, Context(p), Ct);

        Assert.Single(original);
        Assert.NotSame(original, p.Headers);
        Assert.Equal("x", p.Headers!["app"]);
        Assert.Equal(3, p.Headers.Count);
    }

    [Fact]
    public async Task Ciphertext_differs_from_plaintext_and_between_encryptions()
    {
        var aes = new AesGcmEncryption("k1", KeyA);
        var (first, _) = await EncryptAsync(aes);
        var (second, _) = await EncryptAsync(aes);
        Assert.False(first.Span.IndexOf(Plaintext.AsSpan(0, 8)) >= 0);
        Assert.False(first.Span.SequenceEqual(second.Span));
        Assert.False(first.Span[..12].SequenceEqual(second.Span[..12]));
    }

    [Theory]
    [InlineData(0)]
    [InlineData(12)]
    [InlineData(-1)]
    public async Task Flipping_any_byte_fails_decryption(int index)
    {
        var aes = new AesGcmEncryption("k1", KeyA);
        var (body, p) = await EncryptAsync(aes);
        byte[] tampered = body.ToArray();
        tampered[index < 0 ? tampered.Length + index : index] ^= 0x01;
        var error = await Assert.ThrowsAsync<MessageDecodeException>(() =>
            aes.DecodeAsync(tampered, Context(p), Ct).AsTask()
        );
        Assert.IsType<AuthenticationTagMismatchException>(error.InnerException);
    }

    [Fact]
    public async Task Truncated_body_fails()
    {
        var aes = new AesGcmEncryption("k1", KeyA);
        var (_, p) = await EncryptAsync(aes);
        await Assert.ThrowsAsync<MessageDecodeException>(() =>
            aes.DecodeAsync(new byte[27], Context(p), Ct).AsTask()
        );
    }

    [Fact]
    public async Task Wrong_key_with_the_same_id_fails()
    {
        var (body, p) = await EncryptAsync(new AesGcmEncryption("k1", KeyA));
        var other = new AesGcmEncryption("k1", KeyB);
        await Assert.ThrowsAsync<MessageDecodeException>(() =>
            other.DecodeAsync(body, Context(p), Ct).AsTask()
        );
    }

    [Fact]
    public async Task Unknown_key_id_fails()
    {
        var (body, p) = await EncryptAsync(new AesGcmEncryption("k1", KeyA));
        var other = new AesGcmEncryption("k2", KeyA);
        var error = await Assert.ThrowsAsync<MessageDecodeException>(() =>
            other.DecodeAsync(body, Context(p), Ct).AsTask()
        );
        Assert.Contains("k1", error.Message, StringComparison.Ordinal);
    }

    [Theory]
    [InlineData(nameof(Properties.ContentType))]
    [InlineData(nameof(Properties.ContentEncoding))]
    [InlineData(nameof(Properties.MessageId))]
    [InlineData(AesGcmEncryption.KeyIdHeader)]
    public async Task Changing_authenticated_metadata_fails_decryption(string field)
    {
        var ring = new StaticKeyRing("k1", KeyA).Add("k2", KeyA);
        var aes = new AesGcmEncryption(ring);
        var (body, p) = await EncryptAsync(aes);
        switch (field)
        {
            case nameof(Properties.ContentType):
                p.ContentType = "application/json";
                break;
            case nameof(Properties.ContentEncoding):
                p.ContentEncoding = "gzip";
                break;
            case nameof(Properties.MessageId):
                p.MessageId = "m2";
                break;
            default:
                p.Headers![AesGcmEncryption.KeyIdHeader] = "k2";
                break;
        }
        await Assert.ThrowsAsync<MessageDecodeException>(() =>
            aes.DecodeAsync(body, Context(p), Ct).AsTask()
        );
    }

    [Fact]
    public async Task A_missing_value_and_an_empty_value_are_the_same_value()
    {
        var aes = new AesGcmEncryption("k1", KeyA);
        var (body, p) = await EncryptAsync(aes);
        p.ContentEncoding = "";
        Assert.Equal(Plaintext, (await aes.DecodeAsync(body, Context(p), Ct)).ToArray());
    }

    [Fact]
    public async Task A_newline_in_an_authenticated_property_round_trips()
    {
        var aes = new AesGcmEncryption("k1", KeyA);
        var (body, p) = await EncryptAsync(
            aes,
            new Properties { ContentType = "a", ContentEncoding = "b\nc" }
        );
        Assert.Equal(Plaintext, (await aes.DecodeAsync(body, Context(p), Ct)).ToArray());
    }

    [Fact]
    public async Task Moving_text_between_authenticated_properties_fails_decryption()
    {
        var aes = new AesGcmEncryption("k1", KeyA);
        var (body, p) = await EncryptAsync(
            aes,
            new Properties { ContentType = "a", ContentEncoding = "b\nc" }
        );
        p.ContentType = "a\nb";
        p.ContentEncoding = "c";
        await Assert.ThrowsAsync<MessageDecodeException>(() =>
            aes.DecodeAsync(body, Context(p), Ct).AsTask()
        );
    }

    [Fact]
    public async Task Exchange_and_routing_key_are_not_authenticated()
    {
        var aes = new AesGcmEncryption("k1", KeyA);
        var (body, p) = await EncryptAsync(aes);
        var deadLettered = new MessageContext(p, "dlx", "other");
        Assert.Equal(Plaintext, (await aes.DecodeAsync(body, deadLettered, Ct)).ToArray());
    }

    [Fact]
    public async Task Plaintext_is_rejected_by_default()
    {
        var aes = new AesGcmEncryption("k1", KeyA);
        await Assert.ThrowsAsync<MessageDecodeException>(() =>
            aes.DecodeAsync(Plaintext, Context(new Properties()), Ct).AsTask()
        );
        var otherHeaders = new Properties
        {
            Headers = new Dictionary<string, object?> { ["x"] = 1 },
        };
        await Assert.ThrowsAsync<MessageDecodeException>(() =>
            aes.DecodeAsync(Plaintext, Context(otherHeaders), Ct).AsTask()
        );
    }

    [Fact]
    public async Task Plaintext_passes_through_when_encryption_is_optional()
    {
        var aes = new AesGcmEncryption("k1", KeyA) { RequireEncryption = false };
        Assert.Equal(
            Plaintext,
            (await aes.DecodeAsync(Plaintext, Context(new Properties()), Ct)).ToArray()
        );
        var (body, p) = await EncryptAsync(aes);
        Assert.Equal(Plaintext, (await aes.DecodeAsync(body, Context(p), Ct)).ToArray());
    }

    [Fact]
    public async Task Unsupported_algorithm_or_missing_key_id_fails()
    {
        var aes = new AesGcmEncryption("k1", KeyA) { RequireEncryption = false };
        var (body, p) = await EncryptAsync(aes);
        p.Headers![AesGcmEncryption.AlgorithmHeader] = "rot13";
        await Assert.ThrowsAsync<MessageDecodeException>(() =>
            aes.DecodeAsync(body, Context(p), Ct).AsTask()
        );
        p.Headers[AesGcmEncryption.AlgorithmHeader] = AesGcmEncryption.Algorithm;
        p.Headers.Remove(AesGcmEncryption.KeyIdHeader);
        await Assert.ThrowsAsync<MessageDecodeException>(() =>
            aes.DecodeAsync(body, Context(p), Ct).AsTask()
        );
    }

    [Fact]
    public async Task Old_messages_still_decrypt_after_key_rotation()
    {
        var ring = new StaticKeyRing("a", KeyA);
        var aes = new AesGcmEncryption(ring);
        var (oldBody, oldProps) = await EncryptAsync(aes);

        ring.Add("b", KeyB).CurrentKeyId = "b";
        var (newBody, newProps) = await EncryptAsync(aes);

        Assert.Equal("a", oldProps.Headers![AesGcmEncryption.KeyIdHeader]);
        Assert.Equal("b", newProps.Headers![AesGcmEncryption.KeyIdHeader]);
        Assert.Equal(Plaintext, (await aes.DecodeAsync(oldBody, Context(oldProps), Ct)).ToArray());
        Assert.Equal(Plaintext, (await aes.DecodeAsync(newBody, Context(newProps), Ct)).ToArray());
    }

    [Fact]
    public async Task Gzip_then_encrypt_pipeline_round_trips_through_codecs()
    {
        var codecs = new MessageCodecs()
            .AddTransform(new GzipTransform { CompressAll = true })
            .AddTransform(new AesGcmEncryption("k1", KeyA));
        byte[] body = Enumerable.Repeat((byte)'z', 50_000).ToArray();
        var p = new Properties();

        ReadOnlyMemory<byte> encoded = await codecs.EncodeAsync(body, Context(p), Ct);
        Assert.True(encoded.Length < 1000);
        Assert.Equal("gzip", p.ContentEncoding);
        Assert.False(encoded.Span[..2].SequenceEqual(new byte[] { 0x1F, 0x8B }));

        Message message = MessageCodecsTests.Delivered(OverTheWire(p), encoded);
        await codecs.DecodeAsync(message, Ct);
        Assert.Equal(body, message.Body.ToArray());
    }

    [Fact]
    public async Task Encrypt_then_gzip_pipeline_is_refused_on_encode()
    {
        var codecs = new MessageCodecs()
            .AddTransform(new AesGcmEncryption("k1", KeyA))
            .AddTransform(new GzipTransform { CompressAll = true });

        var error = await Assert.ThrowsAsync<InvalidOperationException>(() =>
            codecs.EncodeAsync(Plaintext, Context(new Properties()), Ct).AsTask()
        );
        Assert.Contains(nameof(GzipTransform), error.Message, StringComparison.Ordinal);
    }

    [Fact]
    public async Task Two_encryptions_with_different_key_ids_are_refused_on_encode()
    {
        var codecs = new MessageCodecs()
            .AddTransform(new AesGcmEncryption("k1", KeyA))
            .AddTransform(new AesGcmEncryption("k2", KeyB));

        await Assert.ThrowsAsync<InvalidOperationException>(() =>
            codecs.EncodeAsync(Plaintext, Context(new Properties()), Ct).AsTask()
        );
    }

    [Theory]
    [InlineData(AesGcmEncryption.AlgorithmHeader)]
    [InlineData(AesGcmEncryption.KeyIdHeader)]
    public async Task A_transform_that_removes_an_encryption_header_is_refused_on_encode(
        string header
    )
    {
        var codecs = new MessageCodecs()
            .AddTransform(new AesGcmEncryption("k1", KeyA))
            .AddTransform(new HeaderRemovingTransform(header));

        await Assert.ThrowsAsync<InvalidOperationException>(() =>
            codecs.EncodeAsync(Plaintext, Context(new Properties()), Ct).AsTask()
        );
    }

    [Theory]
    [InlineData(null)]
    [InlineData("gzip")]
    public async Task A_transform_after_encryption_that_keeps_the_properties_round_trips(
        string? contentEncoding
    )
    {
        var codecs = new MessageCodecs()
            .AddTransform(new AesGcmEncryption("k1", KeyA))
            .AddTransform(new GzipTransform());
        var p = new Properties { ContentEncoding = contentEncoding };

        ReadOnlyMemory<byte> encoded = await codecs.EncodeAsync(Plaintext, Context(p), Ct);
        Assert.Equal(contentEncoding, p.ContentEncoding);

        Message message = MessageCodecsTests.Delivered(OverTheWire(p), encoded);
        await codecs.DecodeAsync(message, Ct);
        Assert.Equal(Plaintext, message.Body.ToArray());
    }

    [Theory]
    [InlineData(0)]
    [InlineData(16)]
    [InlineData(31)]
    [InlineData(33)]
    public void Static_key_ring_rejects_keys_that_are_not_32_bytes(int length)
    {
        Assert.Throws<ArgumentException>(() => new StaticKeyRing("k", new byte[length]));
        var ring = new StaticKeyRing("k", KeyA);
        Assert.Throws<ArgumentException>(() => ring.Add("k2", new byte[length]));
    }

    [Fact]
    public void Static_key_ring_rejects_empty_key_id()
    {
        Assert.Throws<ArgumentException>(() => new StaticKeyRing("", KeyA));
    }

    [Fact]
    public async Task Static_key_ring_copies_the_key()
    {
        byte[] key = RandomNumberGenerator.GetBytes(32);
        var ring = new StaticKeyRing("k", key);
        byte[] copy = key.ToArray();
        key[0] ^= 0xFF;
        Assert.Equal(copy, (await ring.GetKeyAsync("k", Ct)).ToArray());
    }

    private sealed class HeaderRemovingTransform(string header) : IMessageTransform
    {
        public ValueTask<ReadOnlyMemory<byte>> EncodeAsync(
            ReadOnlyMemory<byte> body,
            MessageContext context,
            CancellationToken cancellationToken
        )
        {
            context.Properties.Headers!.Remove(header);
            return ValueTask.FromResult(body);
        }

        public ValueTask<ReadOnlyMemory<byte>> DecodeAsync(
            ReadOnlyMemory<byte> body,
            MessageContext context,
            CancellationToken cancellationToken
        ) => ValueTask.FromResult(body);
    }
}
