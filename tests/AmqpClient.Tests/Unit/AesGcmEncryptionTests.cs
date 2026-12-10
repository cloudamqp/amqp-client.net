using System.Security.Cryptography;
using System.Text;
using CloudAMQP.Amqp.Tests.Support;
using Xunit;

namespace CloudAMQP.Amqp.Tests.Unit;

public class AesGcmEncryptionTests
{
    private static readonly byte[] KeyA = RandomNumberGenerator.GetBytes(32);
    private static readonly byte[] KeyB = RandomNumberGenerator.GetBytes(32);
    private static readonly byte[] Plaintext = "attack at dawn, bring snacks"u8.ToArray();

    private static CancellationToken Ct => TestContext.Current.CancellationToken;

    private static MessageContext Context(MessageProperties p) => new(p, "ex", "rk");

    private static MessageProperties OverTheWire(MessageProperties p) =>
        MessagePropertiesTests.Decode(MessagePropertiesTests.Encode(p));

    private static async Task<(
        ReadOnlyMemory<byte> Body,
        MessageProperties Properties
    )> EncryptAsync(AesGcmEncryption aes, MessageProperties? p = null)
    {
        p ??= new MessageProperties { ContentType = "text/plain", MessageId = "m1" };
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
        var p = new MessageProperties();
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
        var p = new MessageProperties { Headers = original };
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
    [InlineData(nameof(MessageProperties.ContentType))]
    [InlineData(nameof(MessageProperties.ContentEncoding))]
    [InlineData(nameof(MessageProperties.MessageId))]
    [InlineData(nameof(MessageProperties.CorrelationId))]
    [InlineData(AesGcmEncryption.KeyIdHeader)]
    public async Task Changing_authenticated_metadata_fails_decryption(string field)
    {
        var ring = new StaticKeyRing("k1", KeyA).Add("k2", KeyA);
        var aes = new AesGcmEncryption(ring);
        var (body, p) = await EncryptAsync(aes);
        switch (field)
        {
            case nameof(MessageProperties.ContentType):
                p.ContentType = "application/json";
                break;
            case nameof(MessageProperties.ContentEncoding):
                p.ContentEncoding = "gzip";
                break;
            case nameof(MessageProperties.MessageId):
                p.MessageId = "m2";
                break;
            case nameof(MessageProperties.CorrelationId):
                p.CorrelationId = "call-2";
                break;
            default:
                p.Headers![AesGcmEncryption.KeyIdHeader] = "k2";
                break;
        }
        await Assert.ThrowsAsync<MessageDecodeException>(() =>
            aes.DecodeAsync(body, Context(p), Ct).AsTask()
        );
    }

    [Theory]
    [InlineData(nameof(MessageProperties.ReplyTo))]
    [InlineData(nameof(MessageProperties.Timestamp))]
    [InlineData(nameof(MessageProperties.Expiration))]
    [InlineData(nameof(MessageProperties.Type))]
    [InlineData(nameof(MessageProperties.AppId))]
    [InlineData(nameof(MessageProperties.UserId))]
    [InlineData(nameof(MessageProperties.Priority))]
    [InlineData("x-tenant")]
    public async Task Changing_metadata_that_is_not_authenticated_still_decrypts(string field)
    {
        var aes = new AesGcmEncryption("k1", KeyA);
        var (body, p) = await EncryptAsync(
            aes,
            new MessageProperties
            {
                ContentType = "text/plain",
                MessageId = "m1",
                CorrelationId = "call-1",
                ReplyTo = "amq.rabbitmq.reply-to",
                Timestamp = DateTimeOffset.FromUnixTimeSeconds(1_700_000_000),
                Expiration = "60000",
                Type = "invoice.paid",
                AppId = "billing",
                UserId = "alice",
                Priority = 1,
                Headers = new Dictionary<string, object?> { ["x-tenant"] = "alice" },
            }
        );
        switch (field)
        {
            case nameof(MessageProperties.ReplyTo):
                p.ReplyTo = "amq.rabbitmq.reply-to.g1h2AA5yZXBseUAx";
                break;
            case nameof(MessageProperties.Timestamp):
                p.Timestamp = DateTimeOffset.FromUnixTimeSeconds(1_900_000_000);
                break;
            case nameof(MessageProperties.Expiration):
                p.Expiration = null;
                break;
            case nameof(MessageProperties.Type):
                p.Type = "invoice.cancelled";
                break;
            case nameof(MessageProperties.AppId):
                p.AppId = "other";
                break;
            case nameof(MessageProperties.UserId):
                p.UserId = "mallory";
                break;
            case nameof(MessageProperties.Priority):
                p.Priority = 9;
                break;
            default:
                p.Headers![field] = "mallory";
                break;
        }
        Assert.Equal(Plaintext, (await aes.DecodeAsync(body, Context(p), Ct)).ToArray());
    }

    [Theory]
    [InlineData(RpcRole.None, RpcRole.Request)]
    [InlineData(RpcRole.None, RpcRole.Reply)]
    [InlineData(RpcRole.Request, RpcRole.None)]
    [InlineData(RpcRole.Request, RpcRole.Reply)]
    [InlineData(RpcRole.Reply, RpcRole.None)]
    [InlineData(RpcRole.Reply, RpcRole.Request)]
    public async Task A_message_decrypts_only_in_the_rpc_role_it_was_encrypted_in(
        RpcRole encrypted,
        RpcRole decrypted
    )
    {
        var aes = new AesGcmEncryption("k1", KeyA);
        var p = new MessageProperties { ContentType = "text/plain", CorrelationId = "call-1" };
        ReadOnlyMemory<byte> body = await aes.EncodeAsync(
            Plaintext,
            Context(p) with
            {
                RpcRole = encrypted,
            },
            Ct
        );
        p = OverTheWire(p);

        Assert.Equal(
            Plaintext,
            (await aes.DecodeAsync(body, Context(p) with { RpcRole = encrypted }, Ct)).ToArray()
        );
        await Assert.ThrowsAsync<MessageDecodeException>(() =>
            aes.DecodeAsync(body, Context(p) with { RpcRole = decrypted }, Ct).AsTask()
        );
    }

    [Theory]
    [InlineData(RpcRole.Request, "refund")]
    [InlineData(RpcRole.Request, null)]
    [InlineData(RpcRole.Reply, "refund")]
    [InlineData(RpcRole.Reply, null)]
    public async Task A_message_decrypts_only_for_the_rpc_queue_it_was_encrypted_for(
        RpcRole role,
        string? decrypted
    )
    {
        var aes = new AesGcmEncryption("k1", KeyA);
        var p = new MessageProperties { ContentType = "text/plain", CorrelationId = "call-1" };
        MessageContext approve = Context(p) with { RpcRole = role, RpcQueue = "approve" };
        ReadOnlyMemory<byte> body = await aes.EncodeAsync(Plaintext, approve, Ct);
        p = OverTheWire(p);

        Assert.Equal(
            Plaintext,
            (await aes.DecodeAsync(body, approve with { Properties = p }, Ct)).ToArray()
        );
        await Assert.ThrowsAsync<MessageDecodeException>(() =>
            aes.DecodeAsync(body, approve with { Properties = p, RpcQueue = decrypted }, Ct)
                .AsTask()
        );
    }

    [Fact]
    public void The_associated_data_is_each_field_with_its_utf8_length_in_a_fixed_order()
    {
        var p = new MessageProperties
        {
            ContentType = "text/plain",
            ContentEncoding = "gzip",
            MessageId = "m-\u00e4",
            CorrelationId = "c-1",
            ReplyTo = "not authenticated",
            Headers = new Dictionary<string, object?>
            {
                [AesGcmEncryption.AlgorithmHeader] = AesGcmEncryption.Algorithm,
                [AesGcmEncryption.KeyIdHeader] = "k1",
                ["x-other"] = "not authenticated",
            },
        };
        (int Length, string Text)[] fields =
        [
            (11, "aes-256-gcm"),
            (2, "k1"),
            (10, "text/plain"),
            (4, "gzip"),
            (4, "m-\u00e4"),
            (3, "c-1"),
            (5, "reply"),
            (7, "approve"),
        ];
        Assert.Equal(
            Expected(fields),
            AesGcmEncryption.AssociatedData(
                Context(p) with
                {
                    RpcRole = RpcRole.Reply,
                    RpcQueue = "approve",
                }
            )
        );

        var empty = new MessageProperties { Headers = p.Headers };
        fields = [(11, "aes-256-gcm"), (2, "k1"), .. Enumerable.Repeat((0, ""), 6)];
        Assert.Equal(Expected(fields), AesGcmEncryption.AssociatedData(Context(empty)));
        fields[^2] = (7, "request");
        fields[^1] = (6, "refund");
        Assert.Equal(
            Expected(fields),
            AesGcmEncryption.AssociatedData(
                Context(empty) with
                {
                    RpcRole = RpcRole.Request,
                    RpcQueue = "refund",
                }
            )
        );

        static byte[] Expected((int Length, string Text)[] fields) =>
            [
                .. fields.SelectMany(f =>
                    (byte[])[0, 0, 0, (byte)f.Length, .. Encoding.UTF8.GetBytes(f.Text)]
                ),
            ];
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
            new MessageProperties { ContentType = "a", ContentEncoding = "b\nc" }
        );
        Assert.Equal(Plaintext, (await aes.DecodeAsync(body, Context(p), Ct)).ToArray());
    }

    [Fact]
    public async Task Moving_text_between_authenticated_properties_fails_decryption()
    {
        var aes = new AesGcmEncryption("k1", KeyA);
        var (body, p) = await EncryptAsync(
            aes,
            new MessageProperties { ContentType = "a", ContentEncoding = "b\nc" }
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
            aes.DecodeAsync(Plaintext, Context(new MessageProperties()), Ct).AsTask()
        );
        var otherHeaders = new MessageProperties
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
            (await aes.DecodeAsync(Plaintext, Context(new MessageProperties()), Ct)).ToArray()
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
        var p = new MessageProperties();

        ReadOnlyMemory<byte> encoded = await codecs.EncodeAsync(body, Context(p), Ct);
        Assert.True(encoded.Length < 1000);
        Assert.Equal("gzip", p.ContentEncoding);
        Assert.False(encoded.Span[..2].SequenceEqual(new byte[] { 0x1F, 0x8B }));

        Message message = MessageCodecsTests.Delivered(OverTheWire(p), encoded);
        await codecs.DecodeAsync(message, RpcRole.None, null, Ct);
        Assert.Equal(body, message.Body.ToArray());
    }

    [Fact]
    public async Task Encrypt_then_gzip_pipeline_is_refused_on_encode()
    {
        var codecs = new MessageCodecs()
            .AddTransform(new AesGcmEncryption("k1", KeyA))
            .AddTransform(new GzipTransform { CompressAll = true });

        var error = await Assert.ThrowsAsync<InvalidOperationException>(() =>
            codecs.EncodeAsync(Plaintext, Context(new MessageProperties()), Ct).AsTask()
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
            codecs.EncodeAsync(Plaintext, Context(new MessageProperties()), Ct).AsTask()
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
            .AddTransform(new PropertiesChangingTransform(p => p.Headers!.Remove(header)));

        await Assert.ThrowsAsync<InvalidOperationException>(() =>
            codecs.EncodeAsync(Plaintext, Context(new MessageProperties()), Ct).AsTask()
        );
    }

    [Fact]
    public async Task A_transform_that_changes_the_correlation_id_is_refused_on_encode()
    {
        var codecs = new MessageCodecs()
            .AddTransform(new AesGcmEncryption("k1", KeyA))
            .AddTransform(new PropertiesChangingTransform(p => p.CorrelationId = "call-2"));
        var p = new MessageProperties { CorrelationId = "call-1" };

        var error = await Assert.ThrowsAsync<InvalidOperationException>(() =>
            codecs
                .EncodeAsync(Plaintext, Context(p) with { RpcRole = RpcRole.Request }, Ct)
                .AsTask()
        );
        Assert.Contains("correlation ID", error.Message, StringComparison.Ordinal);
    }

    [Fact]
    public async Task The_codecs_encrypt_and_decrypt_in_the_rpc_role_and_queue_they_are_given()
    {
        var codecs = new MessageCodecs()
            .AddTransform(new AesGcmEncryption("k1", KeyA))
            .AddTransform(new PropertiesChangingTransform(p => p.Type = "not authenticated"));
        var p = new MessageProperties { CorrelationId = "call-1" };

        ReadOnlyMemory<byte> encoded = await codecs.EncodeAsync(
            Plaintext,
            Context(p) with
            {
                RpcRole = RpcRole.Request,
                RpcQueue = "approve",
            },
            Ct
        );

        await Assert.ThrowsAsync<MessageDecodeException>(() =>
            codecs
                .DecodeAsync(
                    MessageCodecsTests.Delivered(OverTheWire(p), encoded),
                    RpcRole.None,
                    null,
                    Ct
                )
                .AsTask()
        );
        await Assert.ThrowsAsync<MessageDecodeException>(() =>
            codecs
                .DecodeAsync(
                    MessageCodecsTests.Delivered(OverTheWire(p), encoded),
                    RpcRole.Request,
                    "refund",
                    Ct
                )
                .AsTask()
        );
        Message message = MessageCodecsTests.Delivered(OverTheWire(p), encoded);
        await codecs.DecodeAsync(message, RpcRole.Request, "approve", Ct);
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

    [Theory]
    [InlineData(0)]
    [InlineData(16)]
    [InlineData(20)]
    [InlineData(24)]
    [InlineData(33)]
    public async Task A_key_from_a_custom_provider_that_is_not_32_bytes_is_refused_on_encode(
        int length
    )
    {
        var aes = new AesGcmEncryption(new OneKeyProvider(new byte[length]));
        var p = new MessageProperties();

        var error = await Assert.ThrowsAsync<InvalidOperationException>(() =>
            aes.EncodeAsync(Plaintext, Context(p), Ct).AsTask()
        );
        Assert.Contains("'kms-1'", error.Message, StringComparison.Ordinal);
        Assert.Contains($"{length} bytes", error.Message, StringComparison.Ordinal);
        Assert.Null(p.Headers);
    }

    [Theory]
    [InlineData(0)]
    [InlineData(16)]
    [InlineData(24)]
    [InlineData(33)]
    public async Task A_key_from_a_custom_provider_that_is_not_32_bytes_fails_decryption(int length)
    {
        var (body, p) = await EncryptAsync(new AesGcmEncryption("kms-1", KeyA));
        var aes = new AesGcmEncryption(new OneKeyProvider(new byte[length]));

        var error = await Assert.ThrowsAsync<MessageDecodeException>(() =>
            aes.DecodeAsync(body, Context(p), Ct).AsTask()
        );
        Assert.Contains("'kms-1'", error.Message, StringComparison.Ordinal);
        Assert.Contains($"{length} bytes", error.Message, StringComparison.Ordinal);
    }

    private sealed class OneKeyProvider(byte[] key) : IEncryptionKeyProvider
    {
        public string CurrentKeyId => "kms-1";

        public ValueTask<ReadOnlyMemory<byte>> GetKeyAsync(
            string keyId,
            CancellationToken cancellationToken
        ) => ValueTask.FromResult<ReadOnlyMemory<byte>>(key);
    }
}
