using System.Buffers;
using System.Security.Cryptography;
using System.Text;
using System.Text.Json;
using System.Text.Json.Serialization;
using Xunit;

namespace CloudAMQP.Amqp.Tests.Unit;

public class MessageCodecsTests
{
    public sealed record Order(string Name, int Count);

    internal static Message Delivered(MessageProperties properties, ReadOnlyMemory<byte> body) =>
        new(null!, 7, false, "ex", "rk", properties, body);

    [Fact]
    public void String_body_is_utf8_and_defaults_to_text_plain()
    {
        var p = new MessageProperties();
        ReadOnlyMemory<byte> body = new MessageCodecs().Serialize("hé", p);
        Assert.Equal("68C3A9", Convert.ToHexString(body.Span));
        Assert.Equal("text/plain", p.ContentType);
    }

    [Fact]
    public void Raw_bytes_pass_through_without_a_content_type()
    {
        var codecs = new MessageCodecs();
        byte[] bytes = [1, 2, 3];
        var p = new MessageProperties();
        Assert.Equal(bytes, codecs.Serialize(bytes, p).ToArray());
        Assert.Equal(bytes, codecs.Serialize(new ReadOnlyMemory<byte>(bytes), p).ToArray());
        Assert.Equal(bytes, codecs.Serialize(new Memory<byte>(bytes), p).ToArray());
        Assert.Null(p.ContentType);
        Assert.True(codecs.Serialize<object?>(null, p).IsEmpty);
    }

    [Fact]
    public void Object_body_is_camel_case_json_with_json_content_type()
    {
        var p = new MessageProperties();
        ReadOnlyMemory<byte> body = new MessageCodecs().Serialize(new Order("apple", 3), p);
        Assert.Equal("""{"name":"apple","count":3}""", Encoding.UTF8.GetString(body.Span));
        Assert.Equal("application/json", p.ContentType);
    }

    [Fact]
    public void Content_type_already_set_is_kept()
    {
        var codecs = new MessageCodecs();
        var text = new MessageProperties { ContentType = "text/x-custom" };
        codecs.Serialize("x", text);
        Assert.Equal("text/x-custom", text.ContentType);
        var json = new MessageProperties { ContentType = "application/vnd.order+json" };
        ReadOnlyMemory<byte> body = codecs.Serialize(new Order("a", 1), json);
        Assert.Equal("application/vnd.order+json", json.ContentType);
        Assert.Equal("""{"name":"a","count":1}""", Encoding.UTF8.GetString(body.Span));
    }

    [Fact]
    public void Object_with_unknown_content_type_cannot_be_serialized()
    {
        var p = new MessageProperties { ContentType = "application/x-protobuf" };
        Assert.Throws<NotSupportedException>(() =>
            new MessageCodecs().Serialize(new Order("a", 1), p)
        );
    }

    [Fact]
    public void Default_content_type_can_be_changed()
    {
        var codecs = new MessageCodecs { DefaultContentType = "text/plain" };
        var p = new MessageProperties();
        ReadOnlyMemory<byte> body = codecs.Serialize(42, p);
        Assert.Equal("42", Encoding.UTF8.GetString(body.Span));
        Assert.Equal("text/plain", p.ContentType);
    }

    [Theory]
    [InlineData("application/json")]
    [InlineData("APPLICATION/JSON")]
    [InlineData("application/json; charset=utf-8")]
    [InlineData("application/vnd.api+json")]
    [InlineData("application/cloudevents+json; charset=utf-8")]
    [InlineData(null)]
    public void Json_content_types_deserialize(string? contentType)
    {
        Message message = Delivered(
            new MessageProperties { ContentType = contentType },
            """{"name":"pear","count":2}"""u8.ToArray()
        );
        Assert.Equal(new Order("pear", 2), new MessageCodecs().Deserialize<Order>(message));
    }

    [Fact]
    public void Text_plain_deserializes_as_string_and_object()
    {
        Message message = Delivered(
            new MessageProperties { ContentType = "text/plain" },
            "hej"u8.ToArray()
        );
        var codecs = new MessageCodecs();
        Assert.Equal("hej", codecs.Deserialize<string>(message));
        Assert.Equal("hej", codecs.Deserialize<object>(message));
        var error = Assert.Throws<MessageDecodeException>(() => codecs.Deserialize<Order>(message));
        Assert.IsType<NotSupportedException>(error.InnerException);
    }

    [Fact]
    public void Raw_target_types_skip_the_serializer()
    {
        Message message = Delivered(
            new MessageProperties { ContentType = "application/x-unknown" },
            new byte[] { 0x41 }
        );
        var codecs = new MessageCodecs();
        Assert.Equal("A", codecs.Deserialize<string>(message));
        Assert.Equal(new byte[] { 0x41 }, codecs.Deserialize<byte[]>(message));
        Assert.Equal(
            new byte[] { 0x41 },
            codecs.Deserialize<ReadOnlyMemory<byte>>(message).ToArray()
        );
    }

    [Fact]
    public void Unknown_content_type_throws_message_decode_exception()
    {
        Message message = Delivered(
            new MessageProperties { ContentType = "application/x-protobuf" },
            new byte[] { 1 }
        );
        var error = Assert.Throws<MessageDecodeException>(() =>
            new MessageCodecs().Deserialize<Order>(message)
        );
        Assert.Contains("application/x-protobuf", error.Message, StringComparison.Ordinal);
    }

    [Fact]
    public void Invalid_json_throws_message_decode_exception()
    {
        Message message = Delivered(
            new MessageProperties { ContentType = "application/json" },
            "{not json"u8.ToArray()
        );
        var error = Assert.Throws<MessageDecodeException>(() =>
            new MessageCodecs().Deserialize<Order>(message)
        );
        Assert.NotNull(error.InnerException);
    }

    [Fact]
    public void Json_serializer_with_a_source_generated_context_uses_only_its_types()
    {
        var codecs = new MessageCodecs().AddSerializer(
            new JsonMessageSerializer(OrderJsonContext.Default.Options)
        );
        var p = new MessageProperties();
        ReadOnlyMemory<byte> body = codecs.Serialize(new Order("kiwi", 5), p);
        Assert.Equal("""{"Name":"kiwi","Count":5}""", Encoding.UTF8.GetString(body.Span));
        Assert.Equal(new Order("kiwi", 5), codecs.Deserialize<Order>(Delivered(p, body)));

        Assert.Throws<NotSupportedException>(() => codecs.Serialize(1.5, new MessageProperties()));
        var error = Assert.Throws<MessageDecodeException>(() =>
            codecs.Deserialize<double>(Delivered(p, "1.5"u8.ToArray()))
        );
        Assert.IsType<NotSupportedException>(error.InnerException);
    }

    [Fact]
    public void Message_parse_uses_default_codecs_without_a_client()
    {
        Message message = Delivered(
            new MessageProperties(),
            """{"name":"fig","count":9}"""u8.ToArray()
        );
        Assert.Equal(new Order("fig", 9), message.Parse<Order>());
    }

    [Fact]
    public async Task Transforms_encode_in_order_and_decode_in_reverse()
    {
        var calls = new List<string>();
        var codecs = new MessageCodecs()
            .AddTransform(new RecordingTransform("a", calls))
            .AddTransform(new RecordingTransform("b", calls));
        var p = new MessageProperties();
        var context = new MessageContext(p, "ex", "rk");
        var ct = TestContext.Current.CancellationToken;

        ReadOnlyMemory<byte> encoded = await codecs.EncodeAsync("x"u8.ToArray(), context, ct);
        Assert.Equal("x[a][b]", Encoding.UTF8.GetString(encoded.Span));
        Assert.Equal(["encode a", "encode b"], calls);
        Assert.Equal("a,b", p.Type);

        calls.Clear();
        Message message = Delivered(p, encoded);
        await codecs.DecodeAsync(message, RpcRole.None, null, ct);
        Assert.Equal("x", message.BodyString);
        Assert.Equal(["decode b", "decode a"], calls);
    }

    [Fact]
    public async Task A_transform_after_encryption_may_change_other_properties()
    {
        var calls = new List<string>();
        var codecs = new MessageCodecs()
            .AddTransform(new AesGcmEncryption("k1", new byte[32]))
            .AddTransform(new RecordingTransform("a", calls));
        var p = new MessageProperties();
        var ct = TestContext.Current.CancellationToken;

        ReadOnlyMemory<byte> encoded = await codecs.EncodeAsync(
            "x"u8.ToArray(),
            new MessageContext(p, "ex", "rk"),
            ct
        );
        Assert.Equal("a", p.Type);

        Message message = Delivered(p, encoded);
        await codecs.DecodeAsync(message, RpcRole.None, null, ct);
        Assert.Equal("x", message.BodyString);
    }

    [Fact]
    public async Task Decode_without_transforms_keeps_the_body_and_sets_codecs()
    {
        var codecs = new MessageCodecs { DefaultContentType = "text/plain" };
        Message message = Delivered(new MessageProperties(), "plain"u8.ToArray());
        await codecs.DecodeAsync(
            message,
            RpcRole.None,
            null,
            TestContext.Current.CancellationToken
        );
        Assert.Equal("plain", message.BodyString);
        Assert.Equal("plain", message.Parse<object>());
    }

    [Theory]
    [InlineData(typeof(CryptographicException))]
    [InlineData(typeof(InvalidDataException))]
    public async Task A_transform_exception_for_a_bad_message_becomes_message_decode_exception(
        Type type
    )
    {
        var codecs = new MessageCodecs().AddTransform(
            new ThrowingTransform((Exception)Activator.CreateInstance(type)!)
        );
        Message message = Delivered(new MessageProperties(), "x"u8.ToArray());
        var error = await Assert.ThrowsAsync<MessageDecodeException>(() =>
            codecs
                .DecodeAsync(message, RpcRole.None, null, TestContext.Current.CancellationToken)
                .AsTask()
        );
        Assert.IsType(type, error.InnerException);
        Assert.Contains("'ex'", error.Message, StringComparison.Ordinal);
        Assert.Equal("x", message.BodyString);
    }

    [Theory]
    [InlineData(typeof(TimeoutException))]
    [InlineData(typeof(InvalidOperationException))]
    [InlineData(typeof(TaskCanceledException))]
    [InlineData(typeof(JsonException))]
    [InlineData(typeof(NotSupportedException))]
    public async Task Other_transform_exceptions_on_decode_are_not_wrapped(Type type)
    {
        var codecs = new MessageCodecs().AddTransform(
            new ThrowingTransform((Exception)Activator.CreateInstance(type)!)
        );
        Message message = Delivered(new MessageProperties(), "x"u8.ToArray());
        await Assert.ThrowsAsync(type, () =>
            codecs
                .DecodeAsync(message, RpcRole.None, null, TestContext.Current.CancellationToken)
                .AsTask()
        );
        Assert.Equal("x", message.BodyString);
    }

    [Theory]
    [InlineData(typeof(TimeoutException))]
    [InlineData(typeof(CryptographicException))]
    [InlineData(typeof(InvalidDataException))]
    public void A_serializer_exception_other_than_a_bad_body_is_not_wrapped(Type type)
    {
        var codecs = new MessageCodecs().AddSerializer(
            new ThrowingSerializer((Exception)Activator.CreateInstance(type)!)
        );
        Message message = Delivered(
            new MessageProperties { ContentType = "application/x-remote" },
            "x"u8.ToArray()
        );
        Assert.Throws(type, () => codecs.Deserialize<Order>(message));
    }

    [Fact]
    public async Task Cancellation_on_decode_is_not_wrapped()
    {
        var codecs = new MessageCodecs().AddTransform(
            new ThrowingTransform(new OperationCanceledException())
        );
        Message message = Delivered(new MessageProperties(), "x"u8.ToArray());
        await Assert.ThrowsAsync<OperationCanceledException>(() =>
            codecs
                .DecodeAsync(message, RpcRole.None, null, new CancellationToken(canceled: true))
                .AsTask()
        );
    }

    [Fact]
    public void Null_serializer_or_transform_is_rejected()
    {
        var codecs = new MessageCodecs();
        Assert.Throws<ArgumentNullException>(() => codecs.AddSerializer(null!));
        Assert.Throws<ArgumentNullException>(() => codecs.AddTransform(null!));
    }

    private sealed class RecordingTransform(string name, List<string> calls) : IMessageTransform
    {
        private readonly byte[] _suffix = Encoding.UTF8.GetBytes($"[{name}]");

        public ValueTask<ReadOnlyMemory<byte>> EncodeAsync(
            ReadOnlyMemory<byte> body,
            MessageContext context,
            CancellationToken cancellationToken
        )
        {
            calls.Add($"encode {name}");
            context.Properties.Type = context.Properties.Type is null
                ? name
                : $"{context.Properties.Type},{name}";
            return ValueTask.FromResult<ReadOnlyMemory<byte>>((byte[])[.. body.Span, .. _suffix]);
        }

        public ValueTask<ReadOnlyMemory<byte>> DecodeAsync(
            ReadOnlyMemory<byte> body,
            MessageContext context,
            CancellationToken cancellationToken
        )
        {
            calls.Add($"decode {name}");
            Assert.True(
                body.Span.EndsWith(_suffix),
                $"{name} got {Encoding.UTF8.GetString(body.Span)}"
            );
            return ValueTask.FromResult(body[..^_suffix.Length]);
        }
    }

    private sealed class ThrowingTransform(Exception error) : IMessageTransform
    {
        public ValueTask<ReadOnlyMemory<byte>> EncodeAsync(
            ReadOnlyMemory<byte> body,
            MessageContext context,
            CancellationToken cancellationToken
        ) => ValueTask.FromResult(body);

        public ValueTask<ReadOnlyMemory<byte>> DecodeAsync(
            ReadOnlyMemory<byte> body,
            MessageContext context,
            CancellationToken cancellationToken
        ) => throw error;
    }

    private sealed class ThrowingSerializer(Exception error) : IMessageSerializer
    {
        public string ContentType => "application/x-remote";

        public void Serialize<T>(T value, IBufferWriter<byte> output) { }

        public T? Deserialize<T>(ReadOnlyMemory<byte> body) => throw error;
    }

    private sealed class GatedTransform(Task gate) : IMessageTransform
    {
        public async ValueTask<ReadOnlyMemory<byte>> EncodeAsync(
            ReadOnlyMemory<byte> body,
            MessageContext context,
            CancellationToken cancellationToken
        )
        {
            await gate;
            return body;
        }

        public ValueTask<ReadOnlyMemory<byte>> DecodeAsync(
            ReadOnlyMemory<byte> body,
            MessageContext context,
            CancellationToken cancellationToken
        ) => ValueTask.FromResult(body);
    }

    [Fact]
    public async Task AddTransform_during_an_encode_does_not_break_that_encode()
    {
        var gate = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var codecs = new MessageCodecs().AddTransform(new GatedTransform(gate.Task));
        var context = new MessageContext(new MessageProperties(), "ex", "rk");
        ValueTask<ReadOnlyMemory<byte>> encode = codecs.EncodeAsync(
            "x"u8.ToArray(),
            context,
            TestContext.Current.CancellationToken
        );

        codecs.AddTransform(new GzipTransform());
        gate.SetResult();

        Assert.Equal("x"u8.ToArray(), (await encode).ToArray());
    }
}

[JsonSerializable(typeof(MessageCodecsTests.Order))]
internal sealed partial class OrderJsonContext : JsonSerializerContext;
