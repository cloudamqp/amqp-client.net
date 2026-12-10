using System.Buffers;
using BenchmarkDotNet.Attributes;
using CloudAMQP.Amqp.Protocol;

namespace CloudAMQP.Amqp.Benchmarks;

/// <summary>CPU and allocation cost of encoding and decoding, without a network.</summary>
[MemoryDiagnoser]
public class Micro
{
    private readonly ArrayBufferWriter<byte> _output = new(1 << 20);
    private readonly byte[] _body = new byte[256];
    private readonly MessageProperties _properties = new()
    {
        ContentType = "application/json",
        DeliveryMode = 2,
        MessageId = "3f1c1a4e-0b6e-4bd5-9a77-3a6f0d1b8f10",
        Headers = new Dictionary<string, object?> { ["tenant"] = "acme", ["attempt"] = 3 },
    };
    private byte[] _encodedProperties = [];

    [GlobalSetup]
    public void Setup()
    {
        var buffer = new byte[_properties.EncodedSize()];
        var writer = new WireWriter(buffer);
        _properties.Encode(ref writer);
        _encodedProperties = buffer;
    }

    [Benchmark]
    public int EncodePublishFrames()
    {
        _output.ResetWrittenCount();
        int methodSize = FrameType.Overhead + 4 + 11;
        int propsSize = _properties.EncodedSize();
        int headerSize = FrameType.Overhead + 12 + propsSize;
        Span<byte> span = _output.GetSpan(methodSize + headerSize);
        var w = new WireWriter(FrameWriter.BeginMethod(span, 1, Method.BasicPublish, 11));
        w.WriteUInt16(0);
        w.WriteShortString("");
        w.WriteShortString("orders");
        w.WriteUInt8(0);
        FrameWriter.WriteHeader(span[methodSize..], 1, _body.Length, _properties, propsSize);
        _output.Advance(methodSize + headerSize);
        FrameWriter.WriteBody(_output, 1, _body, 131_072);
        return _output.WrittenCount;
    }

    [Benchmark]
    public MessageProperties DecodeProperties()
    {
        var reader = new WireReader(_encodedProperties);
        return MessageProperties.Decode(ref reader, out _);
    }

    [Benchmark]
    public int EncodePropertiesWithoutHeaders()
    {
        var props = new MessageProperties { ContentType = "text/plain", DeliveryMode = 2 };
        Span<byte> buffer = stackalloc byte[64];
        var writer = new WireWriter(buffer);
        props.Encode(ref writer);
        return writer.Position;
    }
}
