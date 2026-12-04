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
    private readonly Properties _properties = new()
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
        var w = new WireWriter(FrameWriter.BeginMethod(_output, 1, Method.BasicPublish, 11));
        w.WriteUInt16(0);
        w.WriteShortString("");
        w.WriteShortString("orders");
        w.WriteUInt8(0);
        FrameWriter.Finish(_output, 11);
        FrameWriter.WriteHeader(_output, 1, _body.Length, _properties, _properties.EncodedSize());
        FrameWriter.WriteBody(_output, 1, _body, 131_072);
        return _output.WrittenCount;
    }

    [Benchmark]
    public Properties DecodeProperties()
    {
        var reader = new WireReader(_encodedProperties);
        return Properties.Decode(ref reader, out _);
    }

    [Benchmark]
    public int EncodePropertiesWithoutHeaders()
    {
        var props = new Properties { ContentType = "text/plain", DeliveryMode = 2 };
        Span<byte> buffer = stackalloc byte[64];
        var writer = new WireWriter(buffer);
        props.Encode(ref writer);
        return writer.Position;
    }
}
