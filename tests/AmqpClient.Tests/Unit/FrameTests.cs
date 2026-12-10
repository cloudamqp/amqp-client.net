using System.Buffers;
using System.Buffers.Binary;
using CloudAMQP.Amqp.Protocol;
using Xunit;

namespace CloudAMQP.Amqp.Tests.Unit;

public class FrameTests
{
    private static string Hex(ArrayBufferWriter<byte> output) =>
        Convert.ToHexString(output.WrittenSpan);

    [Fact]
    public void Method_frame_without_arguments_has_exact_bytes()
    {
        var output = new ArrayBufferWriter<byte>();
        FrameWriter.WriteMethod(output, 1, Method.TxSelect);
        Assert.Equal("01" + "0001" + "00000004" + "005A000A" + "CE", Hex(output));
    }

    [Fact]
    public void Method_frame_with_arguments_has_exact_bytes()
    {
        var output = new ArrayBufferWriter<byte>();
        var w = new WireWriter(FrameWriter.BeginMethod(output, 0x0102, Method.BasicAck, 9));
        w.WriteUInt64(5);
        w.WriteUInt8(1);
        FrameWriter.Finish(output, 9);
        Assert.Equal(
            "01" + "0102" + "0000000D" + "003C0050" + "0000000000000005" + "01" + "CE",
            Hex(output)
        );
    }

    [Fact]
    public void Header_frame_without_properties_has_exact_bytes()
    {
        byte[] frame = new byte[22];
        FrameWriter.WriteHeader(frame, 1, 5, null, 2);
        Assert.Equal(
            "02" + "0001" + "0000000E" + "003C" + "0000" + "0000000000000005" + "0000" + "CE",
            Convert.ToHexString(frame)
        );
    }

    [Fact]
    public void Header_frame_with_properties_has_exact_bytes()
    {
        var p = new MessageProperties { ContentType = "t", DeliveryMode = 2 };
        byte[] frame = new byte[25];
        FrameWriter.WriteHeader(frame, 7, 0x1_0000_0000, p, p.EncodedSize());
        Assert.Equal(
            "02"
                + "0007"
                + "00000011"
                + "003C"
                + "0000"
                + "0000000100000000"
                + "9000"
                + "0174"
                + "02"
                + "CE",
            Convert.ToHexString(frame)
        );
    }

    [Fact]
    public void Header_frame_with_properties_of_another_size_throws()
    {
        var p = new MessageProperties { ContentType = "t" };
        Assert.Throws<InvalidOperationException>(() =>
            FrameWriter.WriteHeader(new byte[64], 1, 0, p, p.EncodedSize() + 1)
        );
    }

    [Fact]
    public void Heartbeat_frame_has_exact_bytes()
    {
        var output = new ArrayBufferWriter<byte>();
        FrameWriter.WriteHeartbeat(output);
        Assert.Equal("08000000000000CE", Hex(output));
    }

    [Fact]
    public void Body_is_split_into_frames_of_frame_max_minus_8()
    {
        const int frameMax = 4096;
        byte[] body = new byte[10_000];
        new Random(42).NextBytes(body);
        var output = new ArrayBufferWriter<byte>();
        FrameWriter.WriteBody(output, 3, body, frameMax);

        var sequence = new ReadOnlySequence<byte>(output.WrittenMemory);
        var sizes = new List<long>();
        var reassembled = new List<byte>();
        while (
            FrameReader.TryRead(
                ref sequence,
                frameMax,
                out byte type,
                out ushort channel,
                out var payload
            )
        )
        {
            Assert.Equal(FrameType.Body, type);
            Assert.Equal(3, channel);
            sizes.Add(payload.Length);
            reassembled.AddRange(payload.ToArray());
        }
        Assert.Equal(0, sequence.Length);
        Assert.Equal([4088L, 4088L, 1824L], sizes);
        Assert.Equal(body, reassembled.ToArray());
    }

    [Fact]
    public void Body_of_exactly_one_chunk_is_one_frame()
    {
        var output = new ArrayBufferWriter<byte>();
        FrameWriter.WriteBody(output, 1, new byte[4088], 4096);
        Assert.Equal(4096, output.WrittenCount);
    }

    [Fact]
    public void Empty_body_writes_no_frames()
    {
        var output = new ArrayBufferWriter<byte>();
        FrameWriter.WriteBody(output, 1, [], 4096);
        Assert.Equal(0, output.WrittenCount);
    }

    [Fact]
    public void Reader_returns_false_until_the_whole_frame_is_there()
    {
        var output = new ArrayBufferWriter<byte>();
        FrameWriter.WriteMethod(output, 2, Method.ChannelOpen);
        byte[] frame = output.WrittenSpan.ToArray();
        for (int length = 0; length < frame.Length; length++)
        {
            var partial = new ReadOnlySequence<byte>(frame, 0, length);
            Assert.False(FrameReader.TryRead(ref partial, 4096, out _, out _, out _));
            Assert.Equal(length, partial.Length);
        }
    }

    [Fact]
    public void Reader_reads_frames_split_across_segments()
    {
        var output = new ArrayBufferWriter<byte>();
        FrameWriter.WriteMethod(output, 2, Method.ChannelOpen);
        FrameWriter.WriteBody(output, 2, "hello"u8, 4096);
        FrameWriter.WriteHeartbeat(output);
        var sequence = Segments(output.WrittenSpan.ToArray(), 1, 3, 2, 7, 5, 4, 100);

        Assert.True(
            FrameReader.TryRead(
                ref sequence,
                4096,
                out byte type,
                out ushort channel,
                out var payload
            )
        );
        Assert.Equal((FrameType.Method, (ushort)2), (type, channel));
        Assert.Equal(Method.ChannelOpen, BinaryPrimitives.ReadUInt32BigEndian(payload.ToArray()));
        Assert.True(FrameReader.TryRead(ref sequence, 4096, out type, out channel, out payload));
        Assert.Equal((FrameType.Body, (ushort)2), (type, channel));
        Assert.Equal("hello"u8.ToArray(), payload.ToArray());
        Assert.True(FrameReader.TryRead(ref sequence, 4096, out type, out channel, out payload));
        Assert.Equal((FrameType.Heartbeat, (ushort)0), (type, channel));
        Assert.Equal(0, payload.Length);
        Assert.False(FrameReader.TryRead(ref sequence, 4096, out _, out _, out _));
    }

    [Fact]
    public void Reader_rejects_a_wrong_end_byte()
    {
        var output = new ArrayBufferWriter<byte>();
        FrameWriter.WriteMethod(output, 1, Method.TxSelect);
        byte[] frame = output.WrittenSpan.ToArray();
        frame[^1] = 0xCD;
        var sequence = new ReadOnlySequence<byte>(frame);
        Assert.Throws<AmqpProtocolException>(() =>
            FrameReader.TryRead(ref sequence, 4096, out _, out _, out _)
        );
    }

    [Fact]
    public void Reader_rejects_a_frame_over_frame_max_before_it_arrives()
    {
        byte[] header = [3, 0, 1, 0, 0, 0x0F, 0xF9, 0];
        var sequence = new ReadOnlySequence<byte>(header);
        Assert.Throws<AmqpProtocolException>(() =>
            FrameReader.TryRead(ref sequence, 4096, out _, out _, out _)
        );
    }

    [Fact]
    public void Reader_accepts_a_frame_of_exactly_frame_max()
    {
        var output = new ArrayBufferWriter<byte>();
        FrameWriter.WriteBody(output, 1, new byte[4088], 4096);
        var sequence = new ReadOnlySequence<byte>(output.WrittenMemory);
        Assert.True(FrameReader.TryRead(ref sequence, 4096, out _, out _, out var payload));
        Assert.Equal(4088, payload.Length);
    }

    [Fact]
    public void Reader_rejects_a_size_that_overflows_when_overhead_is_added()
    {
        byte[] header = [3, 0, 1, 0xFF, 0xFF, 0xFF, 0xFF, 0];
        var sequence = new ReadOnlySequence<byte>(header);
        Assert.Throws<AmqpProtocolException>(() =>
            FrameReader.TryRead(ref sequence, 131_072, out _, out _, out _)
        );
    }

    private static ReadOnlySequence<byte> Segments(byte[] data, params int[] sizes)
    {
        var first = new Segment(data.AsMemory(0, Math.Min(sizes[0], data.Length)), 0);
        Segment last = first;
        int offset = first.Memory.Length;
        for (int i = 1; offset < data.Length; i++)
        {
            int size = Math.Min(sizes[i % sizes.Length], data.Length - offset);
            last = last.Append(data.AsMemory(offset, size));
            offset += size;
        }
        return new ReadOnlySequence<byte>(first, 0, last, last.Memory.Length);
    }

    private sealed class Segment : ReadOnlySequenceSegment<byte>
    {
        public Segment(ReadOnlyMemory<byte> memory, long runningIndex)
        {
            Memory = memory;
            RunningIndex = runningIndex;
        }

        public Segment Append(ReadOnlyMemory<byte> memory)
        {
            var next = new Segment(memory, RunningIndex + Memory.Length);
            Next = next;
            return next;
        }
    }
}
