using System.Buffers;
using CloudAMQP.Amqp.Protocol;
using Xunit;

namespace CloudAMQP.Amqp.Tests.Unit;

public class MethodArgumentTests
{
    [Fact]
    public void Bits_packs_the_first_argument_into_the_lowest_bit()
    {
        Assert.Equal(0b00000, AmqpChannel.Bits(false));
        Assert.Equal(0b00001, AmqpChannel.Bits(true));
        Assert.Equal(0b00010, AmqpChannel.Bits(false, true));
        Assert.Equal(0b00100, AmqpChannel.Bits(false, false, true));
        Assert.Equal(0b01000, AmqpChannel.Bits(false, false, false, true));
        Assert.Equal(0b10000, AmqpChannel.Bits(false, false, false, false, true));
        Assert.Equal(0b11111, AmqpChannel.Bits(true, true, true, true, true));
    }

    [Theory]
    [InlineData(false, false, 0b00)]
    [InlineData(true, false, 0b01)]
    [InlineData(false, true, 0b10)]
    [InlineData(true, true, 0b11)]
    public void Basic_nack_puts_multiple_in_bit_0_and_requeue_in_bit_1(
        bool multiple,
        bool requeue,
        int expected
    )
    {
        Assert.Equal(expected, AmqpChannel.Bits(multiple, requeue));
    }

    [Fact]
    public void Queue_declare_frame_built_like_the_channel_matches_the_spec()
    {
        var args = new Dictionary<string, object?> { ["x-max-length"] = 10 };
        int size = 2 + 2 + 1 + FieldTable.Size(args);
        var output = new ArrayBufferWriter<byte>();
        var w = new WireWriter(FrameWriter.BeginMethod(output, 1, Method.QueueDeclare, size));
        w.WriteUInt16(0);
        w.WriteShortString("q");
        w.WriteUInt8(AmqpChannel.Bits(false, true, false, true));
        w.WriteTable(args);
        FrameWriter.Finish(output, size);
        Assert.Equal(size, w.Position);
        Assert.Equal(
            "01"
                + "0001"
                + "0000001F"
                + "0032000A"
                + "0000"
                + "0171"
                + "0A"
                + "00000012"
                + "0C"
                + "782D6D61782D6C656E677468"
                + "49"
                + "0000000A"
                + "CE",
            Convert.ToHexString(output.WrittenSpan)
        );
    }
}
