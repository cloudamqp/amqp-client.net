using System;
using System.Buffers.Binary;
using System.Text;

namespace CloudAMQP.Amqp.Protocol;

/// <summary>Reads AMQP primitive types, big-endian, from a span.</summary>
internal ref struct WireReader
{
    private const long MinUnixSeconds = -62_135_596_800;
    private const long MaxUnixSeconds = 253_402_300_799;
    private readonly ReadOnlySpan<byte> _buffer;
    private int _position;

    public WireReader(ReadOnlySpan<byte> buffer)
    {
        _buffer = buffer;
        _position = 0;
    }

    public readonly int Position => _position;

    public readonly int Remaining => _buffer.Length - _position;

    public byte ReadUInt8() => _buffer[_position++];

    public ushort ReadUInt16()
    {
        ushort value = BinaryPrimitives.ReadUInt16BigEndian(_buffer[_position..]);
        _position += 2;
        return value;
    }

    public uint ReadUInt32()
    {
        uint value = BinaryPrimitives.ReadUInt32BigEndian(_buffer[_position..]);
        _position += 4;
        return value;
    }

    public ulong ReadUInt64()
    {
        ulong value = BinaryPrimitives.ReadUInt64BigEndian(_buffer[_position..]);
        _position += 8;
        return value;
    }

    public short ReadInt16() => (short)ReadUInt16();

    public int ReadInt32() => (int)ReadUInt32();

    public long ReadInt64() => (long)ReadUInt64();

    public float ReadSingle()
    {
        float value = BinaryPrimitives.ReadSingleBigEndian(_buffer[_position..]);
        _position += 4;
        return value;
    }

    public double ReadDouble()
    {
        double value = BinaryPrimitives.ReadDoubleBigEndian(_buffer[_position..]);
        _position += 8;
        return value;
    }

    public ReadOnlySpan<byte> ReadBytes(int length)
    {
        ReadOnlySpan<byte> value = _buffer.Slice(_position, length);
        _position += length;
        return value;
    }

    /// <summary>
    /// Reads a timestamp in seconds since 1970. A value outside the range of
    /// <see cref="DateTimeOffset"/> becomes the nearest value in that range.
    /// </summary>
    public DateTimeOffset ReadTimestamp() =>
        DateTimeOffset.FromUnixTimeSeconds(Math.Clamp(ReadInt64(), MinUnixSeconds, MaxUnixSeconds));

    public string ReadShortString()
    {
        int length = ReadUInt8();
        return length == 0 ? string.Empty : Encoding.UTF8.GetString(ReadBytes(length));
    }

    public string ReadLongString()
    {
        int length = checked((int)ReadUInt32());
        return length == 0 ? string.Empty : Encoding.UTF8.GetString(ReadBytes(length));
    }

    public byte[] ReadLongBytes()
    {
        int length = checked((int)ReadUInt32());
        return ReadBytes(length).ToArray();
    }

    public System.Collections.Generic.Dictionary<string, object?> ReadTable(int depth = 0)
    {
        int length = checked((int)ReadUInt32());
        var table = FieldTable.Read(_buffer.Slice(_position, length), depth);
        _position += length;
        return table;
    }
}
