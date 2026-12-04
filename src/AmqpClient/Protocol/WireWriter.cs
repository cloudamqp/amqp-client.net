using System;
using System.Buffers.Binary;
using System.Text;

namespace CloudAMQP.Amqp.Protocol;

/// <summary>Writes AMQP primitive types, big-endian, into a span.</summary>
internal ref struct WireWriter
{
    private readonly Span<byte> _buffer;
    private int _position;

    public WireWriter(Span<byte> buffer)
    {
        _buffer = buffer;
        _position = 0;
    }

    public readonly int Position => _position;

    public void WriteUInt8(byte value) => _buffer[_position++] = value;

    public void WriteUInt16(ushort value)
    {
        BinaryPrimitives.WriteUInt16BigEndian(_buffer[_position..], value);
        _position += 2;
    }

    public void WriteUInt32(uint value)
    {
        BinaryPrimitives.WriteUInt32BigEndian(_buffer[_position..], value);
        _position += 4;
    }

    public void WriteUInt64(ulong value)
    {
        BinaryPrimitives.WriteUInt64BigEndian(_buffer[_position..], value);
        _position += 8;
    }

    public void WriteInt16(short value) => WriteUInt16((ushort)value);

    public void WriteInt32(int value) => WriteUInt32((uint)value);

    public void WriteInt64(long value) => WriteUInt64((ulong)value);

    public void WriteSingle(float value)
    {
        BinaryPrimitives.WriteSingleBigEndian(_buffer[_position..], value);
        _position += 4;
    }

    public void WriteDouble(double value)
    {
        BinaryPrimitives.WriteDoubleBigEndian(_buffer[_position..], value);
        _position += 8;
    }

    public readonly void PatchUInt32(int position, uint value) =>
        BinaryPrimitives.WriteUInt32BigEndian(_buffer[position..], value);

    public void WriteBytes(ReadOnlySpan<byte> value)
    {
        value.CopyTo(_buffer[_position..]);
        _position += value.Length;
    }

    /// <summary>
    /// Writes a short string. Callers must validate length with <see cref="ShortStringSize"/>.
    /// </summary>
    public void WriteShortString(string? value)
    {
        if (string.IsNullOrEmpty(value))
        {
            WriteUInt8(0);
            return;
        }
        int written = Encoding.UTF8.GetBytes(value, _buffer[(_position + 1)..]);
        _buffer[_position] = (byte)written;
        _position += 1 + written;
    }

    public void WriteLongString(string value)
    {
        int written = Encoding.UTF8.GetBytes(value, _buffer[(_position + 4)..]);
        BinaryPrimitives.WriteUInt32BigEndian(_buffer[_position..], (uint)written);
        _position += 4 + written;
    }

    public void WriteLongString(ReadOnlySpan<byte> value)
    {
        WriteUInt32((uint)value.Length);
        WriteBytes(value);
    }

    public void WriteTable(
        System.Collections.Generic.IReadOnlyDictionary<string, object?>? table
    ) => _position += FieldTable.Write(_buffer[_position..], table);

    /// <summary>Encoded size of a short string, including the length byte.</summary>
    public static int ShortStringSize(string? value, string name)
    {
        if (string.IsNullOrEmpty(value))
            return 1;
        int length = Encoding.UTF8.GetByteCount(value);
        if (length > 255)
            throw new ArgumentException($"{name} is {length} bytes, max is 255", name);
        return 1 + length;
    }

    public static int LongStringSize(string value) => 4 + Encoding.UTF8.GetByteCount(value);
}
