using System;
using System.Buffers.Binary;
using System.Collections;
using System.Collections.Generic;
using System.Linq;

namespace CloudAMQP.Amqp.Protocol;

/// <summary>
/// Encodes and decodes AMQP field tables, using the type tags that RabbitMQ and LavinMQ use. Long
/// strings decode to <see cref="string"/>, byte arrays ('x') to byte arrays.
/// </summary>
internal static class FieldTable
{
    /// <summary>How many tables and arrays deep a value in a table can be nested.</summary>
    private const int MaxDepth = 32;

    /// <summary>
    /// Encoded size of the table, including the 4-byte length prefix. <paramref name="depth"/> is
    /// the number of tables and arrays around this table. Throws if a value cannot be encoded.
    /// </summary>
    public static int Size(IReadOnlyDictionary<string, object?>? table, int depth = 0)
    {
        int size = 4;
        if (table is Dictionary<string, object?> dictionary)
        {
            // The struct enumerator avoids boxing an enumerator on every publish with headers.
            foreach (var (key, value) in dictionary)
                size +=
                    WireWriter.ShortStringSize(key, "field table key") + ValueSize(value, depth);
        }
        else if (table is not null)
        {
            foreach (var (key, value) in table)
                size +=
                    WireWriter.ShortStringSize(key, "field table key") + ValueSize(value, depth);
        }
        return size;
    }

    /// <summary>
    /// Writes the table with its length prefix. Returns the number of bytes written.
    /// </summary>
    public static int Write(Span<byte> buffer, IReadOnlyDictionary<string, object?>? table)
    {
        var writer = new WireWriter(buffer[4..]);
        if (table is Dictionary<string, object?> dictionary)
        {
            foreach (var (key, value) in dictionary)
            {
                writer.WriteShortString(key);
                WriteValue(ref writer, value);
            }
        }
        else if (table is not null)
        {
            foreach (var (key, value) in table)
            {
                writer.WriteShortString(key);
                WriteValue(ref writer, value);
            }
        }
        BinaryPrimitives.WriteUInt32BigEndian(buffer, (uint)writer.Position);
        return 4 + writer.Position;
    }

    /// <summary>
    /// Reads table content, without the length prefix. <paramref name="depth"/> is the number of
    /// tables and arrays around this table.
    /// </summary>
    public static Dictionary<string, object?> Read(ReadOnlySpan<byte> content, int depth = 0)
    {
        var table = new Dictionary<string, object?>();
        var reader = new WireReader(content);
        while (reader.Remaining > 0)
        {
            string key = reader.ReadShortString();
            table[key] = ReadValue(ref reader, depth);
        }
        return table;
    }

    private static int ValueSize(object? value, int depth) =>
        1
        + value switch
        {
            null => 0,
            string s => WireWriter.LongStringSize(s),
            bool or sbyte or byte => 1,
            short or ushort => 2,
            int or uint or float => 4,
            long or double or DateTimeOffset or DateTime => 8,
            decimal m => DecimalSize(m, out _),
            byte[] b => 4 + b.Length,
            ReadOnlyMemory<byte> m => 4 + m.Length,
            IEnumerable when depth == MaxDepth => throw new ArgumentException(
                $"Field table values are nested more than {MaxDepth} levels deep"
            ),
            IReadOnlyDictionary<string, object?> t => Size(t, depth + 1),
            IDictionary<string, object?> t => Size(AsReadOnly(t), depth + 1),
            IEnumerable e => ArraySize(e, depth + 1),
            _ => throw Unsupported(value),
        };

    private static int ArraySize(IEnumerable values, int depth)
    {
        int size = 4;
        foreach (object? value in values)
            size += ValueSize(value, depth);
        return size;
    }

    private static void WriteValue(ref WireWriter writer, object? value)
    {
        switch (value)
        {
            case null:
                writer.WriteUInt8((byte)'V');
                break;
            case string s:
                writer.WriteUInt8((byte)'S');
                writer.WriteLongString(s);
                break;
            case bool b:
                writer.WriteUInt8((byte)'t');
                writer.WriteUInt8(b ? (byte)1 : (byte)0);
                break;
            case sbyte sb:
                writer.WriteUInt8((byte)'b');
                writer.WriteUInt8((byte)sb);
                break;
            case byte ub:
                writer.WriteUInt8((byte)'B');
                writer.WriteUInt8(ub);
                break;
            case short s16:
                writer.WriteUInt8((byte)'s');
                writer.WriteInt16(s16);
                break;
            case ushort u16:
                writer.WriteUInt8((byte)'u');
                writer.WriteUInt16(u16);
                break;
            case int i32:
                writer.WriteUInt8((byte)'I');
                writer.WriteInt32(i32);
                break;
            case uint u32:
                writer.WriteUInt8((byte)'i');
                writer.WriteUInt32(u32);
                break;
            case long i64:
                writer.WriteUInt8((byte)'l');
                writer.WriteInt64(i64);
                break;
            case float f:
                writer.WriteUInt8((byte)'f');
                writer.WriteSingle(f);
                break;
            case double d:
                writer.WriteUInt8((byte)'d');
                writer.WriteDouble(d);
                break;
            case decimal m:
                writer.WriteUInt8((byte)'D');
                DecimalSize(m, out int mantissa);
                writer.WriteUInt8(m.Scale);
                writer.WriteInt32(mantissa);
                break;
            case DateTimeOffset t:
                writer.WriteUInt8((byte)'T');
                writer.WriteInt64(t.ToUnixTimeSeconds());
                break;
            case DateTime t:
                writer.WriteUInt8((byte)'T');
                writer.WriteInt64(new DateTimeOffset(t.ToUniversalTime()).ToUnixTimeSeconds());
                break;
            case byte[] bytes:
                writer.WriteUInt8((byte)'x');
                writer.WriteLongString(bytes);
                break;
            case ReadOnlyMemory<byte> mem:
                writer.WriteUInt8((byte)'x');
                writer.WriteLongString(mem.Span);
                break;
            case IReadOnlyDictionary<string, object?> t:
                writer.WriteUInt8((byte)'F');
                writer.WriteTable(t);
                break;
            case IDictionary<string, object?> t:
                writer.WriteUInt8((byte)'F');
                writer.WriteTable(AsReadOnly(t));
                break;
            case IEnumerable e:
                writer.WriteUInt8((byte)'A');
                WriteArray(ref writer, e);
                break;
            default:
                throw Unsupported(value);
        }
    }

    private static void WriteArray(ref WireWriter writer, IEnumerable values)
    {
        int lengthPosition = writer.Position;
        writer.WriteUInt32(0);
        foreach (object? value in values)
            WriteValue(ref writer, value);
        writer.PatchUInt32(lengthPosition, (uint)(writer.Position - lengthPosition - 4));
    }

    /// <summary>
    /// Encoded size of a decimal: a scale byte and a 32-bit mantissa. Throws if the value needs a
    /// larger mantissa.
    /// </summary>
    private static int DecimalSize(decimal value, out int mantissa)
    {
        Span<int> bits = stackalloc int[4];
        decimal.GetBits(value, bits);
        long unscaled = bits[3] < 0 ? -(long)(uint)bits[0] : (uint)bits[0];
        if (bits[1] != 0 || bits[2] != 0 || unscaled is < int.MinValue or > int.MaxValue)
            throw new ArgumentOutOfRangeException(
                nameof(value),
                value,
                "Decimal does not fit AMQP decimal"
            );
        mantissa = (int)unscaled;
        return 5;
    }

    private static object? ReadValue(ref WireReader reader, int depth)
    {
        byte type = reader.ReadUInt8();
        return type switch
        {
            (byte)'S' => reader.ReadLongString(),
            (byte)'t' => reader.ReadUInt8() != 0,
            (byte)'b' => (sbyte)reader.ReadUInt8(),
            (byte)'B' => reader.ReadUInt8(),
            (byte)'s' => reader.ReadInt16(),
            (byte)'u' => reader.ReadUInt16(),
            (byte)'I' => reader.ReadInt32(),
            (byte)'i' => reader.ReadUInt32(),
            (byte)'l' => reader.ReadInt64(),
            (byte)'f' => reader.ReadSingle(),
            (byte)'d' => reader.ReadDouble(),
            (byte)'D' => ReadDecimal(ref reader),
            (byte)'T' => reader.ReadTimestamp(),
            (byte)'F' or (byte)'A' when depth == MaxDepth => throw new FormatException(
                $"Field table values are nested more than {MaxDepth} levels deep"
            ),
            (byte)'F' => reader.ReadTable(depth + 1),
            (byte)'A' => ReadArray(ref reader, depth + 1),
            (byte)'x' => reader.ReadLongBytes(),
            (byte)'V' => null,
            _ => throw new FormatException(
                $"Unknown field table type '{(char)type}' (0x{type:X2})"
            ),
        };
    }

    private static decimal ReadDecimal(ref WireReader reader)
    {
        byte scale = reader.ReadUInt8();
        if (scale > 28)
            throw new FormatException($"Decimal scale {scale} is over 28");
        int value = reader.ReadInt32();
        return new decimal((int)(uint)Math.Abs((long)value), 0, 0, value < 0, scale);
    }

    private static object?[] ReadArray(ref WireReader reader, int depth)
    {
        int length = checked((int)reader.ReadUInt32());
        var content = new WireReader(reader.ReadBytes(length));
        var values = new List<object?>();
        while (content.Remaining > 0)
            values.Add(ReadValue(ref content, depth));
        return values.ToArray();
    }

    /// <summary>
    /// Copies the table and the tables, arrays and byte arrays in it, so that the copy does not
    /// change with the original. <paramref name="depth"/> is the number of tables and arrays
    /// around this table.
    /// </summary>
    public static Dictionary<string, object?>? Copy(
        IReadOnlyDictionary<string, object?>? table,
        int depth = 0
    ) => table?.ToDictionary(pair => pair.Key, pair => CopyValue(pair.Value, depth));

    private static object? CopyValue(object? value, int depth) =>
        value switch
        {
            null or string => value,
            bool or sbyte or byte or short or ushort or int or uint or float => value,
            long or double or DateTimeOffset or DateTime or decimal => value,
            byte[] b => b.AsSpan().ToArray(),
            ReadOnlyMemory<byte> m => new ReadOnlyMemory<byte>(m.ToArray()),
            IEnumerable when depth == MaxDepth => throw new ArgumentException(
                $"Field table values are nested more than {MaxDepth} levels deep"
            ),
            IReadOnlyDictionary<string, object?> t => Copy(t, depth + 1),
            IDictionary<string, object?> t => Copy(AsReadOnly(t), depth + 1),
            IEnumerable e => e.Cast<object?>().Select(v => CopyValue(v, depth + 1)).ToArray(),
            _ => throw Unsupported(value),
        };

    private static IReadOnlyDictionary<string, object?> AsReadOnly(
        IDictionary<string, object?> table
    ) => table as IReadOnlyDictionary<string, object?> ?? new Dictionary<string, object?>(table);

    private static NotSupportedException Unsupported(object value) =>
        new($"Type {value.GetType()} is not supported in AMQP field tables");
}
