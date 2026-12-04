#pragma warning disable xUnit1051 // Reproduction tests: delays and helper calls use their own time limits
using System.Buffers.Binary;
using System.Globalization;
using System.Net.Sockets;
using System.Numerics;
using System.Text;
using CloudAMQP.Amqp.Protocol;
using CloudAMQP.Amqp.Tests.HighLevel;
using CloudAMQP.Amqp.Tests.Support;
using Xunit;

namespace CloudAMQP.Amqp.Tests.Extra;

/// <summary>A hand-rolled AMQP publisher, to send property bytes this client would never write.</summary>
internal static class RawPublisher
{
    public static async Task PublishAsync(string queue, ushort flags, byte[] props, byte[] body)
    {
        var uri = new Uri(Broker.Uri);
        using var tcp = new TcpClient();
        await tcp.ConnectAsync(uri.Host, uri.Port);
        NetworkStream s = tcp.GetStream();
        await s.WriteAsync(new byte[] { 65, 77, 81, 80, 0, 0, 9, 1 });
        await ReadFrameAsync(s); // start
        await s.WriteAsync(
            Frame(
                1,
                0,
                [
                    .. U16(10),
                    .. U16(11),
                    .. U32(0),
                    .. Ss("PLAIN"),
                    .. U32(12),
                    .. "\0guest\0guest"u8.ToArray(),
                    .. Ss("en_US"),
                ]
            )
        );
        await ReadFrameAsync(s); // tune
        await s.WriteAsync(
            Frame(1, 0, [.. U16(10), .. U16(31), .. U16(256), .. U32(131072), .. U16(0)])
        );
        await s.WriteAsync(Frame(1, 0, [.. U16(10), .. U16(40), .. Ss("/"), .. Ss(""), 0]));
        await ReadFrameAsync(s); // open-ok
        await s.WriteAsync(Frame(1, 1, [.. U16(20), .. U16(10), .. Ss("")]));
        await ReadFrameAsync(s); // channel.open-ok
        await s.WriteAsync(
            Frame(1, 1, [.. U16(60), .. U16(40), .. U16(0), .. Ss(""), .. Ss(queue), 0])
        );
        byte[] size = new byte[8];
        BinaryPrimitives.WriteUInt64BigEndian(size, (ulong)body.Length);
        await s.WriteAsync(Frame(2, 1, [.. U16(60), .. U16(0), .. size, .. U16(flags), .. props]));
        await s.WriteAsync(Frame(3, 1, body));
        await s.WriteAsync(
            Frame(1, 0, [.. U16(10), .. U16(50), .. U16(200), .. Ss(""), .. U16(0), .. U16(0)])
        );
        using var cts = new CancellationTokenSource(TimeSpan.FromSeconds(5));
        try
        {
            while (true)
            {
                byte[] payload = await ReadFrameAsync(s, cts.Token);
                if (payload.Length >= 4 && payload[1] == 10 && payload[3] == 51)
                    break;
                if (payload.Length >= 4 && payload[1] == 10 && payload[3] == 50)
                    throw new InvalidOperationException(
                        "broker closed the raw publisher: " + Encoding.UTF8.GetString(payload[6..])
                    );
            }
        }
        catch (EndOfStreamException) { }
    }

    private static async Task<byte[]> ReadFrameAsync(Stream s, CancellationToken ct = default)
    {
        byte[] header = new byte[7];
        await s.ReadExactlyAsync(header, ct);
        int size = (int)BinaryPrimitives.ReadUInt32BigEndian(header.AsSpan(3));
        byte[] payload = new byte[size + 1];
        await s.ReadExactlyAsync(payload, ct);
        return payload[..size];
    }

    private static byte[] Frame(byte type, ushort channel, byte[] payload) =>
        [type, .. U16(channel), .. U32((uint)payload.Length), .. payload, 0xCE];

    public static byte[] U16(ushort v) => [(byte)(v >> 8), (byte)v];

    public static byte[] U32(uint v) => [(byte)(v >> 24), (byte)(v >> 16), (byte)(v >> 8), (byte)v];

    private static byte[] Ss(string v) =>
        [(byte)Encoding.UTF8.GetByteCount(v), .. Encoding.UTF8.GetBytes(v)];

    /// <summary>A table with one key whose value is arrays nested <paramref name="depth"/> deep.</summary>
    public static byte[] NestedTable(int depth)
    {
        var bytes = new List<byte>(5 * depth + 8);
        bytes.AddRange(U32((uint)(2 + 5 * depth)));
        bytes.Add(1);
        bytes.Add((byte)'a');
        for (int level = depth; level >= 1; level--)
        {
            bytes.Add((byte)'A');
            bytes.AddRange(U32((uint)(5 * (level - 1))));
        }
        return [.. bytes];
    }
}

public class ReproTests
{
    private static CancellationToken Ct => TestContext.Current.CancellationToken;

    private static async Task<(AmqpConnection, AmqpChannel, string)> PlainQueueAsync(string prefix)
    {
        AmqpConnection conn = await AmqpConnection.ConnectAsync(Broker.Uri, Ct);
        AmqpChannel ch = await conn.OpenChannelAsync(Ct);
        string queue = Broker.Name(prefix);
        await ch.QueueDeclareAsync(queue, durable: true, cancellationToken: Ct);
        return (conn, ch, queue);
    }

    private static async Task DeleteQueueAsync(string queue)
    {
        await using AmqpConnection conn = await AmqpConnection.ConnectAsync(
            Broker.Uri,
            CancellationToken.None
        );
        AmqpChannel ch = await conn.OpenChannelAsync(CancellationToken.None);
        await ch.QueueDeleteAsync(queue, cancellationToken: CancellationToken.None);
    }

    [Fact] // README: "Thus a bad message cannot loop forever"
    public async Task Parse_failure_inside_the_handler_does_not_requeue_forever()
    {
        await using AmqpClient client = await Clients.StartAsync();
        AmqpQueue queue = await client.TempQueueAsync();
        int deliveries = 0;
        await queue.SubscribeAsync(msg =>
        {
            Interlocked.Increment(ref deliveries);
            msg.Parse<Order>();
            return Task.CompletedTask;
        });
        AmqpChannel ch = await client.Connection!.OpenChannelAsync(Ct);
        await ch.BasicPublishAsync(
            "{not json"u8.ToArray(),
            "",
            queue.Name,
            new Properties { ContentType = "application/json" },
            cancellationToken: Ct
        );
        await Task.Delay(1000, Ct);
        Assert.True(deliveries <= 2, $"delivered {deliveries} times in 1 s");
    }

    [Fact]
    public async Task Millisecond_timestamp_from_another_publisher_does_not_kill_the_connection()
    {
        (AmqpConnection conn, AmqpChannel ch, string queue) = await PlainQueueAsync("ts");
        try
        {
            byte[] ts = new byte[8];
            BinaryPrimitives.WriteUInt64BigEndian(ts, 1_700_000_000_000);
            await RawPublisher.PublishAsync(queue, 0x0040, ts, "x"u8.ToArray());
            Exception? error = await Record.ExceptionAsync(async () =>
                await ch.BasicGetAsync(queue, true, Ct)
            );
            await Task.Delay(300, Ct);
            Assert.False(
                conn.IsClosed,
                $"connection closed; get threw {error?.GetType().Name}: {error?.Message}"
            );
        }
        finally
        {
            await conn.DisposeAsync();
            await DeleteQueueAsync(queue);
        }
    }

    [Fact]
    public async Task Millisecond_timestamp_does_not_put_a_subscriber_in_a_reconnect_loop()
    {
        string queue = Broker.Name("tsloop");
        int connects = 0;
        int handled = 0;
        await using AmqpClient client = await Clients.StartAsync(
            options: Clients.Fast(
                new ClientOptions
                {
                    OnConnected = _ =>
                    {
                        Interlocked.Increment(ref connects);
                        return Task.CompletedTask;
                    },
                }
            )
        );
        try
        {
            AmqpQueue q = await client.QueueAsync(queue, cancellationToken: Ct);
            await q.SubscribeAsync(_ =>
            {
                Interlocked.Increment(ref handled);
                return Task.CompletedTask;
            });
            byte[] ts = new byte[8];
            BinaryPrimitives.WriteUInt64BigEndian(ts, 1_700_000_000_000);
            await RawPublisher.PublishAsync(queue, 0x0040, ts, "x"u8.ToArray());
            await Task.Delay(3000, Ct);
            Assert.True(
                connects <= 1 && handled == 1,
                $"connected {connects} times, handler ran {handled} times in 3 s"
            );
        }
        finally
        {
            await client.StopAsync();
            await DeleteQueueAsync(queue);
        }
    }

    private static int Depth =>
        int.Parse(
            Environment.GetEnvironmentVariable("NEST_DEPTH") ?? "100",
            CultureInfo.InvariantCulture
        );

    [Fact]
    public async Task Unit_deeply_nested_header_arrays_do_not_overflow_the_stack()
    {
        int depth = Depth;
        byte[] table = RawPublisher.NestedTable(depth);
        Exception? error = await Task.Run(() =>
            Record.Exception(() =>
            {
                var reader = new WireReader(table);
                reader.ReadTable();
            })
        );
        Assert.True(
            error is null or FormatException,
            $"depth {depth}: {error?.GetType().Name}: {error?.Message}"
        );
    }

    [Fact]
    public async Task EndToEnd_deeply_nested_headers_from_another_publisher()
    {
        int depth = Depth;
        (AmqpConnection conn, AmqpChannel ch, string queue) = await PlainQueueAsync("nest");
        try
        {
            await RawPublisher.PublishAsync(
                queue,
                0x2000,
                RawPublisher.NestedTable(depth),
                "x"u8.ToArray()
            );
            uint stored = (
                await ch.QueueDeclareAsync(queue, passive: true, cancellationToken: Ct)
            ).MessageCount;
            Assert.Equal(1u, stored); // the broker accepted and kept it
            Exception? error = await Record.ExceptionAsync(async () =>
                await ch.BasicGetAsync(queue, true, Ct)
            );
            await Task.Delay(300, Ct);
            Assert.False(conn.IsClosed, $"closed: {error?.GetType().Name}: {error?.Message}");
        }
        finally
        {
            await conn.DisposeAsync();
            await DeleteQueueAsync(queue);
        }
    }

    [Fact]
    public async Task Subscription_recovers_when_the_broker_closes_only_its_channel()
    {
        await using AmqpClient client = await Clients.StartAsync(options: Clients.Fast());
        AmqpQueue queue = await client.TempQueueAsync();
        int handled = 0;
        TaskCompletionSource second = Wait.Signal();
        Subscription sub = await queue.SubscribeAsync(async msg =>
        {
            if (Interlocked.Increment(ref handled) == 1)
            {
                // Stand-in for any broker-initiated channel close, such as a consumer timeout
                try
                {
                    await msg.Channel.QueueDeclareAsync(Broker.Name("missing"), passive: true);
                }
                catch (ChannelClosedException) { }
            }
            else
            {
                second.TrySetResult();
            }
        });
        await queue.PublishAsync("one");
        await Wait.UntilAsync(() => Volatile.Read(ref handled) >= 1, "the first delivery");
        await Task.WhenAny(second.Task, Task.Delay(5000, Ct));
        Assert.True(
            second.Task.IsCompleted,
            $"no redelivery in 5 s: handled={handled}, IsConnected={client.IsConnected}, "
                + $"IsStopped={sub.IsStopped}, ConsumerTag={sub.ConsumerTag}"
        );
    }

    [Fact]
    public async Task CancelAsync_from_inside_the_handler_does_not_deadlock()
    {
        await using AmqpClient client = await Clients.StartAsync();
        AmqpQueue queue = await client.TempQueueAsync();
        Subscription? sub = null;
        TaskCompletionSource cancelled = Wait.Signal();
        sub = await queue.SubscribeAsync(async _ =>
        {
            await sub!.CancelAsync();
            cancelled.TrySetResult();
        });
        await queue.PublishAsync("stop");
        await Task.WhenAny(cancelled.Task, Task.Delay(5000, Ct));
        Assert.True(cancelled.Task.IsCompleted, "CancelAsync did not return within 5 s");
    }

    [Fact]
    public async Task StopAsync_lets_a_running_handler_ack_its_message()
    {
        AmqpClient client = await Clients.StartAsync();
        string name = Broker.Name("stop");
        try
        {
            AmqpQueue queue = await client.QueueAsync(name, cancellationToken: Ct);
            TaskCompletionSource started = Wait.Signal();
            TaskCompletionSource gate = Wait.Signal();
            await queue.SubscribeAsync(async _ =>
            {
                started.TrySetResult();
                await gate.Task;
            });
            await queue.PublishAsync("work");
            await Wait.For(started.Task);
            Task stop = client.StopAsync();
            await Task.Delay(200, Ct);
            gate.TrySetResult();
            await Wait.For(stop);
            await Task.Delay(200, Ct);
            await using AmqpConnection check = await AmqpConnection.ConnectAsync(Broker.Uri, Ct);
            AmqpChannel ch = await check.OpenChannelAsync(Ct);
            uint left = (
                await ch.QueueDeclareAsync(name, passive: true, cancellationToken: Ct)
            ).MessageCount;
            Assert.Equal(0u, left);
        }
        finally
        {
            await client.DisposeAsync();
            await DeleteQueueAsync(name);
        }
    }

    [Fact]
    public async Task StartAsync_can_be_retried_after_a_cancelled_first_attempt()
    {
        await using var client = new AmqpClient(Broker.Uri);
        await Assert.ThrowsAnyAsync<Exception>(() =>
            client.StartAsync(new CancellationToken(true))
        );
        await client.StartAsync(Ct);
        Assert.True(client.IsConnected);
    }

    [Fact]
    public async Task Rpc_reply_cannot_be_forged_by_a_party_that_saw_an_earlier_request()
    {
        string thumbs = Broker.Name("thumbs");
        string authz = Broker.Name("authz");
        await using AmqpClient client = await Clients.StartAsync();
        await using AmqpClient server = await Clients.StartAsync();
        try
        {
            await server.RpcServerAsync<string, string>(
                authz,
                async _ =>
                {
                    await Task.Delay(500);
                    return "real";
                },
                cancellationToken: Ct
            );
            // The attacker serves one queue and so sees one request from the victim
            await using AmqpConnection evil = await AmqpConnection.ConnectAsync(Broker.Uri, Ct);
            AmqpChannel ech = await evil.OpenChannelAsync(Ct);
            await ech.QueueDeclareAsync(thumbs, durable: true, cancellationToken: Ct);
            AmqpConsumer consumer = await ech.BasicConsumeAsync(
                thumbs,
                noAck: true,
                cancellationToken: Ct
            );
            Task<Message> first = client.RpcCallAsync(thumbs, "hello", TimeSpan.FromSeconds(5));
            Message seen = await consumer.Reader.ReadAsync(Ct);
            string replyTo = seen.Properties.ReplyTo!;
            string seenId = seen.Properties.CorrelationId!;
            // The next value of a decimal or a hex counter, and a replay of the seen ID
            var guesses = new List<string> { seenId };
            if (long.TryParse(seenId, CultureInfo.InvariantCulture, out long id))
                guesses.Add((id + 1).ToString(CultureInfo.InvariantCulture));
            if (
                BigInteger.TryParse(
                    "0" + seenId,
                    NumberStyles.HexNumber,
                    CultureInfo.InvariantCulture,
                    out BigInteger hex
                )
            )
                guesses.Add(
                    (hex + 1).ToString("x" + seenId.Length, CultureInfo.InvariantCulture)[
                        ^seenId.Length..
                    ]
                );
            await ech.BasicPublishAsync(
                "thumb"u8.ToArray(),
                "",
                replyTo,
                new Properties { CorrelationId = seen.Properties.CorrelationId },
                cancellationToken: Ct
            );
            await first;

            Task<Message> call = client.RpcCallAsync(authz, "may I?", TimeSpan.FromSeconds(5));
            await Task.Delay(100, Ct);
            foreach (string guess in guesses)
                await ech.BasicPublishAsync(
                    "forged"u8.ToArray(),
                    "",
                    replyTo,
                    new Properties { CorrelationId = guess },
                    cancellationToken: Ct
                );
            Message reply = await call;
            Assert.True(
                !reply.BodyString.Contains("forged", StringComparison.Ordinal),
                $"the call to authz returned '{reply.BodyString}' "
                    + $"(reply-to {replyTo}, first correlation id {seenId})"
            );
        }
        finally
        {
            await server.StopAsync();
            await client.StopAsync();
            await DeleteQueueAsync(thumbs);
            await DeleteQueueAsync(authz);
        }
    }

    [Fact]
    public async Task Header_value_that_cannot_be_encoded_fails_the_publish_but_not_the_connection()
    {
        (AmqpConnection conn, AmqpChannel ch, string queue) = await PlainQueueAsync("dec");
        try
        {
            var props = new Properties
            {
                Headers = new Dictionary<string, object?> { ["d"] = decimal.MaxValue },
            };
            Exception? error = await Record.ExceptionAsync(async () =>
                await ch.BasicPublishAsync("x"u8.ToArray(), "", queue, props, cancellationToken: Ct)
            );
            await Task.Delay(500, Ct);
            Assert.False(
                conn.IsClosed,
                $"connection closed after publish threw {error?.GetType().Name}: {error?.Message}"
            );
            Assert.NotNull(error);
        }
        finally
        {
            await conn.DisposeAsync();
            await DeleteQueueAsync(queue);
        }
    }

    [Fact]
    public async Task Cancelling_one_declare_does_not_fail_another_callers_declare()
    {
        string a = Broker.Name("a");
        string b = Broker.Name("b");
        await using var proxy = new TcpProxy();
        await using AmqpClient client = await Clients.StartAsync(proxy.Uri());
        try
        {
            proxy.Freeze();
            using var cts = new CancellationTokenSource();
            Task declareA = client.QueueAsync(a, cancellationToken: cts.Token);
            await Task.Delay(100, Ct);
            Task declareB = client.QueueAsync(b, cancellationToken: Ct);
            await Task.Delay(100, Ct);
            await cts.CancelAsync();
            await Task.Delay(100, Ct);
            proxy.Unfreeze();
            await Assert.ThrowsAnyAsync<OperationCanceledException>(() => declareA);
            Exception? error = await Record.ExceptionAsync(() => Wait.For(declareB));
            Assert.True(
                error is null,
                $"the other caller got {error?.GetType().Name}: {error?.Message}"
            );
        }
        finally
        {
            await client.StopAsync();
            try
            {
                await DeleteQueueAsync(a);
                await DeleteQueueAsync(b);
            }
            catch (AmqpException) { }
        }
    }

    [Fact]
    public async Task Queues_the_broker_auto_deleted_are_not_declared_again_after_a_reconnect()
    {
        await using var proxy = new TcpProxy();
        int connects = 0;
        await using AmqpClient client = await Clients.StartAsync(
            proxy.Uri(),
            Clients.Fast(
                new ClientOptions
                {
                    OnConnected = _ =>
                    {
                        Interlocked.Increment(ref connects);
                        return Task.CompletedTask;
                    },
                }
            )
        );
        var queues = new List<AmqpQueue>();
        var before = new List<string>();
        for (int i = 0; i < 5; i++)
        {
            AmqpQueue q = await client.QueueAsync("", cancellationToken: Ct); // auto-delete
            Subscription sub = await q.SubscribeAsync(_ => Task.CompletedTask);
            await sub.CancelAsync(); // last consumer gone: the broker deletes the queue
            queues.Add(q);
            before.Add(q.Name);
        }
        await Wait.UntilAsync(
            async () => await Mgmt.QueueAsync(before[^1]) is null,
            "the broker to auto-delete the queues"
        );
        proxy.Cut();
        await Wait.UntilAsync(() => Volatile.Read(ref connects) >= 2, "the reconnect");
        int recreated = 0;
        foreach (AmqpQueue q in queues)
            if (await Mgmt.QueueAsync(q.Name) is not null)
                recreated++;
        Assert.True(
            recreated == 0,
            $"{recreated} of 5 deleted queues exist again after the reconnect"
        );
    }
}
