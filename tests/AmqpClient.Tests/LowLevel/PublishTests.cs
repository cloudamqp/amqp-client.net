using System.Buffers;
using System.Collections.Concurrent;
using System.Text;
using CloudAMQP.Amqp.Tests.Support;
using CloudAMQP.Amqp.Tests.Unit;
using Xunit;

namespace CloudAMQP.Amqp.Tests.LowLevel;

public class PublishTests : LowLevelTest
{
    [Fact]
    public async Task Empty_body_round_trips()
    {
        AmqpChannel ch = await OpenChannelAsync();
        string queue = await TempQueueAsync(ch);

        await PublishConfirmedAsync(ch, "", queue, []);

        Message? msg = await ch.BasicGetAsync(queue, true, Ct);
        Assert.NotNull(msg);
        Assert.Equal(0, msg.Body.Length);
    }

    [Theory]
    [InlineData(1, -1)]
    [InlineData(1, 0)]
    [InlineData(1, 1)]
    [InlineData(2, 0)]
    [InlineData(3, 17)]
    public async Task Body_around_frame_boundaries_round_trips(int frames, int extra)
    {
        AmqpChannel ch = await OpenChannelAsync();
        string queue = await TempQueueAsync(ch);
        byte[] body = RandomBytes(frames * (ch.Connection.FrameMax - 8) + extra);

        await PublishConfirmedAsync(ch, "", queue, body);

        Message? msg = await ch.BasicGetAsync(queue, true, Ct);
        Assert.Equal(body, msg!.Body.ToArray());
    }

    [Fact]
    public async Task Multi_megabyte_body_round_trips_through_get_and_consume()
    {
        AmqpChannel ch = await OpenChannelAsync();
        string queue = await TempQueueAsync(ch);
        byte[] body = RandomBytes(8 * 1024 * 1024 + 3);

        await PublishConfirmedAsync(ch, "", queue, body);
        await PublishConfirmedAsync(ch, "", queue, body);

        Message? got = await ch.BasicGetAsync(queue, true, Ct);
        Assert.True(body.AsSpan().SequenceEqual(got!.Body.Span));
        AmqpConsumer consumer = await ch.BasicConsumeAsync(
            queue,
            noAck: true,
            cancellationToken: Ct
        );
        Message consumed = await consumer.Reader.ReadAsync(Ct);
        Assert.True(body.AsSpan().SequenceEqual(consumed.Body.Span));
    }

    [Fact]
    public async Task All_properties_round_trip_through_the_broker()
    {
        AmqpChannel ch = await OpenChannelAsync();
        string queue = await TempQueueAsync(ch);
        var sent = new MessageProperties
        {
            ContentType = "application/json",
            ContentEncoding = "gzip",
            Headers = new Dictionary<string, object?> { ["h"] = "v" },
            DeliveryMode = 2,
            Priority = 7,
            CorrelationId = "corr-1",
            ReplyTo = "reply-queue",
            Expiration = "60000",
            MessageId = "msg-1",
            Timestamp = DateTimeOffset.FromUnixTimeSeconds(1_700_000_000),
            Type = "order.created",
            UserId = Options.User,
            AppId = "tests",
        };

        await PublishConfirmedAsync(ch, "", queue, "{}"u8.ToArray(), sent);

        MessageProperties got = (await ch.BasicGetAsync(queue, true, Ct))!.Properties;
        Assert.Equal(sent.ContentType, got.ContentType);
        Assert.Equal(sent.ContentEncoding, got.ContentEncoding);
        Assert.Equal("v", got.Headers!["h"]);
        Assert.Equal(sent.DeliveryMode, got.DeliveryMode);
        Assert.True(got.Persistent);
        Assert.Equal(sent.Priority, got.Priority);
        Assert.Equal(sent.CorrelationId, got.CorrelationId);
        Assert.Equal(sent.ReplyTo, got.ReplyTo);
        Assert.Equal(sent.Expiration, got.Expiration);
        Assert.Equal(sent.MessageId, got.MessageId);
        Assert.Equal(sent.Timestamp, got.Timestamp);
        Assert.Equal(sent.Type, got.Type);
        Assert.Equal(sent.UserId, got.UserId);
        Assert.Equal(sent.AppId, got.AppId);
    }

    [Fact]
    public async Task No_properties_arrive_as_empty_properties()
    {
        AmqpChannel ch = await OpenChannelAsync();
        string queue = await TempQueueAsync(ch);

        await PublishConfirmedAsync(ch, "", queue);

        MessageProperties got = (await ch.BasicGetAsync(queue, true, Ct))!.Properties;
        Assert.Equal(new MessageProperties(), got);
    }

    [Fact]
    public async Task Headers_with_nested_tables_and_arrays_round_trip()
    {
        AmqpChannel ch = await OpenChannelAsync();
        string queue = await TempQueueAsync(ch);
        var timestamp = DateTimeOffset.FromUnixTimeSeconds(1_700_000_000);
        var headers = new Dictionary<string, object?>
        {
            ["string"] = "text åäö",
            ["bool"] = true,
            ["sbyte"] = (sbyte)-5,
            ["byte"] = (byte)200,
            ["short"] = (short)-300,
            ["ushort"] = (ushort)60_000,
            ["int"] = -70_000,
            ["uint"] = 4_000_000_000u,
            ["long"] = long.MinValue,
            ["float"] = 1.5f,
            ["double"] = Math.PI,
            ["decimal"] = 12.345m,
            ["timestamp"] = timestamp,
            ["bytes"] = new byte[] { 0, 1, 255 },
            ["void"] = null,
            ["array"] = new object?[]
            {
                1,
                "two",
                null,
                new object?[] { 3L },
                new Dictionary<string, object?> { ["k"] = "v" },
            },
            ["table"] = new Dictionary<string, object?>
            {
                ["inner"] = new Dictionary<string, object?>
                {
                    ["deep"] = 42,
                    ["list"] = new object?[] { true, false },
                },
            },
        };

        await PublishConfirmedAsync(
            ch,
            "",
            queue,
            properties: new MessageProperties { Headers = headers }
        );

        IDictionary<string, object?> got = (await ch.BasicGetAsync(queue, true, Ct))!
            .Properties
            .Headers!;
        Assert.Equal(headers.Keys.Order(), got.Keys.Order());
        foreach (var (key, value) in headers)
            Assert.Equal(value, got[key]);
    }

    [Fact]
    public async Task Publish_to_an_existing_exchange_without_confirms_is_delivered()
    {
        AmqpChannel ch = await OpenChannelAsync();
        string queue = await TempQueueAsync(ch);
        AmqpConsumer consumer = await ch.BasicConsumeAsync(
            queue,
            noAck: true,
            cancellationToken: Ct
        );

        for (int i = 0; i < 100; i++)
            await ch.BasicPublishAsync(BitConverter.GetBytes(i), "", queue, cancellationToken: Ct);

        for (int i = 0; i < 100; i++)
            Assert.Equal(i, BitConverter.ToInt32((await consumer.Reader.ReadAsync(Ct)).Body.Span));
    }

    [Fact]
    public async Task Mandatory_publish_to_an_unroutable_key_is_returned_with_312()
    {
        AmqpChannel ch = await OpenChannelAsync();
        var returned = Signal<ReturnedMessage>();
        ch.MessageReturned += (r, _) =>
        {
            returned.TrySetResult(r);
            return Task.CompletedTask;
        };
        string key = Broker.Name("nowhere");

        await PublishConfirmedAsync(
            ch,
            "amq.direct",
            key,
            "lost"u8.ToArray(),
            new MessageProperties { MessageId = "m-1" }
        );
        await ch.BasicPublishAsync(
            "lost"u8.ToArray(),
            "amq.direct",
            key,
            mandatory: true,
            cancellationToken: Ct
        );

        ReturnedMessage r = await Within(returned.Task);
        Assert.Equal(312, r.ReplyCode);
        Assert.Equal("NO_ROUTE", r.ReplyText);
        Assert.Equal("amq.direct", r.Exchange);
        Assert.Equal(key, r.RoutingKey);
        Assert.Equal("lost", r.BodyString);
        Assert.Null(r.Properties.MessageId);
    }

    [Fact]
    public async Task Mandatory_confirmed_publish_that_is_returned_throws_PublishReturnedException()
    {
        AmqpChannel ch = await OpenChannelAsync();
        var returned = Signal<ReturnedMessage>();
        ch.MessageReturned += (r, _) =>
        {
            returned.TrySetResult(r);
            return Task.CompletedTask;
        };
        string key = Broker.Name("nowhere");

        var e = await Assert.ThrowsAsync<PublishReturnedException>(() =>
            ch.BasicPublishConfirmAsync(
                    "lost"u8.ToArray(),
                    "amq.direct",
                    key,
                    new MessageProperties { MessageId = "m-2" },
                    mandatory: true,
                    cancellationToken: Ct
                )
                .AsTask()
                .WaitAsync(Timeout, Ct)
        );

        Assert.Equal(312, e.ReplyCode);
        Assert.Equal("NO_ROUTE", e.ReplyText);
        Assert.Equal("amq.direct", e.Exchange);
        Assert.Equal(key, e.RoutingKey);
        Assert.True(returned.Task.IsCompleted, "The handler had not run when the call returned");
        Assert.Equal("m-2", (await returned.Task).Properties.MessageId);
        Assert.Equal(0, ch.UnconfirmedCount);
    }

    [Fact]
    public async Task The_confirm_does_not_return_before_the_MessageReturned_handler_is_done()
    {
        AmqpChannel ch = await OpenChannelAsync();
        using var confirmed = new ManualResetEventSlim();
        TaskCompletionSource<bool> overtaken = Signal<bool>();
        ch.MessageReturned += (_, _) =>
        {
            overtaken.TrySetResult(confirmed.Wait(TimeSpan.FromMilliseconds(200), Ct));
            return Task.CompletedTask;
        };

        await Assert.ThrowsAsync<PublishReturnedException>(() =>
            ch.BasicPublishConfirmAsync(
                    "m"u8.ToArray(),
                    "",
                    Broker.Name("nowhere"),
                    mandatory: true,
                    cancellationToken: Ct
                )
                .AsTask()
        );
        confirmed.Set();

        Assert.False(
            await Within(overtaken.Task),
            "BasicPublishConfirmAsync returned while the MessageReturned handler of the same "
                + "publish was still running"
        );
    }

    [Fact]
    public async Task The_confirm_waits_for_the_task_of_an_async_MessageReturned_handler()
    {
        AmqpChannel ch = await OpenChannelAsync();
        var handling = Signal<bool>();
        var release = Signal<bool>();
        ch.MessageReturned += async (_, token) =>
        {
            handling.TrySetResult(true);
            await release.Task.WaitAsync(token);
        };

        Task publish = ch.BasicPublishConfirmAsync(
                "m"u8.ToArray(),
                "",
                Broker.Name("nowhere"),
                mandatory: true,
                cancellationToken: Ct
            )
            .AsTask();
        await Within(handling.Task);
        await Task.WhenAny(publish, Task.Delay(200, Ct));
        Assert.False(
            publish.IsCompleted,
            "The confirm returned before the handler's task was done"
        );
        release.TrySetResult(true);

        await Assert.ThrowsAsync<PublishReturnedException>(() => Within(publish));
    }

    [Fact]
    public async Task WaitForConfirmsAsync_does_not_return_before_the_MessageReturned_handler_is_done()
    {
        AmqpChannel ch = await OpenChannelAsync();
        await ch.ConfirmSelectAsync(Ct);
        using var confirmed = new ManualResetEventSlim();
        TaskCompletionSource<bool> overtaken = Signal<bool>();
        ch.MessageReturned += (_, _) =>
        {
            overtaken.TrySetResult(confirmed.Wait(TimeSpan.FromMilliseconds(200), Ct));
            return Task.CompletedTask;
        };

        await ch.BasicPublishAsync(
            "m"u8.ToArray(),
            "",
            Broker.Name("nowhere"),
            mandatory: true,
            cancellationToken: Ct
        );
        Assert.True(await ch.WaitForConfirmsAsync(Ct));
        confirmed.Set();

        Assert.False(
            await Within(overtaken.Task),
            "WaitForConfirmsAsync returned while the MessageReturned handler was still running"
        );
    }

    [Fact]
    public async Task Of_mandatory_publishes_in_flight_only_returned_ones_fail_after_their_handler()
    {
        AmqpChannel ch = await OpenChannelAsync();
        string queue = await TempQueueAsync(ch);
        string shared = Broker.Name("nowhere");
        await ch.ConfirmSelectAsync(Ct);
        var handled = new ConcurrentDictionary<string, bool>();
        ch.MessageReturned += (r, _) =>
        {
            Thread.Sleep(10);
            handled[r.BodyString] = true;
            return Task.CompletedTask;
        };

        // Routable, unroutable with a routing key of its own, or unroutable with a routing key
        // that other publishes in flight have too, so the client cannot tell which one returned
        var publishes = Enumerable
            .Range(0, 60)
            .Select(i =>
                (
                    Body: $"{i}",
                    Key: (i % 3) switch
                    {
                        0 => queue,
                        1 => $"{shared}-{i}",
                        _ => shared,
                    }
                )
            )
            .ToList();
        var outcomes = await Within(
            Task.WhenAll(
                publishes.Select(async p =>
                {
                    Exception? error = null;
                    try
                    {
                        await ch.BasicPublishConfirmAsync(
                            Encoding.UTF8.GetBytes(p.Body),
                            "",
                            p.Key,
                            mandatory: true,
                            cancellationToken: Ct
                        );
                    }
                    catch (PublishReturnedException e)
                    {
                        error = e;
                    }
                    return (p.Key, Error: error, Handled: handled.ContainsKey(p.Body));
                })
            )
        );

        foreach (var (key, error, wasHandled) in outcomes)
        {
            if (key == queue)
            {
                Assert.Null(error);
            }
            else
            {
                Assert.True(wasHandled, $"The call for {key} returned before its handler ran");
                if (key != shared)
                    Assert.Equal(key, Assert.IsType<PublishReturnedException>(error).RoutingKey);
            }
        }
        Assert.Equal(20u, await MessageCountAsync(ch, queue));
    }

    [Fact]
    public async Task Returned_message_with_undecodable_properties_has_PropertiesError()
    {
        AmqpChannel ch = await OpenChannelAsync();
        var returned = Signal<ReturnedMessage>();
        ch.MessageReturned += (r, _) =>
        {
            returned.TrySetResult(r);
            return Task.CompletedTask;
        };
        byte[] frames = RawPublisher.PublishFrames(
            ch.Id,
            "amq.direct",
            Broker.Name("nowhere"),
            mandatory: true,
            RawPublisher.HeadersFlag | RawPublisher.DeliveryModeFlag,
            [.. RawPublisher.UndecodableHeaders, 2],
            "lost"u8.ToArray()
        );

        await ch.Connection.WriteAsync(frames, static (output, f) => output.Write(f), Ct);

        ReturnedMessage r = await Within(returned.Task);
        Assert.Equal(312, r.ReplyCode);
        Assert.IsType<FormatException>(r.PropertiesError?.InnerException);
        Assert.Equal(new MessageProperties { DeliveryMode = 2 }, r.Properties);
        Assert.Equal("lost", r.BodyString);
        Assert.False(ch.Connection.IsClosed, ch.Connection.CloseReason?.Message);
    }

    [Fact]
    public async Task Small_frame_max_splits_and_reassembles_a_large_body()
    {
        AmqpConnection conn = await ConnectAsync(Options with { FrameMax = 8192 });
        AmqpChannel ch = await conn.OpenChannelAsync(Ct);
        string queue = await TempQueueAsync(ch);
        byte[] body = RandomBytes(1024 * 1024);

        await PublishConfirmedAsync(ch, "", queue, body);

        Assert.Equal(8192, conn.FrameMax);
        AmqpConsumer consumer = await ch.BasicConsumeAsync(
            queue,
            noAck: true,
            cancellationToken: Ct
        );
        Message msg = await consumer.Reader.ReadAsync(Ct);
        Assert.True(body.AsSpan().SequenceEqual(msg.Body.Span));
    }

    [Fact]
    public async Task Properties_larger_than_frame_max_are_rejected_before_sending()
    {
        AmqpConnection conn = await ConnectAsync(Options with { FrameMax = 8192 });
        AmqpChannel ch = await conn.OpenChannelAsync(Ct);
        var props = new MessageProperties
        {
            Headers = new Dictionary<string, object?> { ["big"] = new string('x', 9000) },
        };

        await Assert.ThrowsAsync<ArgumentException>(() =>
            ch.BasicPublishAsync("m"u8.ToArray(), "", "q", props, cancellationToken: Ct).AsTask()
        );

        Assert.False(ch.IsClosed);
        await TempQueueAsync(ch);
    }

    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public async Task Decimal_header_that_does_not_fit_is_rejected_before_sending(bool confirmMode)
    {
        AmqpChannel ch = await OpenChannelAsync();
        string queue = await TempQueueAsync(ch);
        if (confirmMode)
            await ch.ConfirmSelectAsync(Ct);
        var props = new MessageProperties
        {
            Headers = new Dictionary<string, object?> { ["d"] = 1m / 3m },
        };

        await Assert.ThrowsAsync<ArgumentOutOfRangeException>(() =>
            ch.BasicPublishAsync("m"u8.ToArray(), "", queue, props, cancellationToken: Ct).AsTask()
        );

        await ch.BasicPublishAsync("m"u8.ToArray(), "", queue, cancellationToken: Ct);
        if (confirmMode)
            Assert.True(await ch.WaitForConfirmsAsync(Ct));
        while (await MessageCountAsync(ch, queue) < 1)
            await Task.Delay(20, Ct);
        Assert.Equal(1u, await MessageCountAsync(ch, queue));
    }

    [Fact]
    public async Task Headers_nested_32_levels_deep_round_trip()
    {
        AmqpChannel ch = await OpenChannelAsync();
        string queue = await TempQueueAsync(ch);
        var props = new MessageProperties
        {
            Headers = new Dictionary<string, object?>
            {
                ["deep"] = FieldTableTests.Nested(32, "FA"),
            },
        };

        await PublishConfirmedAsync(ch, "", queue, properties: props);

        Message msg = (await ch.BasicGetAsync(queue, true, Ct))!;
        Assert.Null(msg.PropertiesError);
        object? value = msg.Properties.Headers!["deep"];
        for (int level = 1; level <= 32; level++)
            value =
                level % 2 == 0
                    ? Assert.IsType<Dictionary<string, object?>>(value)["t"]
                    : Assert.Single(Assert.IsType<object?[]>(value));
        Assert.Equal("x", value);
    }

    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public async Task Headers_nested_too_deep_are_rejected_before_sending(bool confirmMode)
    {
        AmqpChannel ch = await OpenChannelAsync();
        string queue = await TempQueueAsync(ch);
        if (confirmMode)
            await ch.ConfirmSelectAsync(Ct);
        var props = new MessageProperties
        {
            Headers = new Dictionary<string, object?>
            {
                ["deep"] = FieldTableTests.Nested(33, "FA"),
            },
        };

        await Assert.ThrowsAsync<ArgumentException>(() =>
            ch.BasicPublishAsync("m"u8.ToArray(), "", queue, props, cancellationToken: Ct).AsTask()
        );

        await ch.BasicPublishAsync("m"u8.ToArray(), "", queue, cancellationToken: Ct);
        if (confirmMode)
            Assert.True(await ch.WaitForConfirmsAsync(Ct));
        while (await MessageCountAsync(ch, queue) < 1)
            await Task.Delay(20, Ct);
        Assert.Equal(1u, await MessageCountAsync(ch, queue));
    }

    [Theory]
    [InlineData(1, 2, false)]
    [InlineData(1, 2, true)]
    [InlineData(2, 1, false)]
    [InlineData(2, 1, true)]
    public async Task Headers_that_change_between_sizing_and_writing_send_nothing(
        int sized,
        int written,
        bool confirmMode
    )
    {
        AmqpChannel ch = await OpenChannelAsync();
        string queue = await TempQueueAsync(ch);
        if (confirmMode)
            await ch.ConfirmSelectAsync(Ct);
        int pass = 0;
        IEnumerable<object?> Changing()
        {
            int count = pass++ == 0 ? sized : written;
            for (int i = 0; i < count; i++)
                yield return i;
        }
        var props = new MessageProperties
        {
            Headers = new Dictionary<string, object?> { ["a"] = Changing() },
        };

        await Assert.ThrowsAnyAsync<Exception>(() =>
            ch.BasicPublishAsync("m"u8.ToArray(), "", queue, props, cancellationToken: Ct).AsTask()
        );

        await ch.BasicPublishAsync("m"u8.ToArray(), "", queue, cancellationToken: Ct);
        if (confirmMode)
            Assert.True(await ch.WaitForConfirmsAsync(Ct));
        while (await MessageCountAsync(ch, queue) < 1)
            await Task.Delay(20, Ct);
        Assert.Equal(1u, await MessageCountAsync(ch, queue));
    }
}
