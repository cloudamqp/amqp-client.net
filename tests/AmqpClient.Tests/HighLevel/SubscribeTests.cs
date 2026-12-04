using System.Buffers.Binary;
using System.Collections.Concurrent;
using CloudAMQP.Amqp.Tests.Support;
using Xunit;

namespace CloudAMQP.Amqp.Tests.HighLevel;

public class SubscribeTests
{
    private static async Task<(AmqpQueue Queue, AmqpQueue DeadLetters)> DeadLetteredQueueAsync(
        AmqpClient client
    )
    {
        var dlq = await client.TempQueueAsync();
        var queue = await client.TempQueueAsync(
            new Dictionary<string, object?>
            {
                ["x-dead-letter-exchange"] = "",
                ["x-dead-letter-routing-key"] = dlq.Name,
            }
        );
        return (queue, dlq);
    }

    private static async Task<Message> GetEventuallyAsync(AmqpQueue queue)
    {
        Message? message = null;
        await Wait.UntilAsync(
            async () => (message = await queue.GetAsync(noAck: true, Wait.Ct)) is not null,
            $"a message on {queue.Name}"
        );
        return message!;
    }

    [Fact]
    public async Task A_handler_that_returns_acks_the_message()
    {
        await using var client = await Clients.StartAsync();
        var queue = await client.TempQueueAsync();
        var handled = Wait.Signal<Message>();
        var subscription = await queue.SubscribeAsync(
            m =>
            {
                handled.TrySetResult(m);
                return Task.CompletedTask;
            },
            cancellationToken: Wait.Ct
        );

        await queue.PublishAsync("hi", cancellationToken: Wait.Ct);
        var message = await Wait.For(handled.Task);
        await Wait.UntilAsync(() => message.IsSettled, "the ack");
        await Wait.For(subscription.CancelAsync());

        Assert.Equal("hi", message.BodyString);
        Assert.Null(await queue.GetAsync(noAck: true, Wait.Ct));
        await Wait.For(subscription.Completion);
    }

    [Fact]
    public async Task A_throwing_handler_requeues_and_the_subscription_keeps_running()
    {
        await using var client = await Clients.StartAsync();
        var queue = await client.TempQueueAsync();
        var seen = new ConcurrentQueue<(string Body, bool Redelivered)>();
        var errors = new ConcurrentQueue<Exception>();
        var second = Wait.Signal();
        await queue.SubscribeAsync(
            m =>
            {
                seen.Enqueue((m.BodyString, m.Redelivered));
                if (m.BodyString == "second")
                    second.TrySetResult();
                if (m.BodyString == "first" && !m.Redelivered)
                    throw new InvalidOperationException("fail once");
                return Task.CompletedTask;
            },
            new SubscribeOptions { OnError = (_, e) => errors.Enqueue(e) },
            Wait.Ct
        );

        await queue.PublishAsync("first", cancellationToken: Wait.Ct);
        await Wait.UntilAsync(() => seen.Count >= 2, "the redelivery");
        await queue.PublishAsync("second", cancellationToken: Wait.Ct);
        await Wait.For(second.Task);

        Assert.Equal([("first", false), ("first", true), ("second", false)], seen.ToArray());
        Assert.IsType<InvalidOperationException>(Assert.Single(errors));
    }

    [Fact]
    public async Task RequeueOnReject_false_dead_letters_a_failed_message()
    {
        await using var client = await Clients.StartAsync();
        var (queue, dlq) = await DeadLetteredQueueAsync(client);
        int calls = 0;
        await queue.SubscribeAsync(
            _ =>
            {
                Interlocked.Increment(ref calls);
                throw new InvalidOperationException("poison");
            },
            new SubscribeOptions { RequeueOnReject = false },
            Wait.Ct
        );

        await queue.PublishAsync("poison", cancellationToken: Wait.Ct);

        Assert.Equal("poison", (await GetEventuallyAsync(dlq)).BodyString);
        Assert.Equal(1, Volatile.Read(ref calls));
    }

    [Fact]
    public async Task A_handler_that_settles_the_message_itself_is_not_settled_twice()
    {
        await using var client = await Clients.StartAsync();
        var (queue, dlq) = await DeadLetteredQueueAsync(client);
        var done = new ConcurrentQueue<string>();
        var errors = new ConcurrentQueue<Exception>();
        var subscription = await queue.SubscribeAsync(
            async m =>
            {
                if (m.BodyString == "reject")
                    await m.RejectAsync(requeue: false);
                else
                    await m.AckAsync();
                done.Enqueue(m.BodyString);
            },
            new SubscribeOptions { OnError = (_, e) => errors.Enqueue(e) },
            Wait.Ct
        );

        foreach (string body in new[] { "ack", "reject", "ack again" })
            await queue.PublishAsync(body, cancellationToken: Wait.Ct);
        await Wait.UntilAsync(() => done.Count == 3, "three handled messages");
        await Wait.For(subscription.CancelAsync());

        Assert.Empty(errors);
        Assert.Equal("reject", (await GetEventuallyAsync(dlq)).BodyString);
        Assert.Null(await queue.GetAsync(noAck: true, Wait.Ct));
    }

    [Fact]
    public async Task Workers_run_handlers_concurrently()
    {
        const int Workers = 4;
        await using var client = await Clients.StartAsync();
        var queue = await client.TempQueueAsync();
        int running = 0;
        var allRunning = Wait.Signal();
        await queue.SubscribeAsync(
            async _ =>
            {
                if (Interlocked.Increment(ref running) == Workers)
                    allRunning.TrySetResult();
                await allRunning.Task.WaitAsync(Wait.Timeout, Wait.Ct);
            },
            new SubscribeOptions { Workers = Workers },
            Wait.Ct
        );

        for (int i = 0; i < Workers; i++)
            await queue.PublishAsync(i, cancellationToken: Wait.Ct);

        await Wait.For(allRunning.Task);
    }

    [Fact]
    public async Task Prefetch_limits_the_unacked_messages_in_flight()
    {
        await using var client = await Clients.StartAsync();
        var queue = await client.TempQueueAsync();
        int started = 0;
        var release = Wait.Signal();
        var subscription = await queue.SubscribeAsync(
            async _ =>
            {
                Interlocked.Increment(ref started);
                await release.Task.WaitAsync(Wait.Timeout, Wait.Ct);
            },
            new SubscribeOptions { Prefetch = 3, Workers = 10 },
            Wait.Ct
        );

        for (int i = 0; i < 10; i++)
            await queue.PublishAsync(i, cancellationToken: Wait.Ct);
        await Wait.UntilAsync(() => Volatile.Read(ref started) == 3, "three running handlers");
        await Task.Delay(300, Wait.Ct);
        Assert.Equal(3, Volatile.Read(ref started));

        release.SetResult();
        await Wait.UntilAsync(() => Volatile.Read(ref started) == 10, "every message handled");
        await subscription.CancelAsync();
    }

    [Fact]
    public async Task OnError_receives_the_message_and_the_exception()
    {
        await using var client = await Clients.StartAsync();
        var queue = await client.TempQueueAsync();
        var reported = Wait.Signal<(Message, Exception)>();
        var boom = new InvalidOperationException("boom");
        await queue.SubscribeAsync(
            _ => throw boom,
            new SubscribeOptions
            {
                RequeueOnReject = false,
                OnError = (m, e) => reported.TrySetResult((m, e)),
            },
            Wait.Ct
        );

        await queue.PublishAsync("bad", cancellationToken: Wait.Ct);
        var (message, error) = await Wait.For(reported.Task);

        Assert.Equal("bad", message.BodyString);
        Assert.Same(boom, error);
    }

    private static ClientOptions CountConnects(Action connected) =>
        Clients.Fast(
            new ClientOptions
            {
                OnConnected = _ =>
                {
                    connected();
                    return Task.CompletedTask;
                },
            }
        );

    [Fact]
    public async Task A_timestamp_in_milliseconds_from_another_publisher_reaches_the_handler()
    {
        int connects = 0;
        await using var client = await Clients.StartAsync(
            options: CountConnects(() => Interlocked.Increment(ref connects))
        );
        var queue = await client.TempQueueAsync();
        var handled = Wait.Signal<Message>();
        await queue.SubscribeAsync(
            m =>
            {
                handled.TrySetResult(m);
                return Task.CompletedTask;
            },
            cancellationToken: Wait.Ct
        );
        byte[] milliseconds = new byte[8];
        BinaryPrimitives.WriteInt64BigEndian(milliseconds, 1_700_000_000_000);

        await RawPublisher.PublishAsync(
            queue.Name,
            RawPublisher.TimestampFlag,
            milliseconds,
            "x"u8.ToArray(),
            Wait.Ct
        );

        var message = await Wait.For(handled.Task);
        Assert.Equal(
            DateTimeOffset.FromUnixTimeSeconds(253_402_300_799),
            message.Properties.Timestamp
        );
        Assert.Equal(1, Volatile.Read(ref connects));
    }

    [Fact]
    public async Task Undecodable_properties_are_rejected_and_reported_without_a_reconnect()
    {
        int connects = 0;
        await using var client = await Clients.StartAsync(
            options: CountConnects(() => Interlocked.Increment(ref connects))
        );
        var queue = await client.TempQueueAsync();
        var bodies = new ConcurrentQueue<string>();
        var errors = new ConcurrentQueue<(Message Message, Exception Error)>();
        var good = Wait.Signal();
        await queue.SubscribeAsync(
            m =>
            {
                bodies.Enqueue(m.BodyString);
                good.TrySetResult();
                return Task.CompletedTask;
            },
            new SubscribeOptions { OnError = (m, e) => errors.Enqueue((m, e)) },
            Wait.Ct
        );

        await RawPublisher.PublishAsync(
            queue.Name,
            RawPublisher.HeadersFlag,
            RawPublisher.UndecodableHeaders,
            "bad"u8.ToArray(),
            Wait.Ct
        );
        await queue.PublishAsync("good", cancellationToken: Wait.Ct);
        await Wait.For(good.Task);

        Assert.Equal(["good"], bodies);
        var reported = Assert.Single(errors);
        Assert.Equal("bad", reported.Message.BodyString);
        Assert.Same(reported.Message.PropertiesError, reported.Error);
        Assert.True(reported.Message.IsSettled);
        Assert.Equal(1, Volatile.Read(ref connects));
    }

    [Fact]
    public async Task Deeply_nested_headers_are_dead_lettered_and_reported_without_a_reconnect()
    {
        int connects = 0;
        await using var client = await Clients.StartAsync(
            options: CountConnects(() => Interlocked.Increment(ref connects))
        );
        var (queue, dlq) = await DeadLetteredQueueAsync(client);
        var bodies = new ConcurrentQueue<string>();
        var errors = new ConcurrentQueue<Exception>();
        var good = Wait.Signal();
        await queue.SubscribeAsync(
            m =>
            {
                bodies.Enqueue(m.BodyString);
                good.TrySetResult();
                return Task.CompletedTask;
            },
            new SubscribeOptions { OnError = (_, e) => errors.Enqueue(e) },
            Wait.Ct
        );

        await RawPublisher.PublishAsync(
            queue.Name,
            RawPublisher.HeadersFlag,
            RawPublisher.NestedHeaders(6000),
            "bad"u8.ToArray(),
            Wait.Ct
        );
        await queue.PublishAsync("good", cancellationToken: Wait.Ct);
        await Wait.For(good.Task);

        Assert.Equal(["good"], bodies);
        Assert.IsType<MessageDecodeException>(Assert.Single(errors));
        await Wait.UntilAsync(
            async () =>
                (await Mgmt.QueueAsync(dlq.Name))!.Value.GetProperty("messages_ready").GetInt32()
                == 1,
            "the dead-lettered message"
        );
        Assert.Equal(1, Volatile.Read(ref connects));
    }

    [Fact]
    public async Task CancelAsync_waits_for_the_running_handler_and_requeues_the_rest()
    {
        await using var client = await Clients.StartAsync();
        var queue = await client.TempQueueAsync();
        int calls = 0;
        var running = Wait.Signal();
        var release = Wait.Signal();
        var subscription = await queue.SubscribeAsync(
            async _ =>
            {
                Interlocked.Increment(ref calls);
                running.TrySetResult();
                await release.Task.WaitAsync(Wait.Timeout, Wait.Ct);
            },
            new SubscribeOptions { Prefetch = 10 },
            Wait.Ct
        );
        for (int i = 0; i < 5; i++)
            await queue.PublishAsync(i, cancellationToken: Wait.Ct);
        await Wait.For(running.Task);
        await Wait.UntilAsync(
            async () =>
                (await Mgmt.QueueAsync(queue.Name))!
                    .Value.GetProperty("messages_unacknowledged")
                    .GetInt32() == 5,
            "five unacked messages"
        );

        Task cancel = subscription.CancelAsync();
        await Task.Delay(100, Wait.Ct);
        Assert.False(cancel.IsCompleted);
        release.SetResult();
        await Wait.For(cancel);

        Assert.True(subscription.IsStopped);
        Assert.Equal(1, Volatile.Read(ref calls));
        Assert.Equal(4u, await queue.PurgeAsync(Wait.Ct));
        await Wait.For(subscription.Completion);
    }

    [Fact]
    public async Task A_broker_cancel_completes_the_subscription_with_ConsumerCancelledException()
    {
        await using var names = new Names();
        await using var client = await Clients.StartAsync();
        var queue = await client.QueueAsync(
            names.Queue("broker-cancel"),
            cancellationToken: Wait.Ct
        );
        var subscription = await queue.SubscribeAsync(
            _ => Task.CompletedTask,
            cancellationToken: Wait.Ct
        );
        Assert.NotNull(subscription.ConsumerTag);

        await Mgmt.DeleteQueueAsync(queue.Name);

        await Assert.ThrowsAsync<ConsumerCancelledException>(() =>
            Wait.For(subscription.Completion)
        );
        Assert.True(subscription.IsStopped);
        Assert.True(client.IsConnected);
    }

    [Fact]
    public async Task Parse_reads_json_and_strings_in_a_handler()
    {
        await using var client = await Clients.StartAsync();
        var queue = await client.TempQueueAsync();
        var orders = Wait.Signal<Order?>();
        var texts = Wait.Signal<string?>();
        await queue.SubscribeAsync(
            m =>
            {
                if (m.Properties.ContentType == "application/json")
                    orders.TrySetResult(m.Parse<Order>());
                else
                    texts.TrySetResult(m.Parse<string>());
                return Task.CompletedTask;
            },
            cancellationToken: Wait.Ct
        );

        await queue.PublishAsync(new Order(7, "Linus"), cancellationToken: Wait.Ct);
        await queue.PublishAsync("plain", cancellationToken: Wait.Ct);

        Assert.Equal(new Order(7, "Linus"), await Wait.For(orders.Task));
        Assert.Equal("plain", await Wait.For(texts.Task));
    }

    [Fact]
    public async Task Client_SubscribeAsync_by_name_consumes_a_queue_declared_elsewhere()
    {
        await using var names = new Names();
        string name = names.Queue("by-name");
        await using var declarer = await Clients.StartAsync();
        await declarer.QueueAsync(name, cancellationToken: Wait.Ct);
        await using var client = await Clients.StartAsync();
        var received = Wait.Signal<string>();
        await client.SubscribeAsync(
            name,
            m =>
            {
                received.TrySetResult(m.BodyString);
                return Task.CompletedTask;
            },
            cancellationToken: Wait.Ct
        );

        await declarer.PublishAsync("by name", "", name, cancellationToken: Wait.Ct);

        Assert.Equal("by name", await Wait.For(received.Task));
    }

    [Fact]
    public async Task Workers_below_one_throw()
    {
        await using var client = await Clients.StartAsync();
        var queue = await client.TempQueueAsync();

        await Assert.ThrowsAsync<ArgumentOutOfRangeException>(() =>
            queue.SubscribeAsync(
                _ => Task.CompletedTask,
                new SubscribeOptions { Workers = 0 },
                Wait.Ct
            )
        );
    }

    [Fact]
    public async Task A_throwing_OnError_does_not_stop_the_subscription()
    {
        await using var client = await Clients.StartAsync();
        var queue = await client.TempQueueAsync();
        var handled = Wait.Signal<string>();
        await queue.SubscribeAsync(
            m =>
            {
                if (m.BodyString == "bad")
                    throw new InvalidOperationException("boom");
                handled.TrySetResult(m.BodyString);
                return Task.CompletedTask;
            },
            new SubscribeOptions
            {
                RequeueOnReject = false,
                OnError = (_, _) => throw new InvalidOperationException("OnError failed"),
            },
            Wait.Ct
        );

        await queue.PublishAsync("bad", cancellationToken: Wait.Ct);
        await queue.PublishAsync("good", cancellationToken: Wait.Ct);

        Assert.Equal("good", await Wait.For(handled.Task));
    }
}
