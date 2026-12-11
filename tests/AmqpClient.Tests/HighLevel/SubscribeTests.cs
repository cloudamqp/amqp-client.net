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
    public async Task SubscribeAsync_on_a_queue_throws_for_a_null_handler()
    {
        await using var client = await Clients.StartAsync();
        var queue = await client.TempQueueAsync();

        await Assert.ThrowsAsync<ArgumentNullException>(() =>
            queue.SubscribeAsync(null!, cancellationToken: Wait.Ct)
        );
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
            new SubscribeOptions
            {
                OnError = (_, e) =>
                {
                    errors.Enqueue(e);
                    return Task.CompletedTask;
                },
            },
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
    public async Task The_message_is_rejected_after_the_task_of_OnError_is_done()
    {
        await using var client = await Clients.StartAsync();
        var queue = await client.TempQueueAsync();
        var reported = Wait.Signal<Message>();
        var release = Wait.Signal();
        await queue.SubscribeAsync(
            _ => throw new InvalidOperationException("boom"),
            new SubscribeOptions
            {
                RequeueOnReject = false,
                OnError = async (m, _) =>
                {
                    reported.TrySetResult(m);
                    await release.Task;
                },
            },
            Wait.Ct
        );

        await queue.PublishAsync("bad", cancellationToken: Wait.Ct);
        Message message = await Wait.For(reported.Task);
        await Task.Delay(200, Wait.Ct);
        Assert.False(message.IsSettled, "The message was rejected while OnError was running");
        release.TrySetResult();

        await Wait.UntilAsync(() => message.IsSettled, "the reject");
    }

    [Fact]
    public async Task A_handler_that_keeps_throwing_gets_the_message_twice_before_the_dead_letter()
    {
        await using var client = await Clients.StartAsync();
        var (queue, dlq) = await DeadLetteredQueueAsync(client);
        var seen = new ConcurrentQueue<bool>();
        await queue.SubscribeAsync(
            m =>
            {
                seen.Enqueue(m.Redelivered);
                throw new InvalidOperationException("poison");
            },
            cancellationToken: Wait.Ct
        );

        await queue.PublishAsync("poison", cancellationToken: Wait.Ct);

        Assert.Equal("poison", (await GetEventuallyAsync(dlq)).BodyString);
        Assert.Equal([false, true], seen.ToArray());
    }

    [Fact]
    public async Task A_Parse_failure_in_the_handler_dead_letters_the_message_without_requeue()
    {
        await using var client = await Clients.StartAsync();
        var (queue, dlq) = await DeadLetteredQueueAsync(client);
        int calls = 0;
        var errors = new ConcurrentQueue<Exception>();
        await queue.SubscribeAsync(
            m =>
            {
                Interlocked.Increment(ref calls);
                m.Parse<Order>();
                return Task.CompletedTask;
            },
            new SubscribeOptions
            {
                OnError = (_, e) =>
                {
                    errors.Enqueue(e);
                    return Task.CompletedTask;
                },
            },
            Wait.Ct
        );

        await queue.PublishAsync(
            "{not json"u8.ToArray(),
            new MessageProperties { ContentType = "application/json" },
            cancellationToken: Wait.Ct
        );

        Assert.Equal("{not json", (await GetEventuallyAsync(dlq)).BodyString);
        Assert.Equal(1, Volatile.Read(ref calls));
        Assert.IsType<MessageDecodeException>(Assert.Single(errors));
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
            new SubscribeOptions
            {
                OnError = (_, e) =>
                {
                    errors.Enqueue(e);
                    return Task.CompletedTask;
                },
            },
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
                OnError = (m, e) =>
                {
                    reported.TrySetResult((m, e));
                    return Task.CompletedTask;
                },
            },
            Wait.Ct
        );

        await queue.PublishAsync("bad", cancellationToken: Wait.Ct);
        var (message, error) = await Wait.For(reported.Task);

        Assert.Equal("bad", message.BodyString);
        Assert.Same(boom, error);
    }

    [Fact]
    public async Task Undecodable_properties_are_rejected_and_reported_without_a_reconnect()
    {
        int connects = 0;
        await using var client = await Clients.StartAsync(
            options: Clients.Fast(
                new ClientOptions
                {
                    OnConnected = (_, _) =>
                    {
                        Interlocked.Increment(ref connects);
                        return Task.CompletedTask;
                    },
                }
            )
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
            new SubscribeOptions
            {
                OnError = (m, e) =>
                {
                    errors.Enqueue((m, e));
                    return Task.CompletedTask;
                },
            },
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
            async () => await Mgmt.UnackedAsync(queue.Name) == 5,
            "five unacked messages"
        );

        Task cancel = subscription.CancelAsync();
        await Task.Delay(100, Wait.Ct);
        Assert.False(cancel.IsCompleted);
        release.SetResult();
        await Wait.For(cancel);

        Assert.True(subscription.IsStopped);
        Assert.Equal(1, Volatile.Read(ref calls));
        await Wait.UntilAsync(
            async () => (await client.PassiveDeclareAsync(queue.Name)).MessageCount == 4,
            "the broker to requeue the 4 other messages"
        );
        Assert.Equal(4u, await queue.PurgeAsync(Wait.Ct));
        await Wait.For(subscription.Completion);
    }

    [Fact]
    public async Task CancelAsync_from_inside_the_handler_does_not_deadlock()
    {
        await using var client = await Clients.StartAsync();
        var queue = await client.TempQueueAsync();
        int calls = 0;
        var subscribed = Wait.Signal<Subscription>();
        var cancelled = Wait.Signal();
        var subscription = await queue.SubscribeAsync(
            async _ =>
            {
                Interlocked.Increment(ref calls);
                await (await subscribed.Task).CancelAsync();
                cancelled.TrySetResult();
            },
            cancellationToken: Wait.Ct
        );
        subscribed.SetResult(subscription);
        for (int i = 0; i < 2; i++)
            await queue.PublishAsync(i, cancellationToken: Wait.Ct);

        await Wait.For(cancelled.Task);
        await Wait.For(subscription.Completion);

        Assert.Equal(1, Volatile.Read(ref calls));
        await Wait.UntilAsync(
            async () => (await client.PassiveDeclareAsync(queue.Name)).MessageCount == 1,
            "the broker to requeue the other message"
        );
        Assert.Equal(1u, await queue.PurgeAsync(Wait.Ct));
    }

    [Fact]
    public async Task DisposeAsync_from_handlers_on_two_workers_does_not_deadlock()
    {
        await using var client = await Clients.StartAsync();
        var queue = await client.TempQueueAsync();
        int running = 0;
        var subscribed = Wait.Signal<Subscription>();
        var both = Wait.Signal();
        var subscription = await queue.SubscribeAsync(
            async _ =>
            {
                if (Interlocked.Increment(ref running) == 2)
                    both.TrySetResult();
                await both.Task.WaitAsync(Wait.Timeout, Wait.Ct);
                await (await subscribed.Task).DisposeAsync();
            },
            new SubscribeOptions { Workers = 2 },
            Wait.Ct
        );
        subscribed.SetResult(subscription);
        for (int i = 0; i < 2; i++)
            await queue.PublishAsync(i, cancellationToken: Wait.Ct);

        await Wait.For(subscription.Completion);

        Assert.Equal(0u, await queue.PurgeAsync(Wait.Ct));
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
    public async Task A_broker_cancel_that_nobody_reads_leaves_no_unobserved_exception()
    {
        await using var names = new Names();
        string name = names.Queue("unread-cancel");

        List<Exception> unobserved = await Unobserved.CollectAsync(async () =>
        {
            await using var client = await Clients.StartAsync();
            var queue = await client.QueueAsync(name, cancellationToken: Wait.Ct);
            var subscription = await queue.SubscribeAsync(
                _ => Task.CompletedTask,
                cancellationToken: Wait.Ct
            );
            await Mgmt.DeleteQueueAsync(name);
            await Wait.UntilAsync(() => subscription.IsStopped, "the subscription to stop");
        });

        Assert.DoesNotContain(unobserved, e => e.Message.Contains(name, StringComparison.Ordinal));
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

    [Fact]
    public async Task Automatic_stream_offset_tracking_with_a_prefetch_above_one_warns_once()
    {
        await using var names = new Names();
        int warnings = 0;
        await using var client = await Clients.StartAsync(
            options: new ClientOptions
            {
                Logger = new LogHook("StreamOffsetTrackingPrefetch", () =>
                    Interlocked.Increment(ref warnings)
                ),
            }
        );
        var queue = await client.QueueAsync(
            names.Queue("stream"),
            new QueueOptions
            {
                Arguments = new Dictionary<string, object?> { ["x-queue-type"] = "stream" },
            },
            Wait.Ct
        );
        int handled = 0;
        Task Handler(Message _)
        {
            Interlocked.Increment(ref handled);
            return Task.CompletedTask;
        }
        await queue.SubscribeAsync(
            Handler,
            new SubscribeOptions { ConsumerTag = "prefetch-1", Prefetch = 1 },
            Wait.Ct
        );
        await queue.SubscribeAsync(
            Handler,
            new SubscribeOptions
            {
                Arguments = new Dictionary<string, object?> { ["x-stream-offset"] = "next" },
            },
            Wait.Ct
        );
        await queue.SubscribeAsync(
            Handler,
            new SubscribeOptions { ConsumerTag = "prefetch-20" },
            Wait.Ct
        );

        await queue.PublishAsync("one", cancellationToken: Wait.Ct);
        await queue.PublishAsync("two", cancellationToken: Wait.Ct);
        await Wait.UntilAsync(() => Volatile.Read(ref handled) == 6, "both messages 3 times");

        Assert.Equal(1, Volatile.Read(ref warnings));
    }
}
