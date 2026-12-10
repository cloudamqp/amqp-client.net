using CloudAMQP.Amqp.Tests.Support;
using Xunit;

namespace CloudAMQP.Amqp.Tests.HighLevel;

public class ConsumeTests
{
    private static async Task<uint> ReadyAsync(AmqpClient client, AmqpQueue queue) =>
        (await client.PassiveDeclareAsync(queue.Name)).MessageCount;

    [Fact]
    public async Task ConsumeAsync_reads_messages_that_are_acked_manually()
    {
        await using var client = await Clients.StartAsync();
        var queue = await client.TempQueueAsync();
        for (int i = 0; i < 3; i++)
            await queue.PublishAsync($"m{i}", cancellationToken: Wait.Ct);

        var bodies = new List<string>();
        using var timeout = CancellationTokenSource.CreateLinkedTokenSource(Wait.Ct);
        timeout.CancelAfter(Wait.Timeout);
        await foreach (Message message in queue.ConsumeAsync(cancellationToken: timeout.Token))
        {
            Assert.False(message.NoAck);
            bodies.Add(message.BodyString);
            await message.AckAsync(Wait.Ct);
            if (bodies.Count == 3)
                break;
        }

        Assert.Equal(["m0", "m1", "m2"], bodies);
        Assert.Null(await queue.GetAsync(noAck: true, Wait.Ct));
    }

    [Fact]
    public async Task Breaking_out_of_ConsumeAsync_requeues_unacked_messages()
    {
        await using var client = await Clients.StartAsync();
        var queue = await client.TempQueueAsync();
        for (int i = 0; i < 3; i++)
            await queue.PublishAsync($"m{i}", cancellationToken: Wait.Ct);

        using var timeout = CancellationTokenSource.CreateLinkedTokenSource(Wait.Ct);
        timeout.CancelAfter(Wait.Timeout);
        var options = new SubscribeOptions { Prefetch = 10 };
        await foreach (Message message in queue.ConsumeAsync(options, timeout.Token))
        {
            Assert.Equal("m0", message.BodyString);
            break;
        }

        Assert.Equal(0u, (await client.PassiveDeclareAsync(queue.Name)).ConsumerCount);
        await Wait.UntilAsync(
            async () => await ReadyAsync(client, queue) == 3,
            "three requeued messages"
        );
        var first = (await queue.GetAsync(noAck: true, Wait.Ct))!;
        Assert.Equal("m0", first.BodyString);
        Assert.True(first.Redelivered);
    }

    [Fact]
    public async Task Cancelling_the_token_ends_ConsumeAsync()
    {
        await using var client = await Clients.StartAsync();
        var queue = await client.TempQueueAsync();
        using var cts = CancellationTokenSource.CreateLinkedTokenSource(Wait.Ct);
        cts.CancelAfter(200);

        await Assert.ThrowsAnyAsync<OperationCanceledException>(async () =>
        {
            await foreach (Message _ in queue.ConsumeAsync(cancellationToken: cts.Token)) { }
        });
        Assert.Equal(0u, (await client.PassiveDeclareAsync(queue.Name)).ConsumerCount);
    }

    [Fact]
    public async Task ConsumeAsync_throws_when_the_broker_cancels_the_consumer()
    {
        await using var names = new Names();
        await using var client = await Clients.StartAsync();
        var queue = await client.QueueAsync(
            names.Queue("consume-deleted"),
            cancellationToken: Wait.Ct
        );
        await queue.PublishAsync("one", cancellationToken: Wait.Ct);

        using var timeout = CancellationTokenSource.CreateLinkedTokenSource(Wait.Ct);
        timeout.CancelAfter(Wait.Timeout);
        var received = new List<string>();
        var error = await Record.ExceptionAsync(async () =>
        {
            await foreach (Message message in queue.ConsumeAsync(cancellationToken: timeout.Token))
            {
                received.Add(message.BodyString);
                await message.AckAsync(Wait.Ct);
                await Mgmt.DeleteQueueAsync(queue.Name);
            }
        });

        Assert.Equal(["one"], received);
        Assert.IsType<ConsumerCancelledException>(error);
    }

    [Fact]
    public async Task ConsumeAsync_without_options_has_a_prefetch_of_20()
    {
        await using var client = await Clients.StartAsync();
        var queue = await client.TempQueueAsync();
        for (int i = 0; i < 25; i++)
            await queue.PublishAsync($"m{i}", cancellationToken: Wait.Ct);

        using var timeout = CancellationTokenSource.CreateLinkedTokenSource(Wait.Ct);
        timeout.CancelAfter(Wait.Timeout);
        await foreach (Message _ in queue.ConsumeAsync(cancellationToken: timeout.Token))
        {
            await Wait.UntilAsync(
                async () => await ReadyAsync(client, queue) == 5,
                "20 prefetched messages"
            );
            break;
        }
    }

    [Fact]
    public async Task ConsumeAsync_takes_the_prefetch_from_its_options()
    {
        await using var client = await Clients.StartAsync();
        var queue = await client.TempQueueAsync();
        for (int i = 0; i < 10; i++)
            await queue.PublishAsync($"m{i}", cancellationToken: Wait.Ct);

        using var timeout = CancellationTokenSource.CreateLinkedTokenSource(Wait.Ct);
        timeout.CancelAfter(Wait.Timeout);
        var options = new SubscribeOptions { Prefetch = 3 };
        await foreach (Message _ in queue.ConsumeAsync(options, timeout.Token))
        {
            await Wait.UntilAsync(
                async () => await ReadyAsync(client, queue) == 7,
                "3 prefetched messages"
            );
            break;
        }
    }

    [Fact]
    public async Task ConsumeAsync_uses_the_consumer_tag_of_its_options()
    {
        await using var client = await Clients.StartAsync();
        var queue = await client.TempQueueAsync();
        await queue.PublishAsync("one", cancellationToken: Wait.Ct);

        using var timeout = CancellationTokenSource.CreateLinkedTokenSource(Wait.Ct);
        timeout.CancelAfter(Wait.Timeout);
        var options = new SubscribeOptions { ConsumerTag = "reader" };
        string? tag = null;
        await foreach (Message message in queue.ConsumeAsync(options, timeout.Token))
        {
            tag = message.ConsumerTag;
            await message.AckAsync(Wait.Ct);
            break;
        }

        Assert.Equal("reader", tag);
    }

    [Fact]
    public async Task ConsumeAsync_with_Exclusive_makes_the_broker_refuse_a_second_consumer()
    {
        await using var client = await Clients.StartAsync();
        var queue = await client.TempQueueAsync();
        await queue.PublishAsync("one", cancellationToken: Wait.Ct);

        using var timeout = CancellationTokenSource.CreateLinkedTokenSource(Wait.Ct);
        timeout.CancelAfter(Wait.Timeout);
        var options = new SubscribeOptions { Exclusive = true };
        ChannelClosedException? refused = null;
        await foreach (Message message in queue.ConsumeAsync(options, timeout.Token))
        {
            refused = await Assert.ThrowsAsync<ChannelClosedException>(async () =>
            {
                await foreach (Message _ in queue.ConsumeAsync(options, timeout.Token)) { }
            });
            await message.AckAsync(Wait.Ct);
            break;
        }

        Assert.Equal(403, refused!.ReplyCode);
    }

    [Fact]
    public async Task ConsumeAsync_with_NoAck_reads_messages_that_need_no_ack()
    {
        await using var client = await Clients.StartAsync();
        var queue = await client.TempQueueAsync();
        await queue.PublishAsync("one", cancellationToken: Wait.Ct);

        using var timeout = CancellationTokenSource.CreateLinkedTokenSource(Wait.Ct);
        timeout.CancelAfter(Wait.Timeout);
        var options = new SubscribeOptions { NoAck = true };
        await foreach (Message message in queue.ConsumeAsync(options, timeout.Token))
        {
            Assert.True(message.NoAck);
            break;
        }

        Assert.Equal(0u, (await client.PassiveDeclareAsync(queue.Name)).ConsumerCount);
        Assert.Null(await queue.GetAsync(noAck: true, Wait.Ct));
    }

    [Fact]
    public async Task ConsumeAsync_on_a_stream_starts_at_the_x_stream_offset_of_its_options()
    {
        await using var names = new Names();
        await using var client = await Clients.StartAsync();
        var queue = await client.QueueAsync(
            names.Queue("consume-stream"),
            new QueueOptions
            {
                Arguments = new Dictionary<string, object?> { ["x-queue-type"] = "stream" },
            },
            Wait.Ct
        );
        for (int i = 0; i < 3; i++)
            await queue.PublishAsync($"m{i}", cancellationToken: Wait.Ct);
        async Task<List<(string Body, object? Offset)>> ReadAsync(object? offset, int count)
        {
            var read = new List<(string Body, object? Offset)>();
            using var timeout = CancellationTokenSource.CreateLinkedTokenSource(Wait.Ct);
            timeout.CancelAfter(Wait.Timeout);
            var options = new SubscribeOptions
            {
                Arguments = new Dictionary<string, object?> { ["x-stream-offset"] = offset },
            };
            await foreach (Message message in queue.ConsumeAsync(options, timeout.Token))
            {
                read.Add((message.BodyString, message.Properties.Headers!["x-stream-offset"]));
                await message.AckAsync(Wait.Ct);
                if (read.Count == count)
                    break;
            }
            return read;
        }

        var fromFirst = await ReadAsync("first", 3);
        var fromOffset = await ReadAsync(fromFirst[1].Offset, 2);

        Assert.Equal(["m0", "m1", "m2"], fromFirst.Select(m => m.Body));
        Assert.Equal(["m1", "m2"], fromOffset.Select(m => m.Body));
    }

    [Fact]
    public async Task ConsumeAsync_throws_for_options_that_need_a_handler()
    {
        await using var client = await Clients.StartAsync();
        var queue = await client.TempQueueAsync();

        var workers = Assert.Throws<ArgumentException>(() =>
            queue.ConsumeAsync(new SubscribeOptions { Workers = 2 }, Wait.Ct)
        );
        var onError = Assert.Throws<ArgumentException>(() =>
            queue.ConsumeAsync(
                new SubscribeOptions { OnError = (_, _) => throw new InvalidOperationException() },
                Wait.Ct
            )
        );

        Assert.Equal("options", workers.ParamName);
        Assert.Equal("options", onError.ParamName);
        Assert.Equal(0u, (await client.PassiveDeclareAsync(queue.Name)).ConsumerCount);
    }

    [Fact]
    public async Task GetAsync_with_noAck_removes_the_message()
    {
        await using var client = await Clients.StartAsync();
        var queue = await client.TempQueueAsync();
        await queue.PublishAsync("one", cancellationToken: Wait.Ct);
        await queue.PublishAsync("two", cancellationToken: Wait.Ct);

        var message = (await queue.GetAsync(noAck: true, Wait.Ct))!;

        Assert.Equal("one", message.BodyString);
        Assert.True(message.NoAck);
        Assert.Equal(1u, message.MessageCount);
        Assert.Equal("two", (await client.GetAsync(queue.Name, noAck: true, Wait.Ct))!.BodyString);
        Assert.Null(await queue.GetAsync(noAck: true, Wait.Ct));
    }

    [Fact]
    public async Task Settling_a_message_fetched_with_noAck_does_nothing()
    {
        await using var client = await Clients.StartAsync();
        var queue = await client.QueueAsync(cancellationToken: Wait.Ct);
        await queue.PublishAsync("one", cancellationToken: Wait.Ct);
        await queue.PublishAsync("two", cancellationToken: Wait.Ct);

        var message = (await queue.GetAsync(noAck: true, Wait.Ct))!;
        await message.AckAsync(Wait.Ct);
        await message.RejectAsync(requeue: true, Wait.Ct);

        Assert.Equal("two", (await queue.GetAsync(noAck: true, Wait.Ct))!.BodyString);
        Assert.Null(await queue.GetAsync(noAck: true, Wait.Ct));
    }

    [Fact]
    public async Task GetAsync_drops_a_message_with_undecodable_properties()
    {
        await using var client = await Clients.StartAsync();
        var queue = await client.TempQueueAsync();
        await RawPublisher.PublishAsync(
            queue.Name,
            RawPublisher.HeadersFlag,
            RawPublisher.UndecodableHeaders,
            "bad"u8.ToArray(),
            Wait.Ct
        );
        await queue.PublishAsync("good", cancellationToken: Wait.Ct);

        await Assert.ThrowsAsync<MessageDecodeException>(() =>
            queue.GetAsync(cancellationToken: Wait.Ct)
        );

        Assert.Equal("good", (await queue.GetAsync(noAck: true, Wait.Ct))!.BodyString);
        Assert.Null(await queue.GetAsync(noAck: true, Wait.Ct));
    }

    [Fact]
    public async Task GetAsync_without_noAck_needs_a_settle()
    {
        await using var client = await Clients.StartAsync();
        var queue = await client.TempQueueAsync();
        await queue.PublishAsync("one", cancellationToken: Wait.Ct);

        var first = (await queue.GetAsync(cancellationToken: Wait.Ct))!;
        Assert.False(first.Redelivered);
        Assert.Null(await queue.GetAsync(cancellationToken: Wait.Ct));
        await first.RejectAsync(requeue: true, Wait.Ct);

        var second = (await queue.GetAsync(cancellationToken: Wait.Ct))!;
        Assert.Equal("one", second.BodyString);
        Assert.True(second.Redelivered);
        await second.AckAsync(Wait.Ct);
        Assert.Null(await queue.GetAsync(cancellationToken: Wait.Ct));
        await Wait.UntilAsync(
            async () =>
                await ReadyAsync(client, queue) == 0 && await Mgmt.UnackedAsync(queue.Name) == 0,
            "an empty queue"
        );
    }
}
