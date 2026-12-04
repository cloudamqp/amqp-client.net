using System.Globalization;
using Xunit;

namespace CloudAMQP.Amqp.Tests.HighLevel;

public class RpcTests
{
    private sealed record Request(int Value);

    private sealed record Response(int Doubled, string Echo);

    [Fact]
    public async Task RpcCallAsync_gets_the_typed_response_from_RpcServerAsync()
    {
        await using var names = new Names();
        string queue = names.Queue("rpc");
        await using var server = await Clients.StartAsync();
        await server.RpcServerAsync<Request, Response>(
            queue,
            r => Task.FromResult(new Response(r!.Value * 2, $"got {r.Value}")),
            cancellationToken: Wait.Ct
        );
        await using var client = await Clients.StartAsync();

        Message reply = await client.RpcCallAsync(
            queue,
            new Request(21),
            Wait.Timeout,
            cancellationToken: Wait.Ct
        );

        Assert.Equal(new Response(42, "got 21"), reply.Parse<Response>());
        Assert.Equal("application/json", reply.Properties.ContentType);
    }

    [Fact]
    public async Task Concurrent_calls_each_get_their_own_reply()
    {
        await using var names = new Names();
        string queue = names.Queue("rpc-many");
        await using var server = await Clients.StartAsync();
        await server.RpcServerAsync<Request, Response>(
            queue,
            async r =>
            {
                await Task.Delay(Random.Shared.Next(5), Wait.Ct);
                return new Response(r!.Value * 2, "");
            },
            new SubscribeOptions
            {
                Workers = 8,
                Prefetch = 50,
                RequeueOnReject = false,
            },
            cancellationToken: Wait.Ct
        );
        await using var client = await Clients.StartAsync();

        var calls = Enumerable
            .Range(0, 200)
            .Select(async i =>
            {
                Message reply = await client.RpcCallAsync(
                    queue,
                    new Request(i),
                    Wait.Timeout,
                    cancellationToken: Wait.Ct
                );
                return (i, reply.Parse<Response>()!.Doubled);
            });
        var results = await Task.WhenAll(calls).WaitAsync(TimeSpan.FromSeconds(15), Wait.Ct);

        Assert.All(results, r => Assert.Equal(r.i * 2, r.Doubled));
    }

    [Fact]
    public async Task RpcCallAsync_throws_TimeoutException_when_nobody_replies()
    {
        await using var client = await Clients.StartAsync();
        var queue = await client.QueueAsync(cancellationToken: Wait.Ct);

        await Assert.ThrowsAsync<TimeoutException>(() =>
            client.RpcCallAsync(
                queue.Name,
                new Request(1),
                TimeSpan.FromMilliseconds(200),
                cancellationToken: Wait.Ct
            )
        );

        var request = (await queue.GetAsync(noAck: true, Wait.Ct))!;
        Assert.Equal((byte)1, request.Properties.DeliveryMode);
        Assert.NotNull(request.Properties.CorrelationId);
        Assert.Contains("reply-to", request.Properties.ReplyTo, StringComparison.Ordinal);
    }

    [Fact]
    public async Task A_throwing_server_handler_makes_the_caller_time_out()
    {
        await using var names = new Names();
        string queue = names.Queue("rpc-throws");
        int calls = 0;
        await using var server = await Clients.StartAsync();
        await server.RpcServerAsync<Request, Response>(
            queue,
            _ =>
            {
                Interlocked.Increment(ref calls);
                throw new InvalidOperationException("handler failed");
            },
            cancellationToken: Wait.Ct
        );
        await using var client = await Clients.StartAsync();

        await Assert.ThrowsAsync<TimeoutException>(() =>
            client.RpcCallAsync(
                queue,
                new Request(1),
                TimeSpan.FromMilliseconds(500),
                cancellationToken: Wait.Ct
            )
        );

        await Wait.UntilAsync(
            async () =>
                (await Mgmt.QueueAsync(queue))!.Value.GetProperty("messages").GetInt32() == 0,
            "the rejected request to leave the queue"
        );
        await Task.Delay(200, Wait.Ct);
        Assert.Equal(1, Volatile.Read(ref calls));
    }

    [Fact]
    public async Task A_late_reply_after_a_timeout_does_not_break_later_calls()
    {
        await using var names = new Names();
        string queue = names.Queue("rpc-late");
        await using var server = await Clients.StartAsync();
        await server.RpcServerAsync<Request, Response>(
            queue,
            async r =>
            {
                if (r!.Value == 0)
                    await Task.Delay(500, Wait.Ct);
                return new Response(r.Value, "");
            },
            new SubscribeOptions { Workers = 2, RequeueOnReject = false },
            cancellationToken: Wait.Ct
        );
        await using var client = await Clients.StartAsync();

        await Assert.ThrowsAsync<TimeoutException>(() =>
            client.RpcCallAsync(
                queue,
                new Request(0),
                TimeSpan.FromMilliseconds(100),
                cancellationToken: Wait.Ct
            )
        );
        await Task.Delay(600, Wait.Ct);
        Message reply = await client.RpcCallAsync(
            queue,
            new Request(5),
            Wait.Timeout,
            cancellationToken: Wait.Ct
        );

        Assert.Equal(5, reply.Parse<Response>()!.Doubled);
    }

    [Fact]
    public async Task RpcCallAsync_gives_each_call_a_random_correlation_id()
    {
        await using var client = await Clients.StartAsync();
        var queue = await client.QueueAsync(cancellationToken: Wait.Ct);

        for (int i = 0; i < 2; i++)
            await Assert.ThrowsAsync<TimeoutException>(() =>
                client.RpcCallAsync(
                    queue.Name,
                    new Request(i),
                    TimeSpan.FromMilliseconds(100),
                    cancellationToken: Wait.Ct
                )
            );

        string first = (await queue.GetAsync(noAck: true, Wait.Ct))!.Properties.CorrelationId!;
        string second = (await queue.GetAsync(noAck: true, Wait.Ct))!.Properties.CorrelationId!;
        Assert.Matches("^[0-9a-f]{32}$", first);
        Assert.Matches("^[0-9a-f]{32}$", second);
        Assert.NotEqual(first, second);
    }

    [Fact]
    public async Task A_party_that_saw_an_earlier_request_cannot_forge_the_reply_to_a_later_call()
    {
        await using var names = new Names();
        string seenQueue = names.Queue("rpc-seen");
        string queue = names.Queue("rpc-forge");
        var received = Wait.Signal();
        await using var server = await Clients.StartAsync();
        await server.RpcServerAsync<string, string>(
            queue,
            async _ =>
            {
                received.TrySetResult();
                await Task.Delay(500, Wait.Ct);
                return "real";
            },
            cancellationToken: Wait.Ct
        );
        await using var attacker = await AmqpConnection.ConnectAsync(Broker.Uri, Wait.Ct);
        var channel = await attacker.OpenChannelAsync(Wait.Ct);
        await channel.QueueDeclareAsync(seenQueue, cancellationToken: Wait.Ct);
        var consumer = await channel.BasicConsumeAsync(
            seenQueue,
            noAck: true,
            cancellationToken: Wait.Ct
        );
        await using var client = await Clients.StartAsync();

        Task<Message> seenCall = client.RpcCallAsync(
            seenQueue,
            "hello",
            Wait.Timeout,
            cancellationToken: Wait.Ct
        );
        Message seen = await consumer.Reader.ReadAsync(Wait.Ct);
        string replyTo = seen.Properties.ReplyTo!;
        string seenId = seen.Properties.CorrelationId!;
        await channel.BasicPublishAsync(
            "seen"u8.ToArray(),
            "",
            replyTo,
            new Properties { CorrelationId = seenId },
            cancellationToken: Wait.Ct
        );
        Assert.Equal("seen", (await seenCall).BodyString);

        Task<Message> call = client.RpcCallAsync(
            queue,
            "may I?",
            Wait.Timeout,
            cancellationToken: Wait.Ct
        );
        await Wait.For(received.Task);
        string[] guesses = long.TryParse(seenId, CultureInfo.InvariantCulture, out long counter)
            ? [seenId, (counter + 1).ToString(CultureInfo.InvariantCulture)]
            : [seenId];
        foreach (string guess in guesses)
            await channel.BasicPublishAsync(
                "forged"u8.ToArray(),
                "",
                replyTo,
                new Properties { CorrelationId = guess },
                cancellationToken: Wait.Ct
            );

        Assert.Equal("real", (await call).BodyString);
    }

    [Fact]
    public async Task RpcCallAsync_does_not_change_the_callers_properties()
    {
        await using var names = new Names();
        string queue = names.Queue("rpc-props");
        await using var server = await Clients.StartAsync();
        await server.RpcServerAsync<string, string>(
            queue,
            s => Task.FromResult(s + "!"),
            cancellationToken: Wait.Ct
        );
        await using var client = await Clients.StartAsync();
        var props = new Properties { AppId = "app" };

        Message reply = await client.RpcCallAsync(queue, "hi", Wait.Timeout, props, Wait.Ct);

        Assert.Equal("hi!", reply.BodyString);
        Assert.Null(props.CorrelationId);
        Assert.Null(props.ReplyTo);
        Assert.Null(props.DeliveryMode);
    }
}
