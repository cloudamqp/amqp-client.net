using System.Buffers;
using CloudAMQP.Amqp.Tests.Support;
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
    public async Task A_reply_with_undecodable_headers_fails_the_call_before_its_timeout()
    {
        await using var names = new Names();
        string queue = names.Queue("rpc-bad-reply");
        await using var connection = await AmqpConnection.ConnectAsync(Broker.Uri, Wait.Ct);
        AmqpChannel server = await connection.OpenChannelAsync(Wait.Ct);
        await server.QueueDeclareAsync(queue, cancellationToken: Wait.Ct);
        AmqpConsumer requests = await server.BasicConsumeAsync(
            queue,
            noAck: true,
            cancellationToken: Wait.Ct
        );
        await using var client = await Clients.StartAsync();

        Task<Message> call = client.RpcCallAsync(
            queue,
            new Request(1),
            TimeSpan.FromMinutes(1),
            cancellationToken: Wait.Ct
        );
        Message request = await requests.Reader.ReadAsync(Wait.Ct);
        byte[] reply = RawPublisher.PublishFrames(
            server.Id,
            "",
            request.Properties.ReplyTo!,
            mandatory: false,
            RawPublisher.HeadersFlag | RawPublisher.CorrelationIdFlag,
            [
                .. RawPublisher.UndecodableHeaders,
                .. RawPublisher.ShortString(request.Properties.CorrelationId!),
            ],
            "{}"u8.ToArray()
        );
        await connection.WriteAsync(
            reply,
            static (output, frames) => output.Write(frames),
            Wait.Ct
        );

        var error = await Assert.ThrowsAsync<MessageDecodeException>(() => Wait.For(call));
        Assert.IsType<FormatException>(error.InnerException);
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
