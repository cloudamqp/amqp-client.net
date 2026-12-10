using System.Buffers;
using System.Globalization;
using System.Numerics;
using CloudAMQP.Amqp.Tests.Support;
using Xunit;

namespace CloudAMQP.Amqp.Tests.HighLevel;

public class RpcTests
{
    private sealed record Request(int Value);

    private sealed record Response(int Doubled, string Echo);

    /// <summary>
    /// Gets a request before its <see cref="MessageProperties.Expiration"/> ends.
    /// </summary>
    private static async Task<Message> GetRequestAsync(AmqpQueue queue)
    {
        Message? request = null;
        await Wait.UntilAsync(
            async () => (request = await queue.GetAsync(noAck: true, Wait.Ct)) is not null,
            "the request"
        );
        return request!;
    }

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
    public async Task A_reply_to_a_string_request_parses_as_the_response_type()
    {
        await using var names = new Names();
        string queue = names.Queue("rpc-types");
        await using var server = await Clients.StartAsync();
        await server.RpcServerAsync<string, int>(
            queue,
            s => Task.FromResult(s!.Length),
            cancellationToken: Wait.Ct
        );
        await using var client = await Clients.StartAsync();

        Message reply = await client.RpcCallAsync(
            queue,
            "four",
            Wait.Timeout,
            cancellationToken: Wait.Ct
        );

        Assert.Equal(4, reply.Parse<int>());
        Assert.Equal("application/json", reply.Properties.ContentType);
    }

    [Fact]
    public async Task A_string_reply_to_an_object_request_is_text_plain()
    {
        await using var names = new Names();
        string queue = names.Queue("rpc-text");
        await using var server = await Clients.StartAsync();
        await server.RpcServerAsync<Request, string>(
            queue,
            r => Task.FromResult($"got {r!.Value}"),
            cancellationToken: Wait.Ct
        );
        await using var client = await Clients.StartAsync();

        Message reply = await client.RpcCallAsync(
            queue,
            new Request(21),
            Wait.Timeout,
            cancellationToken: Wait.Ct
        );

        Assert.Equal("got 21", reply.Parse<string>());
        Assert.Equal("text/plain", reply.Properties.ContentType);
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
    public async Task StopAsync_lets_a_running_server_handler_reply()
    {
        await using var names = new Names();
        string queue = names.Queue("rpc-stop");
        await using var server = await Clients.StartAsync();
        var running = Wait.Signal();
        var release = Wait.Signal();
        await server.RpcServerAsync<Request, Response>(
            queue,
            async r =>
            {
                running.TrySetResult();
                await release.Task.WaitAsync(Wait.Timeout, Wait.Ct);
                return new Response(r!.Value * 2, "");
            },
            cancellationToken: Wait.Ct
        );
        await using var client = await Clients.StartAsync();
        Task<Message> call = client.RpcCallAsync(
            queue,
            new Request(21),
            Wait.Timeout,
            cancellationToken: Wait.Ct
        );
        await Wait.For(running.Task);

        Task stop = server.StopAsync();
        release.SetResult();
        await Wait.For(stop);

        Assert.Equal(42, (await Wait.For(call)).Parse<Response>()!.Doubled);
    }

    [Fact]
    public async Task StopAsync_does_not_run_a_callback_left_on_the_token_of_a_reply_publish()
    {
        await using var names = new Names();
        string queue = names.Queue("rpc-token");
        int ran = 0;
        var codecs = new MessageCodecs().AddTransform(
            new HookTransform(encode: token =>
            {
                token.Register(() =>
                {
                    Interlocked.Increment(ref ran);
                    throw new InvalidOperationException("boom");
                });
                return Task.CompletedTask;
            })
        );
        await using var server = await Clients.StartAsync(
            options: new ClientOptions { Codecs = codecs }
        );
        await server.RpcServerAsync<string, string>(
            queue,
            s => Task.FromResult(s + "!"),
            cancellationToken: Wait.Ct
        );
        await using var client = await Clients.StartAsync();
        Message reply = await client.RpcCallAsync(
            queue,
            "hi",
            Wait.Timeout,
            cancellationToken: Wait.Ct
        );

        await Wait.For(server.StopAsync());

        Assert.Equal("hi!", reply.BodyString);
        Assert.Equal(0, Volatile.Read(ref ran));
    }

    [Fact]
    public async Task StopAsync_cancels_a_reply_publish_that_is_in_progress()
    {
        await using var names = new Names();
        string queue = names.Queue("rpc-stop-publish");
        var encoding = Wait.Signal<Task>();
        var codecs = new MessageCodecs().AddTransform(
            new HookTransform(encode: token =>
            {
                Task wait = Task.Delay(Timeout.Infinite, token);
                encoding.TrySetResult(wait);
                return wait;
            })
        );
        await using var server = await Clients.StartAsync(
            options: new ClientOptions
            {
                Codecs = codecs,
                StopTimeout = TimeSpan.FromMilliseconds(50),
            }
        );
        await server.RpcServerAsync<string, string>(
            queue,
            s => Task.FromResult(s!),
            cancellationToken: Wait.Ct
        );
        await using var client = await Clients.StartAsync();
        await client.PublishAsync(
            "hi",
            "",
            queue,
            new MessageProperties { ReplyTo = names.Queue("rpc-stop-reply") },
            cancellationToken: Wait.Ct
        );
        Task encode = await Wait.For(encoding.Task);

        await Wait.For(server.StopAsync());

        await Assert.ThrowsAnyAsync<OperationCanceledException>(() => Wait.For(encode));
    }

    [Fact]
    public async Task RpcCallAsync_throws_TimeoutException_when_nobody_replies()
    {
        await using var client = await Clients.StartAsync();
        var queue = await client.QueueAsync(cancellationToken: Wait.Ct);

        Task<Message> call = client.RpcCallAsync(
            queue.Name,
            new Request(1),
            TimeSpan.FromSeconds(1),
            cancellationToken: Wait.Ct
        );
        Message request = await GetRequestAsync(queue);
        await Assert.ThrowsAsync<TimeoutException>(() => call);

        Assert.Equal((byte)1, request.Properties.DeliveryMode);
        Assert.Matches("^[0-9a-f]{32}$", request.Properties.CorrelationId);
        Assert.Contains("reply-to", request.Properties.ReplyTo, StringComparison.Ordinal);
        // The broker rewrites it, so the encryption can't authenticate the reply-to
        Assert.NotEqual("amq.rabbitmq.reply-to", request.Properties.ReplyTo);
    }

    [Fact]
    public async Task RpcCallAsync_to_a_missing_queue_fails_without_waiting_for_the_timeout()
    {
        await using var client = await Clients.StartAsync();
        string missing = Broker.Name("missing");

        var error = await Assert.ThrowsAsync<PublishReturnedException>(() =>
            Wait.For(
                client.RpcCallAsync(
                    missing,
                    new Request(1),
                    TimeSpan.FromMinutes(1),
                    cancellationToken: Wait.Ct
                )
            )
        );

        Assert.Equal(
            (312, "NO_ROUTE", "", missing),
            (error.ReplyCode, error.ReplyText, error.Exchange, error.RoutingKey)
        );
    }

    [Fact]
    public async Task A_return_after_the_call_timed_out_is_logged()
    {
        int logged = 0;
        await using var proxy = new TcpProxy();
        await using var client = await Clients.StartAsync(
            proxy.Uri(),
            new ClientOptions
            {
                Logger = new LogHook("MessageReturned", () => Interlocked.Increment(ref logged)),
            }
        );
        string missing = Broker.Name("missing");
        await Assert.ThrowsAsync<PublishReturnedException>(() =>
            Wait.For(client.RpcCallAsync(missing, "opens the channel", cancellationToken: Wait.Ct))
        );

        proxy.FreezeReplies();
        await Assert.ThrowsAsync<TimeoutException>(() =>
            Wait.For(
                client.RpcCallAsync(
                    missing,
                    "late",
                    TimeSpan.FromMilliseconds(200),
                    cancellationToken: Wait.Ct
                )
            )
        );
        proxy.UnfreezeReplies();

        await Wait.UntilAsync(() => Volatile.Read(ref logged) == 1, "the logged return");
    }

    [Theory]
    [InlineData(null, null, "30000")]
    [InlineData(5000.0, null, "5000")]
    [InlineData(5000.0, "2000", "2000")]
    [InlineData(5000.0, "8000", "5000")]
    [InlineData(-1.0, null, null)]
    [InlineData(-1.0, "8000", "8000")]
    public async Task RpcCallAsync_sets_the_request_expiration_to_its_timeout(
        double? timeoutMs,
        string? expiration,
        string? expected
    )
    {
        await using var client = await Clients.StartAsync();
        var queue = await client.QueueAsync(cancellationToken: Wait.Ct);
        using var call = CancellationTokenSource.CreateLinkedTokenSource(Wait.Ct);

        Task<Message> pending = client.RpcCallAsync(
            queue.Name,
            "hi",
            timeoutMs is null ? null : TimeSpan.FromMilliseconds(timeoutMs.Value),
            new MessageProperties { Expiration = expiration },
            call.Token
        );
        await Wait.UntilAsync(
            async () => (await client.PassiveDeclareAsync(queue.Name)).MessageCount == 1,
            "the request"
        );
        await call.CancelAsync();
        await Assert.ThrowsAnyAsync<OperationCanceledException>(() => pending);

        var request = (await queue.GetAsync(noAck: true, Wait.Ct))!;
        Assert.Equal(expected, request.Properties.Expiration);
    }

    [Theory]
    [InlineData(-2.0)]
    [InlineData(-0.0001)]
    [InlineData(50.0 * 24 * 60 * 60 * 1000)]
    public async Task RpcCallAsync_refuses_a_timeout_out_of_range_before_it_publishes(
        double timeoutMs
    )
    {
        await using var client = await Clients.StartAsync();
        var queue = await client.QueueAsync(cancellationToken: Wait.Ct);

        await Assert.ThrowsAsync<ArgumentOutOfRangeException>(() =>
            client.RpcCallAsync(
                queue.Name,
                "hi",
                TimeSpan.FromMilliseconds(timeoutMs),
                cancellationToken: Wait.Ct
            )
        );

        await Task.Delay(200, Wait.Ct);
        Assert.Equal(0u, (await client.PassiveDeclareAsync(queue.Name)).MessageCount);
    }

    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public async Task A_throwing_server_handler_makes_the_caller_time_out(bool withOptions)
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
            withOptions ? new SubscribeOptions() : null,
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
            async () => await Mgmt.QueueCountAsync(queue, "messages") == 0,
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
    public async Task The_next_correlation_id_does_not_follow_from_the_previous_one()
    {
        await using var client = await Clients.StartAsync();
        var queue = await client.QueueAsync(cancellationToken: Wait.Ct);
        var ids = new List<BigInteger>();

        for (int i = 0; i < 2; i++)
        {
            Task<Message> call = client.RpcCallAsync(
                queue.Name,
                new Request(i),
                TimeSpan.FromSeconds(1),
                cancellationToken: Wait.Ct
            );
            Message request = await GetRequestAsync(queue);
            await Assert.ThrowsAsync<TimeoutException>(() => call);
            ids.Add(
                BigInteger.Parse(
                    "0" + request.Properties.CorrelationId,
                    NumberStyles.HexNumber,
                    CultureInfo.InvariantCulture
                )
            );
        }

        Assert.NotEqual(ids[0] + 1, ids[1]);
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
        var props = new MessageProperties { AppId = "app" };

        Message reply = await client.RpcCallAsync(queue, "hi", Wait.Timeout, props, Wait.Ct);

        Assert.Equal("hi!", reply.BodyString);
        Assert.Null(props.CorrelationId);
        Assert.Null(props.ReplyTo);
        Assert.Null(props.DeliveryMode);
    }

    [Fact]
    public async Task A_transform_does_not_change_the_reply_to_delivery_mode_or_expiration_of_a_request()
    {
        await using var client = await Clients.StartAsync(
            options: new ClientOptions
            {
                Codecs = new MessageCodecs().AddTransform(
                    new PropertiesChangingTransform(p =>
                    {
                        p.ReplyTo = "elsewhere";
                        p.DeliveryMode = 2;
                        p.Expiration = null;
                    })
                ),
            }
        );
        var queue = await client.QueueAsync(cancellationToken: Wait.Ct);

        Task<Message> call = client.RpcCallAsync(
            queue.Name,
            "hi",
            TimeSpan.FromSeconds(1),
            cancellationToken: Wait.Ct
        );
        Message request = await GetRequestAsync(queue);
        await Assert.ThrowsAsync<TimeoutException>(() => call);

        Assert.Equal((byte)1, request.Properties.DeliveryMode);
        Assert.Contains("reply-to", request.Properties.ReplyTo, StringComparison.Ordinal);
        Assert.Equal("1000", request.Properties.Expiration);
    }

    [Fact]
    public async Task Encrypted_rpc_round_trips_over_direct_reply_to()
    {
        await using var names = new Names();
        string queue = names.Queue("rpc-encrypted");
        await using var server = await Clients.StartAsync(
            options: new ClientOptions { Codecs = Clients.Encrypted(1) }
        );
        await server.RpcServerAsync<Request, Response>(
            queue,
            r => Task.FromResult(new Response(r!.Value * 2, $"got {r.Value}")),
            cancellationToken: Wait.Ct
        );
        await using var client = await Clients.StartAsync(
            options: new ClientOptions { Codecs = Clients.Encrypted(1) }
        );

        Message reply = await client.RpcCallAsync(
            queue,
            new Request(21),
            Wait.Timeout,
            cancellationToken: Wait.Ct
        );

        Assert.Equal(new Response(42, "got 21"), reply.Parse<Response>());
        Assert.Equal(
            AesGcmEncryption.Algorithm,
            reply.Properties.Headers![AesGcmEncryption.AlgorithmHeader]
        );
    }

    [Fact]
    public async Task An_encrypted_reply_moved_to_another_call_is_not_accepted()
    {
        await using var names = new Names();
        string queue = names.Queue("rpc-real");
        await using var server = await Clients.StartAsync(
            options: new ClientOptions { Codecs = Clients.Encrypted(1) }
        );
        await using var client = await Clients.StartAsync(
            options: new ClientOptions { Codecs = Clients.Encrypted(1) }
        );
        // A party without the key that reads the request queue before the real server does
        await using var connection = await AmqpConnection.ConnectAsync(Broker.Uri, Wait.Ct);
        AmqpChannel relay = await connection.OpenChannelAsync(Wait.Ct);
        await relay.QueueDeclareAsync(queue, cancellationToken: Wait.Ct);
        AmqpConsumer requests = await relay.BasicConsumeAsync(
            queue,
            noAck: true,
            cancellationToken: Wait.Ct
        );
        string replyQueue = (
            await relay.QueueDeclareAsync(
                durable: false,
                exclusive: true,
                cancellationToken: Wait.Ct
            )
        ).QueueName;
        AmqpConsumer replies = await relay.BasicConsumeAsync(
            replyQueue,
            noAck: true,
            cancellationToken: Wait.Ct
        );

        Task<Message> first = client.RpcCallAsync(
            queue,
            "call 1",
            Wait.Timeout,
            cancellationToken: Wait.Ct
        );
        Message request = await Wait.For(requests.Reader.ReadAsync(Wait.Ct).AsTask());
        await requests.CancelAsync(Wait.Ct);
        await relay.BasicPublishAsync(
            request.Body,
            "",
            queue,
            request.Properties with
            {
                ReplyTo = replyQueue,
            },
            cancellationToken: Wait.Ct
        );
        Subscription serving = await server.RpcServerAsync<string, string>(
            queue,
            s => Task.FromResult("answer to " + s),
            cancellationToken: Wait.Ct
        );
        Message reply = await Wait.For(replies.Reader.ReadAsync(Wait.Ct).AsTask());
        await relay.BasicPublishAsync(
            reply.Body,
            "",
            request.Properties.ReplyTo!,
            reply.Properties,
            cancellationToken: Wait.Ct
        );
        Assert.Equal("answer to call 1", (await Wait.For(first)).BodyString);

        await serving.CancelAsync();
        requests = await relay.BasicConsumeAsync(queue, noAck: true, cancellationToken: Wait.Ct);
        Task<Message> second = client.RpcCallAsync(
            queue,
            "call 2",
            Wait.Timeout,
            cancellationToken: Wait.Ct
        );
        request = await Wait.For(requests.Reader.ReadAsync(Wait.Ct).AsTask());
        await relay.BasicPublishAsync(
            reply.Body,
            "",
            request.Properties.ReplyTo!,
            reply.Properties with
            {
                CorrelationId = request.Properties.CorrelationId,
            },
            cancellationToken: Wait.Ct
        );

        await Assert.ThrowsAsync<MessageDecodeException>(() => Wait.For(second));
    }

    [Fact]
    public async Task An_encrypted_message_with_the_correlation_id_of_a_call_is_not_its_reply()
    {
        await using var names = new Names();
        await using var client = await Clients.StartAsync(
            options: new ClientOptions { Codecs = Clients.Encrypted(1) }
        );
        var audit = await client.QueueAsync(names.Queue("rpc-audit"), cancellationToken: Wait.Ct);
        await using var connection = await AmqpConnection.ConnectAsync(Broker.Uri, Wait.Ct);
        AmqpChannel channel = await connection.OpenChannelAsync(Wait.Ct);
        string queue = names.Queue("rpc-plain-reply");
        await channel.QueueDeclareAsync(queue, cancellationToken: Wait.Ct);
        AmqpConsumer requests = await channel.BasicConsumeAsync(
            queue,
            noAck: true,
            cancellationToken: Wait.Ct
        );

        Task<Message> call = client.RpcCallAsync(
            queue,
            "is invoice 7 paid?",
            Wait.Timeout,
            cancellationToken: Wait.Ct
        );
        Message request = await Wait.For(requests.Reader.ReadAsync(Wait.Ct).AsTask());
        // For example an event that carries the correlation ID of the call for tracing
        await audit.PublishAsync(
            "pay 100 to Bob",
            new MessageProperties { CorrelationId = request.Properties.CorrelationId },
            cancellationToken: Wait.Ct
        );
        Message? captured = await channel.BasicGetAsync(audit.Name, noAck: true, Wait.Ct);
        Assert.NotNull(captured);
        await channel.BasicPublishAsync(
            captured.Body,
            "",
            request.Properties.ReplyTo!,
            captured.Properties,
            cancellationToken: Wait.Ct
        );

        await Assert.ThrowsAsync<MessageDecodeException>(() => Wait.For(call));
    }

    [Fact]
    public async Task An_encrypted_request_that_is_sent_back_is_not_accepted_as_its_own_reply()
    {
        await using var names = new Names();
        await using var client = await Clients.StartAsync(
            options: new ClientOptions { Codecs = Clients.Encrypted(1) }
        );
        await using var connection = await AmqpConnection.ConnectAsync(Broker.Uri, Wait.Ct);
        AmqpChannel channel = await connection.OpenChannelAsync(Wait.Ct);
        string queue = names.Queue("rpc-sent-back");
        await channel.QueueDeclareAsync(queue, cancellationToken: Wait.Ct);
        AmqpConsumer requests = await channel.BasicConsumeAsync(
            queue,
            noAck: true,
            cancellationToken: Wait.Ct
        );

        Task<Message> call = client.RpcCallAsync(
            queue,
            "is invoice 7 paid?",
            Wait.Timeout,
            cancellationToken: Wait.Ct
        );
        Message request = await Wait.For(requests.Reader.ReadAsync(Wait.Ct).AsTask());
        Assert.False(Bytes.Contains(request.Body, "invoice"));
        await channel.BasicPublishAsync(
            request.Body,
            "",
            request.Properties.ReplyTo!,
            request.Properties,
            cancellationToken: Wait.Ct
        );

        await Assert.ThrowsAsync<MessageDecodeException>(() => Wait.For(call));
    }

    [Fact]
    public async Task Encrypted_rpc_to_a_server_named_queue_round_trips()
    {
        await using var server = await Clients.StartAsync(
            options: new ClientOptions { Codecs = Clients.Encrypted(1) }
        );
        Subscription subscription = await server.RpcServerAsync<string, string>(
            "",
            s => Task.FromResult("answer to " + s),
            cancellationToken: Wait.Ct
        );
        await using var client = await Clients.StartAsync(
            options: new ClientOptions { Codecs = Clients.Encrypted(1) }
        );

        Message reply = await client.RpcCallAsync(
            subscription.Queue.Name,
            "call 1",
            Wait.Timeout,
            cancellationToken: Wait.Ct
        );

        Assert.Equal("answer to call 1", reply.BodyString);
    }

    [Fact]
    public async Task An_encrypted_request_moved_to_another_rpc_queue_is_not_served()
    {
        await using var names = new Names();
        string approve = names.Queue("rpc-approve");
        string refund = names.Queue("rpc-refund");
        int refunds = 0;
        var rejected = Wait.Signal<Exception>();
        await using var server = await Clients.StartAsync(
            options: new ClientOptions { Codecs = Clients.Encrypted(1) }
        );
        await server.RpcServerAsync<string, string>(
            refund,
            s =>
            {
                Interlocked.Increment(ref refunds);
                return Task.FromResult("refunded " + s);
            },
            new SubscribeOptions
            {
                OnError = (_, e) =>
                {
                    rejected.TrySetResult(e);
                    return Task.CompletedTask;
                },
            },
            cancellationToken: Wait.Ct
        );
        await using var client = await Clients.StartAsync(
            options: new ClientOptions { Codecs = Clients.Encrypted(1) }
        );
        // A party without the key that reads the approve queue and publishes to the refund queue
        await using var connection = await AmqpConnection.ConnectAsync(Broker.Uri, Wait.Ct);
        AmqpChannel channel = await connection.OpenChannelAsync(Wait.Ct);
        await channel.QueueDeclareAsync(approve, cancellationToken: Wait.Ct);
        AmqpConsumer requests = await channel.BasicConsumeAsync(
            approve,
            noAck: true,
            cancellationToken: Wait.Ct
        );

        Task<Message> call = client.RpcCallAsync(
            approve,
            "invoice 7",
            TimeSpan.FromSeconds(2),
            cancellationToken: Wait.Ct
        );
        Message request = await Wait.For(requests.Reader.ReadAsync(Wait.Ct).AsTask());
        await channel.BasicPublishAsync(
            request.Body,
            "",
            refund,
            request.Properties,
            cancellationToken: Wait.Ct
        );

        await Assert.ThrowsAsync<TimeoutException>(() => call);
        Assert.IsType<MessageDecodeException>(await Wait.For(rejected.Task));
        Assert.Equal(0, Volatile.Read(ref refunds));
    }
}
