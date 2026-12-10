using System.Collections.Concurrent;
using CloudAMQP.Amqp.Tests.Support;
using Microsoft.Extensions.Logging;
using Xunit;

namespace CloudAMQP.Amqp.Tests.HighLevel;

public class LifecycleTests
{
    [Fact]
    public async Task StartAsync_throws_when_the_first_connect_fails_and_can_be_retried()
    {
        await using var proxy = new TcpProxy { Down = true };
        await using var client = new AmqpClient(proxy.Uri(), Clients.Fast());

        await Assert.ThrowsAnyAsync<Exception>(() =>
            client.StartAsync(Wait.Ct).WaitAsync(Wait.Timeout, Wait.Ct)
        );
        Assert.False(client.IsStarted);
        Assert.False(client.IsConnected);

        proxy.Down = false;
        await Wait.For(client.StartAsync(Wait.Ct));
        Assert.True(client.IsConnected);
    }

    [Fact]
    public async Task StartAsync_can_be_retried_after_a_cancelled_first_attempt()
    {
        await using var client = new AmqpClient(Broker.Uri);

        await Assert.ThrowsAnyAsync<OperationCanceledException>(() =>
            client.StartAsync(new CancellationToken(canceled: true))
        );
        Assert.False(client.IsStarted);

        await Wait.For(client.StartAsync(Wait.Ct));
        Assert.True(client.IsConnected);
    }

    [Fact]
    public async Task StartAsync_twice_connects_once()
    {
        await using var proxy = new TcpProxy();
        await using var client = new AmqpClient(proxy.Uri());
        await client.StartAsync(Wait.Ct);
        await client.StartAsync(Wait.Ct);

        Assert.True(client.IsStarted);
        Assert.True(client.IsConnected);
        Assert.Equal(1, proxy.Accepted);
    }

    [Fact]
    public async Task Concurrent_StartAsync_calls_both_wait_for_the_connection()
    {
        await using var proxy = new TcpProxy();
        await using var client = new AmqpClient(proxy.Uri());
        Task first = client.StartAsync(Wait.Ct);
        Task second = client.StartAsync(Wait.Ct);
        await Wait.For(second);

        Assert.True(client.IsConnected);
        await Wait.For(first);
        Assert.Equal(1, proxy.Accepted);
    }

    [Fact]
    public async Task Using_the_client_before_StartAsync_throws_InvalidOperationException()
    {
        await using var client = new AmqpClient(Broker.Uri);

        await Assert.ThrowsAsync<InvalidOperationException>(() =>
            client.QueueAsync("", cancellationToken: Wait.Ct)
        );
        await Assert.ThrowsAsync<InvalidOperationException>(() =>
            client.PublishAsync("x", "", "q", cancellationToken: Wait.Ct)
        );
        await Assert.ThrowsAsync<InvalidOperationException>(() =>
            client.GetAsync("q", cancellationToken: Wait.Ct)
        );
        await Assert.ThrowsAsync<InvalidOperationException>(() =>
            client.SubscribeAsync("q", _ => Task.CompletedTask, cancellationToken: Wait.Ct)
        );
        await Assert.ThrowsAsync<InvalidOperationException>(() =>
            client.RpcCallAsync("q", "x", cancellationToken: Wait.Ct)
        );
    }

    [Fact]
    public async Task StopAsync_and_DisposeAsync_are_idempotent()
    {
        var client = await Clients.StartAsync();
        await Wait.For(client.StopAsync());
        await Wait.For(client.StopAsync());
        await client.DisposeAsync();
        await client.DisposeAsync();

        Assert.False(client.IsStarted);
        Assert.False(client.IsConnected);
    }

    [Fact]
    public async Task StopAsync_without_StartAsync_returns()
    {
        var client = new AmqpClient(Broker.Uri);
        await Wait.For(client.StopAsync());
        await client.DisposeAsync();
    }

    [Fact]
    public async Task Operations_after_StopAsync_fail_with_ConnectionClosedException()
    {
        await using var client = await Clients.StartAsync();
        var queue = await client.QueueAsync("", cancellationToken: Wait.Ct);
        await queue.PublishAsync("before", cancellationToken: Wait.Ct);

        await client.StopAsync();

        Assert.False(client.IsStarted);
        Assert.False(client.IsConnected);
        await Assert.ThrowsAsync<ConnectionClosedException>(() =>
            Wait.For(queue.PublishAsync("after", cancellationToken: Wait.Ct))
        );
        await Assert.ThrowsAsync<ConnectionClosedException>(() =>
            Wait.For(client.QueueAsync("", cancellationToken: Wait.Ct))
        );
        await Assert.ThrowsAsync<ConnectionClosedException>(() =>
            Wait.For(queue.GetAsync(cancellationToken: Wait.Ct))
        );
    }

    [Fact]
    public async Task StopAsync_completes_running_subscriptions()
    {
        await using var client = await Clients.StartAsync();
        var queue = await client.QueueAsync("", cancellationToken: Wait.Ct);
        var subscription = await queue.SubscribeAsync(
            _ => Task.CompletedTask,
            cancellationToken: Wait.Ct
        );

        await client.StopAsync();

        await Wait.For(subscription.Completion);
        Assert.True(subscription.IsStopped);
    }

    [Fact]
    public async Task StopAsync_lets_a_running_handler_ack_its_message()
    {
        await using var names = new Names();
        await using var client = await Clients.StartAsync();
        var queue = await client.QueueAsync(names.Queue("stop"), cancellationToken: Wait.Ct);
        var running = Wait.Signal();
        var release = Wait.Signal();
        var subscription = await queue.SubscribeAsync(
            async _ =>
            {
                running.TrySetResult();
                await release.Task.WaitAsync(Wait.Timeout, Wait.Ct);
            },
            cancellationToken: Wait.Ct
        );
        await queue.PublishAsync("work", cancellationToken: Wait.Ct);
        await Wait.For(running.Task);

        Task stop = client.StopAsync();
        await Task.Delay(100, Wait.Ct);
        Assert.False(stop.IsCompleted);
        release.SetResult();
        await Wait.For(stop);

        Assert.True(subscription.Completion.IsCompletedSuccessfully);
        await using var check = await Clients.StartAsync();
        await Wait.UntilAsync(
            async () => await Mgmt.UnackedAsync(queue.Name) == 0,
            "the broker to settle or requeue the message"
        );
        Assert.Null(await check.GetAsync(queue.Name, noAck: true, Wait.Ct));
    }

    [Fact]
    public async Task StopAsync_closes_the_connection_when_StopTimeout_expires()
    {
        await using var names = new Names();
        await using var client = await Clients.StartAsync(
            options: new ClientOptions { StopTimeout = TimeSpan.FromMilliseconds(100) }
        );
        var queue = await client.QueueAsync(
            names.Queue("stop-timeout"),
            cancellationToken: Wait.Ct
        );
        var running = Wait.Signal();
        var release = Wait.Signal();
        var subscription = await queue.SubscribeAsync(
            async _ =>
            {
                running.TrySetResult();
                await release.Task.WaitAsync(Wait.Timeout, Wait.Ct);
            },
            cancellationToken: Wait.Ct
        );
        await queue.PublishAsync("work", cancellationToken: Wait.Ct);
        await Wait.For(running.Task);

        await Wait.For(client.StopAsync());

        Assert.False(client.IsConnected);
        Assert.False(subscription.Completion.IsCompleted);
        release.SetResult();
        await Wait.For(subscription.Completion);
        await using var check = await Clients.StartAsync();
        await Wait.UntilAsync(
            async () => await Mgmt.UnackedAsync(queue.Name) == 0,
            "the broker to settle or requeue the message"
        );
        var again = await check.GetAsync(queue.Name, noAck: true, Wait.Ct);
        Assert.True(again!.Redelivered);
    }

    [Fact]
    public async Task StopAsync_waits_for_a_subscription_that_is_being_cancelled()
    {
        await using var names = new Names();
        await using var client = await Clients.StartAsync();
        var queue = await client.QueueAsync(names.Queue("stop-cancel"), cancellationToken: Wait.Ct);
        var running = Wait.Signal();
        var release = Wait.Signal();
        var subscription = await queue.SubscribeAsync(
            async _ =>
            {
                running.TrySetResult();
                await release.Task.WaitAsync(Wait.Timeout, Wait.Ct);
            },
            cancellationToken: Wait.Ct
        );
        await queue.PublishAsync("work", cancellationToken: Wait.Ct);
        await Wait.For(running.Task);

        Task cancel = subscription.CancelAsync();
        Task stop = client.StopAsync();
        await Task.Delay(100, Wait.Ct);
        Assert.False(stop.IsCompleted);
        Assert.True(client.IsConnected);
        release.SetResult();
        await Wait.For(stop);
        await Wait.For(cancel);

        await using var check = await Clients.StartAsync();
        await Wait.UntilAsync(
            async () => await Mgmt.UnackedAsync(queue.Name) == 0,
            "the broker to settle or requeue the message"
        );
        Assert.Null(await check.GetAsync(queue.Name, noAck: true, Wait.Ct));
    }

    [Fact]
    public async Task StopAsync_waits_for_a_subscription_that_the_broker_cancelled()
    {
        await using var names = new Names();
        await using var client = await Clients.StartAsync();
        var queue = await client.QueueAsync(
            names.Queue("stop-broker-cancel"),
            cancellationToken: Wait.Ct
        );
        var running = Wait.Signal();
        var release = Wait.Signal();
        // The second worker sees the cancel while the first one runs the handler
        var subscription = await queue.SubscribeAsync(
            async _ =>
            {
                running.TrySetResult();
                await release.Task.WaitAsync(Wait.Timeout, Wait.Ct);
            },
            new SubscribeOptions { Workers = 2 },
            Wait.Ct
        );
        await queue.PublishAsync("work", cancellationToken: Wait.Ct);
        await Wait.For(running.Task);
        await Mgmt.DeleteQueueAsync(queue.Name);
        await Wait.UntilAsync(() => subscription.IsStopped, "the broker to cancel the consumer");

        Task stop = client.StopAsync();
        await Task.Delay(100, Wait.Ct);
        Assert.False(stop.IsCompleted);
        Assert.True(client.IsConnected);
        release.SetResult();
        await Wait.For(stop);

        await Assert.ThrowsAsync<ConsumerCancelledException>(() => subscription.Completion);
    }

    [Fact]
    public async Task StopTimeout_also_limits_the_wait_for_a_subscription_that_is_being_cancelled()
    {
        int timedOut = 0;
        await using var client = await Clients.StartAsync(
            options: new ClientOptions
            {
                StopTimeout = TimeSpan.FromMilliseconds(100),
                Logger = new LogHook("StopTimedOut", () => Interlocked.Increment(ref timedOut)),
            }
        );
        var queue = await client.TempQueueAsync();
        var running = Wait.Signal();
        var release = Wait.Signal();
        var subscription = await queue.SubscribeAsync(
            async _ =>
            {
                running.TrySetResult();
                await release.Task.WaitAsync(Wait.Timeout, Wait.Ct);
            },
            cancellationToken: Wait.Ct
        );
        await queue.PublishAsync("work", cancellationToken: Wait.Ct);
        await Wait.For(running.Task);

        Task cancel = subscription.CancelAsync();
        await Wait.For(client.StopAsync());

        Assert.Equal(1, Volatile.Read(ref timedOut));
        Assert.False(client.IsConnected);
        Assert.False(cancel.IsCompleted);
        release.SetResult();
        await Wait.For(cancel);
    }

    [Fact]
    public async Task StopAsync_inside_a_handler_waits_for_the_other_subscriptions_being_cancelled()
    {
        await using var client = await Clients.StartAsync();
        var running = new[] { Wait.Signal(), Wait.Signal() };
        var release = new[] { Wait.Signal(), Wait.Signal() };
        var stopped = Wait.Signal();
        var cancels = new Task[2];
        for (int i = 0; i < 2; i++)
        {
            int index = i;
            var queue = await client.TempQueueAsync();
            var subscription = await queue.SubscribeAsync(
                async _ =>
                {
                    running[index].TrySetResult();
                    await release[index].Task.WaitAsync(Wait.Timeout, Wait.Ct);
                    if (index == 0)
                    {
                        await client.StopAsync();
                        stopped.TrySetResult();
                    }
                },
                cancellationToken: Wait.Ct
            );
            await queue.PublishAsync("work", cancellationToken: Wait.Ct);
            await Wait.For(running[index].Task);
            cancels[index] = subscription.CancelAsync();
        }

        release[0].SetResult();
        await Task.Delay(100, Wait.Ct);
        Assert.False(stopped.Task.IsCompleted);
        Assert.True(client.IsConnected);
        release[1].SetResult();
        await Wait.For(stopped.Task);

        Assert.False(client.IsConnected);
        await Wait.For(Task.WhenAll(cancels));
    }

    [Theory]
    [InlineData(0)]
    [InlineData(2)]
    public async Task StopAsync_waits_for_every_subscription_that_has_not_finished(int last)
    {
        await using var client = await Clients.StartAsync();
        var running = new TaskCompletionSource[4];
        var release = new TaskCompletionSource[4];
        var subscriptions = new Subscription[4];
        for (int i = 0; i < 4; i++)
        {
            int index = i;
            running[i] = Wait.Signal();
            release[i] = Wait.Signal();
            var queue = await client.TempQueueAsync();
            subscriptions[i] = await queue.SubscribeAsync(
                async _ =>
                {
                    running[index].TrySetResult();
                    await release[index].Task.WaitAsync(Wait.Timeout, Wait.Ct);
                },
                cancellationToken: Wait.Ct
            );
            await queue.PublishAsync("work", cancellationToken: Wait.Ct);
            await Wait.For(running[i].Task);
        }
        // 0 and 1 stay recorded, 2 and 3 are being cancelled when the stop starts
        Task[] cancels = [subscriptions[2].CancelAsync(), subscriptions[3].CancelAsync()];

        Task stop = client.StopAsync();
        for (int i = 0; i < 4; i++)
        {
            if (i != last)
                release[i].SetResult();
        }
        await Wait.For(
            Task.WhenAll(subscriptions.Where((_, i) => i != last).Select(s => s.Completion))
        );
        await Task.Delay(100, Wait.Ct);
        Assert.False(stop.IsCompleted);
        Assert.True(client.IsConnected);
        release[last].SetResult();
        await Wait.For(stop);

        Assert.All(subscriptions, s => Assert.True(s.Completion.IsCompletedSuccessfully));
        await Wait.For(Task.WhenAll(cancels));
    }

    [Fact]
    public async Task A_subscription_that_has_finished_is_not_kept()
    {
        await using var names = new Names();
        await using var client = await Clients.StartAsync();
        var queue = await client.QueueAsync(names.Queue("finished"), cancellationToken: Wait.Ct);
        var cancelled = await queue.SubscribeAsync(
            _ => Task.CompletedTask,
            cancellationToken: Wait.Ct
        );
        await Wait.For(cancelled.CancelAsync());
        var kept = await queue.SubscribeAsync(_ => Task.CompletedTask, cancellationToken: Wait.Ct);
        Assert.Equal([kept], client.Topology.Unfinished());

        await Mgmt.DeleteQueueAsync(queue.Name);
        await Assert.ThrowsAsync<ConsumerCancelledException>(() => Wait.For(kept.Completion));

        Assert.Empty(client.Topology.Unfinished());
    }

    [Fact]
    public async Task StopAsync_inside_a_handler_completes()
    {
        await using var client = await Clients.StartAsync();
        var queue = await client.TempQueueAsync();
        var stopped = Wait.Signal();
        await queue.SubscribeAsync(
            async _ =>
            {
                await client.StopAsync();
                stopped.TrySetResult();
            },
            cancellationToken: Wait.Ct
        );
        await queue.PublishAndForgetAsync("stop", cancellationToken: Wait.Ct);

        await Wait.For(stopped.Task);
        Assert.False(client.IsConnected);
    }

    [Fact]
    public async Task SubscribeAsync_during_StopAsync_fails_and_leaves_no_consumer()
    {
        await using var names = new Names();
        await using var client = await Clients.StartAsync();
        var queue = await client.QueueAsync(names.Queue("subscribe"), cancellationToken: Wait.Ct);
        var running = Wait.Signal();
        var release = Wait.Signal();
        await queue.SubscribeAsync(
            async _ =>
            {
                running.TrySetResult();
                await release.Task.WaitAsync(Wait.Timeout, Wait.Ct);
            },
            cancellationToken: Wait.Ct
        );
        await queue.PublishAsync("work", cancellationToken: Wait.Ct);
        await Wait.For(running.Task);

        Task stop = client.StopAsync();
        await Assert.ThrowsAsync<ConnectionClosedException>(() =>
            queue.SubscribeAsync(_ => Task.CompletedTask, cancellationToken: Wait.Ct)
        );
        await Wait.UntilAsync(
            async () => await Mgmt.QueueCountAsync(queue.Name, "consumers") == 0,
            "both consumers to be cancelled"
        );
        Assert.False(stop.IsCompleted);
        release.SetResult();
        await Wait.For(stop);
    }

    [Fact]
    public async Task Concurrent_StopAsync_calls_both_wait_for_the_stop()
    {
        await using var client = await Clients.StartAsync();
        var queue = await client.TempQueueAsync();
        var running = Wait.Signal();
        var release = Wait.Signal();
        await queue.SubscribeAsync(
            async _ =>
            {
                running.TrySetResult();
                await release.Task.WaitAsync(Wait.Timeout, Wait.Ct);
            },
            cancellationToken: Wait.Ct
        );
        await queue.PublishAsync("work", cancellationToken: Wait.Ct);
        await Wait.For(running.Task);

        Task first = client.StopAsync();
        Task second = client.StopAsync();
        await Task.Delay(100, Wait.Ct);
        Assert.False(first.IsCompleted);
        Assert.False(second.IsCompleted);
        Assert.True(client.IsConnected);
        release.SetResult();
        await Wait.For(first);
        await Wait.For(second);

        Assert.False(client.IsConnected);
    }

    [Fact]
    public async Task DisposeAsync_during_StopAsync_waits_for_the_stop()
    {
        await using var names = new Names();
        var client = await Clients.StartAsync();
        var queue = await client.QueueAsync(names.Queue("dispose"), cancellationToken: Wait.Ct);
        var running = Wait.Signal();
        var release = Wait.Signal();
        await queue.SubscribeAsync(
            async _ =>
            {
                running.TrySetResult();
                await release.Task.WaitAsync(Wait.Timeout, Wait.Ct);
            },
            cancellationToken: Wait.Ct
        );
        await queue.PublishAsync("work", cancellationToken: Wait.Ct);
        await Wait.For(running.Task);

        Task stop = client.StopAsync();
        Task dispose = client.DisposeAsync().AsTask();
        await Task.Delay(100, Wait.Ct);
        Assert.False(dispose.IsCompleted);
        release.SetResult();
        await Wait.For(stop);
        await Wait.For(dispose);

        Assert.False(client.IsConnected);
        await using var check = await Clients.StartAsync();
        await Wait.UntilAsync(
            async () => await Mgmt.UnackedAsync(queue.Name) == 0,
            "the broker to settle or requeue the message"
        );
        Assert.Null(await check.GetAsync(queue.Name, noAck: true, Wait.Ct));
    }

    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public async Task A_handler_that_stops_the_client_during_another_StopAsync_does_not_block_it(
        bool dispose
    )
    {
        await using var names = new Names();
        var client = await Clients.StartAsync();
        var queue = await client.QueueAsync(names.Queue("stop-twice"), cancellationToken: Wait.Ct);
        var running = Wait.Signal();
        var release = Wait.Signal();
        var returned = Wait.Signal();
        await queue.SubscribeAsync(
            async _ =>
            {
                running.TrySetResult();
                await release.Task.WaitAsync(Wait.Timeout, Wait.Ct);
                if (dispose)
                    await client.DisposeAsync();
                else
                    await client.StopAsync();
                returned.TrySetResult();
            },
            cancellationToken: Wait.Ct
        );
        await queue.PublishAsync("work", cancellationToken: Wait.Ct);
        await Wait.For(running.Task);

        Task stop = client.StopAsync();
        release.SetResult();
        await Wait.For(returned.Task);
        await Wait.For(stop);

        Assert.False(client.IsConnected);
        await client.DisposeAsync();
        await using var check = await Clients.StartAsync();
        await Wait.UntilAsync(
            async () => await Mgmt.UnackedAsync(queue.Name) == 0,
            "the broker to settle or requeue the message"
        );
        Assert.Null(await check.GetAsync(queue.Name, noAck: true, Wait.Ct));
    }

    [Fact]
    public async Task A_handler_gets_the_failure_of_a_stop_that_has_ended()
    {
        var client = await Clients.StartAsync(
            options: new ClientOptions { StopTimeout = TimeSpan.FromMilliseconds(50) }
        );
        var queue = await client.TempQueueAsync();
        var running = Wait.Signal();
        var release = Wait.Signal();
        var seen = Wait.Signal<Exception?>();
        await queue.SubscribeAsync(
            async _ =>
            {
                running.TrySetResult();
                await release.Task.WaitAsync(Wait.Timeout, Wait.Ct);
                seen.TrySetResult(await Record.ExceptionAsync(() => client.StopAsync()));
            },
            cancellationToken: Wait.Ct
        );
        await queue.PublishAsync("work", cancellationToken: Wait.Ct);
        await Wait.For(running.Task);
        using var failing = client.StoppingToken.Register(() =>
            throw new InvalidOperationException("boom")
        );

        var failure = await Record.ExceptionAsync(() => Wait.For(client.StopAsync()));
        release.SetResult();

        Assert.IsType<AggregateException>(failure);
        Assert.Same(failure, await Wait.For(seen.Task));
    }

    [Fact]
    public async Task StopAsync_closes_the_connection_when_a_cancellation_callback_throws()
    {
        var client = await Clients.StartAsync();
        using var failing = client.StoppingToken.Register(() =>
            throw new InvalidOperationException("boom")
        );

        var failure = await Record.ExceptionAsync(() => Wait.For(client.StopAsync()));

        Assert.IsType<InvalidOperationException>(
            Assert.Single(Assert.IsType<AggregateException>(failure).InnerExceptions)
        );
        Assert.False(client.IsConnected);
    }

    [Fact]
    public async Task StopAsync_inside_OnConnected_during_another_StopAsync_does_not_block_it()
    {
        await using var proxy = new TcpProxy();
        int connects = 0;
        var returned = Wait.Signal();
        var client = await Clients.StartAsync(
            proxy.Uri(),
            Clients.Fast(
                new ClientOptions
                {
                    OnConnected = async (c, _) =>
                    {
                        if (Interlocked.Increment(ref connects) != 2)
                            return;
                        await c.StopAsync();
                        returned.TrySetResult();
                    },
                }
            )
        );
        var queue = await client.TempQueueAsync();
        var running = Wait.Signal();
        var release = Wait.Signal();
        await queue.SubscribeAsync(
            async _ =>
            {
                running.TrySetResult();
                await release.Task.WaitAsync(Wait.Timeout, Wait.Ct);
            },
            cancellationToken: Wait.Ct
        );
        await queue.PublishAsync("work", cancellationToken: Wait.Ct);
        await Wait.For(running.Task);

        Task stop = client.StopAsync();
        proxy.Cut();
        await Wait.For(returned.Task);
        release.SetResult();
        await Wait.For(stop);

        Assert.False(client.IsConnected);
        await client.DisposeAsync();
    }

    [Fact]
    public async Task StopAsync_inside_the_OnConnected_of_another_client_waits_for_the_stop()
    {
        var client = await Clients.StartAsync();
        var queue = await client.TempQueueAsync();
        var running = Wait.Signal();
        var release = Wait.Signal();
        await queue.SubscribeAsync(
            async _ =>
            {
                running.TrySetResult();
                await release.Task.WaitAsync(Wait.Timeout, Wait.Ct);
            },
            cancellationToken: Wait.Ct
        );
        await queue.PublishAsync("work", cancellationToken: Wait.Ct);
        await Wait.For(running.Task);
        Task stop = client.StopAsync();
        Task? seen = null;

        await using var other = await Clients.StartAsync(
            options: new ClientOptions
            {
                OnConnected = (_, _) =>
                {
                    seen = client.StopAsync();
                    return Task.CompletedTask;
                },
            }
        );

        Assert.Same(stop, seen);
        release.SetResult();
        await Wait.For(stop);
        await client.DisposeAsync();
    }

    [Fact]
    public async Task StopAsync_from_a_task_started_in_OnConnected_waits_for_the_stop()
    {
        var stopping = Wait.Signal();
        Task<Task>? started = null;
        var client = await Clients.StartAsync(
            options: new ClientOptions
            {
                OnConnected = (c, _) =>
                {
                    started = Task.Run(
                        async () =>
                        {
                            await stopping.Task;
                            return c.StopAsync();
                        },
                        Wait.Ct
                    );
                    return Task.CompletedTask;
                },
            }
        );
        var queue = await client.TempQueueAsync();
        var running = Wait.Signal();
        var release = Wait.Signal();
        await queue.SubscribeAsync(
            async _ =>
            {
                running.TrySetResult();
                await release.Task.WaitAsync(Wait.Timeout, Wait.Ct);
            },
            cancellationToken: Wait.Ct
        );
        await queue.PublishAsync("work", cancellationToken: Wait.Ct);
        await Wait.For(running.Task);

        Task stop = client.StopAsync();
        stopping.SetResult();

        Assert.Same(stop, await Wait.For(started!));
        release.SetResult();
        await Wait.For(stop);
        await client.DisposeAsync();
    }

    [Fact]
    public async Task The_connected_log_entry_has_the_broker_as_text_without_the_password()
    {
        var logger = new StateLogger();
        await using (await Clients.StartAsync(options: new ClientOptions { Logger = logger })) { }

        var state = Assert.Single(logger.States);
        object? broker = Assert.Single(state, pair => pair.Key == "Broker").Value;
        Assert.Equal(ConnectionOptions.Parse(Broker.Uri).ToString(), Assert.IsType<string>(broker));
    }

    [Fact]
    public async Task Verify_peer_false_over_tls_logs_a_warning_once()
    {
        int warnings = 0;
        int connects = 0;
        await using var proxy = new TcpProxy(tls: true);
        await using var client = await Clients.StartAsync(
            proxy.Uri("?verify_peer=false"),
            Clients.Fast(
                new ClientOptions
                {
                    Logger = new LogHook("PeerNotVerified", () =>
                        Interlocked.Increment(ref warnings)
                    ),
                    OnConnected = (_, _) =>
                    {
                        Interlocked.Increment(ref connects);
                        return Task.CompletedTask;
                    },
                }
            )
        );

        proxy.Cut();
        await Wait.UntilAsync(() => Volatile.Read(ref connects) == 2, "a reconnect");

        Assert.Equal(1, Volatile.Read(ref warnings));
    }

    [Theory]
    [InlineData("verification on")]
    [InlineData("custom validation")]
    [InlineData("no tls")]
    public async Task Verify_peer_logs_no_warning_when_the_certificate_is_checked_or_tls_is_off(
        string setup
    )
    {
        int warnings = 0;
        var options = new ClientOptions
        {
            Logger = new LogHook("PeerNotVerified", () => Interlocked.Increment(ref warnings)),
        };
        await using var proxy = new TcpProxy(tls: setup != "no tls");
        ConnectionOptions connection = ConnectionOptions.Parse(proxy.Uri()) with
        {
            VerifyPeer = setup == "verification on",
            CertificateValidation =
                setup == "custom validation"
                    ? (_, certificate, _, _) => certificate?.Subject == "CN=not-the-broker"
                    : null,
        };
        await using var client = new AmqpClient(connection, options);

        if (setup == "verification on")
            await Assert.ThrowsAsync<TlsAuthenticationException>(() => client.StartAsync(Wait.Ct));
        else
            await client.StartAsync(Wait.Ct);

        Assert.Equal(0, Volatile.Read(ref warnings));
    }

    [Fact]
    public async Task A_certificate_refused_in_a_reconnect_is_logged_as_an_error_once_and_retried()
    {
        bool accept = true;
        int connects = 0;
        var logger = new EventLogger("TlsAuthenticationFailed");
        await using var proxy = new TcpProxy(tls: true);
        ConnectionOptions connection = ConnectionOptions.Parse(proxy.Uri()) with
        {
            CertificateValidation = (_, _, _, _) => Volatile.Read(ref accept),
        };
        await using var client = new AmqpClient(
            connection,
            Clients.Fast(
                new ClientOptions
                {
                    Logger = logger,
                    OnConnected = (_, _) =>
                    {
                        Interlocked.Increment(ref connects);
                        return Task.CompletedTask;
                    },
                }
            )
        );
        await client.StartAsync(Wait.Ct);

        Volatile.Write(ref accept, false);
        proxy.Cut();
        await Wait.UntilAsync(() => !logger.Entries.IsEmpty, "the error");
        int accepted = proxy.Accepted;
        await Wait.UntilAsync(() => proxy.Accepted >= accepted + 2, "more attempts");

        (LogLevel level, string message) = Assert.Single(logger.Entries);
        Assert.Equal(LogLevel.Error, level);
        Assert.Contains("refused by CertificateValidation", message);
        Assert.Contains("certificate CN=not-the-broker, expires ", message);

        Volatile.Write(ref accept, true);
        await Wait.UntilAsync(() => Volatile.Read(ref connects) == 2, "a reconnect");
    }

    private sealed class EventLogger(string eventName) : ILogger
    {
        public ConcurrentQueue<(LogLevel Level, string Message)> Entries { get; } = new();

        public IDisposable? BeginScope<TState>(TState state)
            where TState : notnull => null;

        public bool IsEnabled(LogLevel logLevel) => true;

        public void Log<TState>(
            LogLevel logLevel,
            EventId eventId,
            TState state,
            Exception? exception,
            Func<TState, Exception?, string> formatter
        )
        {
            if (eventId.Name == eventName)
                Entries.Enqueue((logLevel, formatter(state, exception)));
        }
    }

    private sealed class StateLogger : ILogger
    {
        public List<KeyValuePair<string, object?>[]> States { get; } = [];

        public IDisposable? BeginScope<TState>(TState state)
            where TState : notnull => null;

        public bool IsEnabled(LogLevel logLevel) => true;

        public void Log<TState>(
            LogLevel logLevel,
            EventId eventId,
            TState state,
            Exception? exception,
            Func<TState, Exception?, string> formatter
        )
        {
            if (
                eventId.Name == "Connected"
                && state is IEnumerable<KeyValuePair<string, object?>> pairs
            )
                lock (States)
                    States.Add([.. pairs]);
        }
    }

    [Fact]
    public async Task OnConnected_runs_after_connect_and_can_use_the_client()
    {
        var declared = Wait.Signal<string>();
        await using var client = await Clients.StartAsync(
            options: new ClientOptions
            {
                OnConnected = async (c, _) =>
                    declared.TrySetResult(
                        (await c.QueueAsync("", cancellationToken: Wait.Ct)).Name
                    ),
            }
        );

        Assert.NotEmpty(await Wait.For(declared.Task));
    }

    [Fact]
    public async Task StopAsync_cancels_the_token_of_OnConnected_and_releases_a_callback_that_waits()
    {
        var waiting = Wait.Signal<CancellationToken>();
        await using var client = new AmqpClient(
            Broker.Uri,
            new ClientOptions
            {
                OnConnected = async (_, token) =>
                {
                    waiting.TrySetResult(token);
                    await Task.Delay(Wait.Timeout * 2, token);
                },
            }
        );
        Task start = client.StartAsync(Wait.Ct);
        CancellationToken token = await Wait.For(waiting.Task);
        Assert.False(token.IsCancellationRequested);
        Assert.False(start.IsCompleted);

        await Wait.For(client.StopAsync());

        Assert.True(token.IsCancellationRequested);
        await Wait.For(start);
    }

    [Fact]
    public async Task A_throwing_OnConnected_does_not_fail_StartAsync()
    {
        await using var client = await Clients.StartAsync(
            options: new ClientOptions
            {
                OnConnected = (_, _) => throw new InvalidOperationException("boom"),
            }
        );

        Assert.True(client.IsConnected);
    }

    [Fact]
    public async Task StartAsync_returns_when_the_connection_drops_during_OnConnected()
    {
        await using var proxy = new TcpProxy();
        int calls = 0;
        var error = Wait.Signal<Exception?>();
        await using var client = new AmqpClient(
            proxy.Uri(),
            Clients.Fast(
                new ClientOptions
                {
                    OnConnected = async (c, _) =>
                    {
                        if (Interlocked.Increment(ref calls) != 1)
                            return;
                        proxy.Cut();
                        await Wait.UntilAsync(() => !c.IsConnected, "the drop");
                        error.TrySetResult(
                            await Record.ExceptionAsync(() =>
                                Wait.For(c.QueueAsync(cancellationToken: Wait.Ct))
                            )
                        );
                    },
                }
            )
        );

        await Wait.For(client.StartAsync(Wait.Ct));

        Assert.IsType<ConnectionClosedException>(await Wait.For(error.Task));
        await Wait.UntilAsync(() => client.IsConnected, "a reconnect");
    }

    [Fact]
    public async Task StopAsync_during_the_first_connect_leaves_the_client_disconnected()
    {
        await using var proxy = new TcpProxy();
        proxy.Freeze();
        await using var client = new AmqpClient(proxy.Uri());
        Task start = client.StartAsync(Wait.Ct);
        await Wait.UntilAsync(() => proxy.Accepted == 1, "the first connect");

        await Wait.For(client.StopAsync());
        proxy.Unfreeze();

        await Assert.ThrowsAnyAsync<OperationCanceledException>(() => Wait.For(start));
        Assert.Null(client.Connection);
    }

    [Fact]
    public async Task StopAsync_inside_OnConnected_after_a_reconnect_completes()
    {
        await using var proxy = new TcpProxy();
        int connects = 0;
        var stopped = Wait.Signal();
        await using var client = await Clients.StartAsync(
            proxy.Uri(),
            Clients.Fast(
                new ClientOptions
                {
                    OnConnected = async (c, _) =>
                    {
                        if (Interlocked.Increment(ref connects) != 2)
                            return;
                        await c.StopAsync();
                        stopped.TrySetResult();
                    },
                }
            )
        );

        proxy.Cut();

        await Wait.For(stopped.Task);
        Assert.False(client.IsStarted);
    }
}
