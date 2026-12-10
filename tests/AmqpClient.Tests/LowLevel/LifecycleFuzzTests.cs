using System.Collections.Concurrent;
using System.Diagnostics;
using System.Globalization;
using CloudAMQP.Amqp.Tests.Support;
using Xunit;

namespace CloudAMQP.Amqp.Tests.LowLevel;

[CollectionDefinition(nameof(LifecycleFuzzTests), DisableParallelization = true)]
public sealed class LifecycleFuzzDefinition;

/// <summary>
/// Random interleavings of client and broker actions on 1 connection with several channels,
/// against a <see cref="CheckingBroker"/> that checks every frame the client sends. Each run has
/// a seed. AMQP_FUZZ_ITERATIONS sets the number of runs (100). AMQP_FUZZ_SEED replays 1 seed as 8
/// parallel runs, because a failure found among parallel runs often depends on their load.
/// </summary>
/// <remarks>
/// The test fails on unobserved task exceptions; it runs alone, so that the check sees only its
/// own.
/// </remarks>
[Collection(nameof(LifecycleFuzzTests))]
public class LifecycleFuzzTests
{
    public static bool OnWindows => OperatingSystem.IsWindows();

    [Fact(
        Skip = "On Windows a simultaneous close loses the client's connection.close-ok: the client "
            + "closes the socket with the broker's close-ok unread, which resets the connection",
        SkipWhen = nameof(OnWindows)
    )]
    public async Task Random_lifecycles_keep_to_the_protocol_and_every_call_ends()
    {
        string? replay = Environment.GetEnvironmentVariable("AMQP_FUZZ_SEED");
        string? count = Environment.GetEnvironmentVariable("AMQP_FUZZ_ITERATIONS");
        int[] seeds = replay is null
            ?
            [
                .. Enumerable
                    .Range(0, count is null ? 100 : int.Parse(count, CultureInfo.InvariantCulture))
                    .Select(_ => Random.Shared.Next()),
            ]
            : [.. Enumerable.Repeat(int.Parse(replay, CultureInfo.InvariantCulture), 8)];
        var failed = new ConcurrentQueue<string>();
        var unobserved = new ConcurrentQueue<Exception>();
        void OnUnobserved(object? sender, UnobservedTaskExceptionEventArgs e) =>
            unobserved.Enqueue(e.Exception);
        GC.Collect();
        GC.WaitForPendingFinalizers();
        TaskScheduler.UnobservedTaskException += OnUnobserved;
        try
        {
            await Parallel.ForEachAsync(
                seeds,
                new ParallelOptions
                {
                    MaxDegreeOfParallelism = 8,
                    CancellationToken = TestContext.Current.CancellationToken,
                },
                async (seed, _) =>
                {
                    string? report = await new Run(seed).ExecuteAsync();
                    if (report is not null)
                        failed.Enqueue(report);
                }
            );
            for (int i = 0; i < 2; i++)
            {
                GC.Collect();
                GC.WaitForPendingFinalizers();
            }
        }
        finally
        {
            TaskScheduler.UnobservedTaskException -= OnUnobserved;
        }

        TestContext.Current.TestOutputHelper?.WriteLine(
            $"{seeds.Length} runs, {unobserved.Count} unobserved task exceptions"
        );
        Assert.True(
            failed.IsEmpty && unobserved.IsEmpty,
            $"{failed.Count} of {seeds.Length} runs failed; replay a seed with AMQP_FUZZ_SEED, "
                + "which runs it 8 times in parallel.\n"
                + string.Join("\n", failed.Select(r => r.Split('\n')[0]))
                + "\n\n"
                + string.Join("\n\n", failed.Take(3))
                + string.Concat(unobserved.Select(e => $"\nUnobserved task exception: {e}"))
        );
    }

    private enum Ends
    {
        /// <summary>A result, an AmqpException, or a cancel when the token was cancelled.</summary>
        Call,

        /// <summary>A result, an AmqpException or a TimeoutException.</summary>
        Close,

        /// <summary>Only a result.</summary>
        Succeeds,
    }

    private sealed class Op(int id, string name, AmqpChannel? channel, CancellationTokenSource? cts)
    {
        public int Id => id;
        public string Name => name;
        public AmqpChannel? Channel => channel;
        public CancellationTokenSource? Cts => cts;
        public Task Task { get; set; } = Task.CompletedTask;
        public AmqpChannel? Opened { get; set; }
        public bool Harvested { get; set; }
        public int Published;

        /// <summary>Ended with a cancel, and its channel was still open then.</summary>
        public bool CancelledOnOpenChannel { get; set; }

        public override string ToString() =>
            $"#{id} {name}" + (channel is null ? "" : $" ch {channel.Id}");
    }

    /// <summary>
    /// 1 run: a seed, a connection to a <see cref="CheckingBroker"/>, a random number of steps,
    /// and an end that closes or drops the connection.
    /// </summary>
    /// <remarks>
    /// Each step draws the same 3 numbers from the seed, whatever the state, so a replay draws
    /// the same actions. Whether an action finds its target (a request the broker has read, a call
    /// that has ended) depends on thread scheduling; after each step the run waits until the
    /// client has answered or gone quiet, which makes a replay take the same path in most cases.
    /// </remarks>
#pragma warning disable CA1001 // ExecuteAsync disposes the broker
    private sealed class Run(int seed)
#pragma warning restore CA1001
    {
        private static readonly TimeSpan Bound = TimeSpan.FromSeconds(10);
        private static readonly TimeSpan ConnectionCloseTimeout = TimeSpan.FromMilliseconds(500);

        private readonly Random _rng = new(seed);
        private readonly Stopwatch _clock = Stopwatch.StartNew();
        private readonly List<string> _log = [];
        private readonly List<string> _failures = [];
        private readonly List<Op> _ops = [];
        private readonly List<AmqpChannel> _channels = [];
        private CheckingBroker _broker = null!;
        private AmqpConnection _conn = null!;
        private TimeSpan _closeTimeout;
        private int _nextId = 1;

        public async Task<string?> ExecuteAsync()
        {
            try
            {
                await using (_broker = new CheckingBroker(Log))
                {
                    using (var connect = new CancellationTokenSource(Bound))
                        _conn = await _broker.ConnectAsync(connect.Token);
                    _conn.CloseTimeout = ConnectionCloseTimeout;
                    _closeTimeout = TimeSpan.FromMilliseconds(_rng.Next(10, 150));
                    bool frozen = _rng.Next(15) == 0;
                    int steps = _rng.Next(5, 60);
                    Log($"seed {seed}: {steps} steps, close timeout {_closeTimeout:fff} ms");
                    (int Weight, Func<int, int, Task<Task?>> Act)[] actions = Actions();
                    int total = actions.Sum(a => a.Weight);
                    for (int step = 0; step < steps; step++)
                    {
                        // The same 3 draws for every step, whatever the state
                        int action = _rng.Next(total);
                        int pick = _rng.Next();
                        int variant = _rng.Next();
                        int index = 0;
                        while (action >= actions[index].Weight)
                            action -= actions[index++].Weight;
                        Harvest();
                        await SettleAsync(await actions[index].Act(pick, variant));
                    }
                    await EndAsync(frozen);
                    Check();
                }
            }
            catch (Exception e)
            {
                Fail($"the run failed: {e}");
            }
            foreach (Op op in _ops)
                op.Cts?.Dispose();
            lock (_log)
            {
                if (_failures.Count == 0)
                    return null;
                return $"Seed {seed}: "
                    + string.Join("\n  ", _failures)
                    + "\n  Last steps:\n    "
                    + string.Join("\n    ", _log.TakeLast(120));
            }
        }

        /// <summary>
        /// The actions with their weights. Each takes 2 random numbers and returns what the run
        /// waits for before the next step: a task, or null for the next frame the broker reads.
        /// </summary>
        private (int Weight, Func<int, int, Task<Task?>> Act)[] Actions()
        {
            static Task<Task?> Now(Task? effect) => Task.FromResult(effect);
            return
            [
                (4, (_, v) => Now(OpenChannel(v))),
                (7, (p, v) => Now(Call(p, v))),
                (1, (p, v) => Now(ConfirmSelect(p, v))),
                (4, (p, v) => Now(Publish(p, v))),
                (1, (p, v) => Now(Burst(p, v))),
                (3, (p, _) => Now(CloseChannel(p))),
                (1, (p, _) => Now(DisposeChannel(p))),
                (4, (p, _) => CancelAsync(p)),
                (2, (_, v) => Now(UpdateSecret(v))),
                (1, (_, _) => Now(CloseConnection())),
                (8, (p, v) => ReplyAsync(p, v, thenCancel: false)),
                (4, (p, v) => ReplyAsync(p, v, thenCancel: true)),
                (3, ConfirmAsync),
                (2, (p, _) => BrokerCloseChannelAsync(p)),
                (5, (p, _) => CloseOkAsync(p)),
                (2, (_, v) => Now(StopOrResumeReading(v))),
                (1, (_, _) => BrokerCloseConnectionAsync()),
                (2, (_, _) => CloseOkConnectionAsync()),
                (1, (_, _) => Now(DropConnection())),
            ];
        }

        /// <summary>
        /// Waits up to 20 ms until the effect ends or the broker reads a frame, then until the
        /// broker has read nothing for 2 ms.
        /// </summary>
        private async Task SettleAsync(Task? effect)
        {
            Task frame = _broker.FrameRead;
            if (effect is not { IsCompleted: true })
                await Task.WhenAny(effect ?? frame, frame, Task.Delay(20));
            for (int i = 0; i < 10; i++)
            {
                frame = _broker.FrameRead;
                if (await Task.WhenAny(frame, Task.Delay(2)) != frame)
                    break;
            }
        }

        private void Harvest()
        {
            foreach (Op op in _ops)
            {
                if (op.Opened is not null && !op.Harvested && op.Task.IsCompleted)
                {
                    _channels.Add(op.Opened);
                    op.Harvested = true;
                }
            }
        }

        // ---- Client actions ----

        private Task? OpenChannel(int variant)
        {
            int pending = _ops.Count(o => o.Name == "open" && !o.Task.IsCompleted);
            if (_channels.Count(c => !c.IsClosed) + pending >= 4)
                return Task.CompletedTask;
            var op = new Op(_nextId++, "open", null, Token(variant));
            return Begin(op, Ends.Call, async t =>
            {
                AmqpChannel ch = await _conn.OpenChannelAsync(t);
                ch.CloseTimeout = _closeTimeout;
                op.Opened = ch;
                Log($"client #{op.Id} opened ch {ch.Id}");
            });
        }

        private Task? Call(int pick, int variant)
        {
            if (PickChannel(pick) is not { } ch)
                return Task.CompletedTask;
            int id = _nextId++;
            return ((variant / 8) % 3) switch
            {
                0 => Begin(new Op(id, "qos", ch, Token(variant)), Ends.Call, async t =>
                {
                    await ch.BasicQosAsync((ushort)id, cancellationToken: t);
                    ExpectReply(id);
                }),
                1 => Begin(new Op(id, "declare", ch, Token(variant)), Ends.Call, async t =>
                {
                    QueueDeclareResult result = await ch.QueueDeclareAsync(
                        $"q{id}",
                        cancellationToken: t
                    );
                    if (result.QueueName != $"q{id}")
                        Fail($"#{id} declare returned the reply for {result.QueueName}");
                    ExpectReply(id);
                }),
                _ => Begin(new Op(id, "get", ch, Token(variant)), Ends.Call, async t =>
                {
                    Message? message = await ch.BasicGetAsync($"g{id}", cancellationToken: t);
                    if (message is not null && message.RoutingKey != $"g{id}")
                        Fail($"#{id} get returned the message for {message.RoutingKey}");
                    ExpectReply(id);
                }),
            };
        }

        private Task? ConfirmSelect(int pick, int variant)
        {
            if (PickChannel(pick) is not { } ch)
                return Task.CompletedTask;
            return Begin(new Op(_nextId++, "confirm.select", ch, Token(variant)), Ends.Call, t =>
                ch.ConfirmSelectAsync(t)
            );
        }

        private Task? Publish(int pick, int variant)
        {
            if (PickChannel(pick) is not { } ch)
                return Task.CompletedTask;
            int id = _nextId++;
            if ((variant / 8) % 4 == 0)
            {
                return Begin(new Op(id, "publish", ch, Token(variant)), Ends.Call, t =>
                    ch.BasicPublishAsync("m"u8.ToArray(), "", $"p{id}", cancellationToken: t)
                        .AsTask()
                );
            }
            return Begin(new Op(id, "publish-confirm", ch, Token(variant)), Ends.Call, async t =>
            {
                try
                {
                    await ch.BasicPublishConfirmAsync(
                        "m"u8.ToArray(),
                        "",
                        $"p{id}",
                        cancellationToken: t
                    );
                    if (!_broker.Acked(id))
                        Fail($"#{id} publish-confirm returned without an ack for it");
                }
                catch (PublishNackedException)
                {
                    if (!_broker.Nacked(id))
                        Fail($"#{id} publish-confirm threw a nack, but the broker did not nack it");
                    throw;
                }
            });
        }

        /// <summary>
        /// Publishes from another task while the next steps run. Large bodies when the broker
        /// does not read, to fill the write buffer.
        /// </summary>
        private Task? Burst(int pick, int variant)
        {
            if (PickChannel(pick) is not { } ch)
                return Task.CompletedTask;
            int count = 10 + (variant % 100);
            byte[] body = new byte[_broker.Reading ? 64 : 128 * 1024];
            var op = new Op(_nextId++, $"burst of {count}", ch, null);
            return Begin(op, Ends.Call, async t =>
            {
                for (int i = 0; i < count; i++)
                {
                    await Task.Yield();
                    await ch.BasicPublishAsync(body, "", "b", cancellationToken: t);
                    Interlocked.Increment(ref op.Published);
                }
            });
        }

        private Task? CloseChannel(int pick)
        {
            if (PickChannel(pick) is not { } ch)
                return Task.CompletedTask;
            return Begin(new Op(_nextId++, "close", ch, null), Ends.Close, async _ =>
            {
                await ch.CloseAsync(cancellationToken: CancellationToken.None);
                if (!ch.IsClosed)
                    Fail($"ch {ch.Id} is not closed after CloseAsync");
            });
        }

        private Task? DisposeChannel(int pick)
        {
            if (PickChannel(pick) is not { } ch)
                return Task.CompletedTask;
            return Begin(new Op(_nextId++, "dispose", ch, null), Ends.Succeeds, async _ =>
                await ch.DisposeAsync()
            );
        }

        private async Task<Task?> CancelAsync(int pick)
        {
            List<Op> live =
            [
                .. _ops.Where(o =>
                    o.Cts is { IsCancellationRequested: false } && !o.Task.IsCompleted
                ),
            ];
            if (live.Count == 0)
                return Task.CompletedTask;
            Op op = live[pick % live.Count];
            Log($"client cancels {op}");
            await op.Cts!.CancelAsync();
            return op.Task;
        }

        private Task? UpdateSecret(int variant)
        {
            int id = _nextId++;
            return Begin(new Op(id, "update-secret", null, Token(variant)), Ends.Call, async t =>
            {
                await _conn.UpdateSecretAsync($"s{id}", "fuzz", t);
                ExpectReply(id);
            });
        }

        private Task? CloseConnection() =>
            Begin(new Op(_nextId++, "connection close", null, null), Ends.Succeeds, _ =>
            {
                _broker.ClientCloses(_conn.CloseTimeout);
                return _conn.CloseAsync(cancellationToken: CancellationToken.None);
            });

        // ---- Broker actions ----

        /// <summary>
        /// Replies to a request. With <paramref name="thenCancel"/>, cancels the call's token as
        /// soon as the client's read loop has handled the reply, which it shows by handling the
        /// connection.blocked that follows the reply in the same write.
        /// </summary>
        private async Task<Task?> ReplyAsync(int pick, int variant, bool thenCancel)
        {
            List<(CheckingBroker.Request Request, Op? Op)> pending =
            [
                .. _broker.PendingRequests().Select(r => (r, OpFor(r))),
            ];
            if (thenCancel)
                pending = [.. pending.Where(p => p.Op?.Cts is { IsCancellationRequested: false })];
            if (pending.Count == 0)
                return Task.CompletedTask;
            (CheckingBroker.Request request, Op? op) = pending[pick % pending.Count];
            await _broker.ReplyAsync(request, empty: variant % 2 == 0, marker: thenCancel);
            if (!thenCancel)
                return op?.Task;
            SpinUntil(() => _conn.IsBlocked || _conn.IsClosed);
#pragma warning disable CA1849 // CancelAsync would give the client's continuation time to run
            op!.Cts!.Cancel();
#pragma warning restore CA1849
            Log($"client cancels {op} right after the reply");
            await _broker.UnblockAsync();
            SpinUntil(() => !_conn.IsBlocked || _conn.IsClosed);
            return op.Task;
        }

        private static void SpinUntil(Func<bool> condition)
        {
            long start = Environment.TickCount64;
            while (!condition() && Environment.TickCount64 - start < 1000)
                Thread.SpinWait(10);
        }

        /// <summary>
        /// The call that sent the request, or null when the test cannot tell: a request without
        /// an ID is matched only when 1 call that can have sent it is in flight.
        /// </summary>
        private Op? OpFor(CheckingBroker.Request request)
        {
            if (request.Id != CheckingBroker.NoId)
                return _ops.FirstOrDefault(o => o.Id == request.Id);
            // channel.open, or confirm.select from ConfirmSelectAsync or BasicPublishConfirmAsync
            List<Op> candidates =
            [
                .. _ops.Where(o =>
                    !o.Task.IsCompleted
                    && (
                        request.Method == Protocol.Method.ChannelOpen
                            ? o.Name == "open"
                            : o.Channel?.Id == request.Channel
                                && o.Name is "confirm.select" or "publish-confirm"
                    )
                ),
            ];
            return candidates.Count == 1 ? candidates[0] : null;
        }

        private async Task<Task?> ConfirmAsync(int pick, int variant)
        {
            List<ushort> channels = _broker.ChannelsToConfirm();
            if (channels.Count == 0)
                return Task.CompletedTask;
            int mode = variant % 4;
            await _broker.ConfirmAsync(
                channels[pick % channels.Count],
                upTo: mode == 0 ? 2 + ((variant / 4) % 4) : 1,
                nack: mode == 3
            );
            return Task.CompletedTask;
        }

        private async Task<Task?> BrokerCloseChannelAsync(int pick)
        {
            List<ushort> channels = _broker.ChannelsToClose();
            if (channels.Count == 0)
                return Task.CompletedTask;
            await _broker.CloseChannelAsync(channels[pick % channels.Count]);
            return null;
        }

        private async Task<Task?> CloseOkAsync(int pick)
        {
            List<ushort> channels = _broker.ChannelsClosedByTheClient();
            if (channels.Count == 0)
                return Task.CompletedTask;
            ushort id = channels[pick % channels.Count];
            await _broker.CloseOkAsync(id);
            return _ops.FirstOrDefault(o =>
                o.Channel?.Id == id && o.Name is "close" or "dispose" && !o.Task.IsCompleted
            )?.Task
                ?? Task.CompletedTask;
        }

        private Task? StopOrResumeReading(int variant)
        {
            if (!_broker.Reading)
                _broker.ResumeReading();
            else if (variant % 2 == 0)
                _broker.StopReading();
            return Task.CompletedTask;
        }

        private async Task<Task?> BrokerCloseConnectionAsync()
        {
            await _broker.CloseConnectionAsync();
            return _conn.Completion;
        }

        private async Task<Task?> CloseOkConnectionAsync()
        {
            await _broker.CloseOkConnectionAsync();
            return _conn.Completion;
        }

        private Task? DropConnection()
        {
            _broker.Drop();
            return _conn.Completion;
        }

        // ---- The end ----

        private async Task EndAsync(bool frozen)
        {
            int ending = _rng.Next(8);
            int answer = _rng.Next(40);
            int pick = _rng.Next();
            int variant = _rng.Next();
            if (frozen)
            {
                Log("the broker stops reading for good, and the client fills the write buffer");
                _broker.StopReading();
                if (Burst(pick | 1, 90) is { IsCompleted: false })
                {
                    // Until the publishes stop, because the write buffer is full
                    Op burst = _ops[^1];
                    long start = Environment.TickCount64;
                    int seen;
                    do
                    {
                        seen = Volatile.Read(ref burst.Published);
                        await Task.Delay(50);
                    } while (
                        Volatile.Read(ref burst.Published) != seen
                        && Environment.TickCount64 - start < 3000
                    );
                }
            }
            else
            {
                _broker.ResumeReading();
            }
            if (_broker.Reading)
            {
                // Close-ok or the close timeout ends them, without help from the broker
                Task closes = Task.WhenAll(
                    _ops.Where(o => o.Name is "close" or "dispose").Select(o => o.Task)
                );
                if (await Task.WhenAny(closes, Task.Delay(Bound)) != closes)
                    Fail("a channel close did not end within 10 s");
                // Publishes that run into the end
                if (variant % 3 == 0)
                    _ = Burst(pick, variant);
            }
            if (ending < 4)
            {
                Log("end: the client closes the connection");
                Task close = CloseConnection()!;
                long start = Environment.TickCount64;
                while (
                    !_broker.ClientClosed
                    && !_broker.Ended
                    && !close.IsCompleted
                    && Environment.TickCount64 - start < 1000
                )
                    await Task.WhenAny(_broker.FrameRead, Task.Delay(10));
                if (answer == 0)
                {
                    Log("the broker does not answer");
                }
                else if (answer == 1)
                {
                    _broker.Drop();
                }
                else
                {
                    if (answer < 6)
                        await _broker.CloseConnectionAsync();
                    await _broker.CloseOkConnectionAsync();
                }
            }
            else if (ending < 6)
            {
                Log("end: the broker closes the connection");
                await _broker.CloseConnectionAsync();
            }
            else
            {
                Log("end: the broker drops the connection");
                _broker.Drop();
            }

            Task deadline = Task.Delay(Bound);
            Task all = Task.WhenAll(_ops.Select(o => o.Task));
            if (await Task.WhenAny(all, deadline) != all)
            {
                Fail(
                    "did not end within 10 s: "
                        + string.Join(", ", _ops.Where(o => !o.Task.IsCompleted))
                );
            }
            Task completion = _conn.Completion;
            if (await Task.WhenAny(completion, deadline) != completion)
                Fail("Completion did not end within 10 s");
            else if (
                completion.Exception?.InnerException is { } e and not ConnectionClosedException
            )
                Fail($"Completion faulted with {e}");
            _broker.ResumeReading();
            if (await Task.WhenAny(_broker.ReadLoop, deadline) != _broker.ReadLoop)
                Fail("the client did not close its socket within 10 s");
        }

        private void Check()
        {
            Harvest();
            foreach (AmqpChannel ch in _channels.Where(c => !c.IsClosed))
                Fail($"ch {ch.Id} is not closed after the connection closed");
            foreach (string violation in _broker.Violations)
                Fail($"protocol violation: {violation}");
            foreach (Op op in _ops.Where(o => o.CancelledOnOpenChannel && _broker.Received(o.Id)))
            {
                Fail(
                    $"{op} was cancelled after the broker got its request, and the channel "
                        + "stayed open: a late reply would be taken as the reply to the next call"
                );
            }
        }

        // ---- Helpers ----

        private Task Begin(Op op, Ends ends, Func<CancellationToken, Task> call)
        {
            string token = op.Cts switch
            {
                null => "",
                { IsCancellationRequested: true } => " with a cancelled token",
                _ => " with a token",
            };
            Log($"client {op} starts{token}");
            _ops.Add(op);
            op.Task = RunAsync(op, ends, call);
            return op.Task;
        }

        private async Task RunAsync(Op op, Ends ends, Func<CancellationToken, Task> call)
        {
            string outcome = "ok";
            try
            {
                await call(op.Cts?.Token ?? CancellationToken.None);
            }
            catch (OperationCanceledException)
                when (ends == Ends.Call && op.Cts?.IsCancellationRequested == true)
            {
                op.CancelledOnOpenChannel = op.Channel is { IsClosed: false };
                outcome = "cancelled" + (op.CancelledOnOpenChannel ? ", channel open" : "");
            }
            catch (Exception e)
                when (ends != Ends.Succeeds
                    && (e is AmqpException || (e is TimeoutException && ends == Ends.Close))
                )
            {
                outcome = e.GetType().Name;
            }
            catch (Exception e)
            {
                outcome = e.GetType().Name;
                Fail($"{op} threw {e}");
            }
            Log($"client {op} ends: {outcome}");
        }

        private void ExpectReply(int id)
        {
            if (!_broker.Replied(id))
                Fail($"#{id} returned, but the broker did not reply to it");
        }

        private AmqpChannel? PickChannel(int pick)
        {
            List<AmqpChannel> open = [.. _channels.Where(c => !c.IsClosed)];
            List<AmqpChannel> from = pick % 4 == 0 || open.Count == 0 ? _channels : open;
            return from.Count == 0 ? null : from[(pick / 4) % from.Count];
        }

        /// <summary>No token, a token that the run may cancel later, or a cancelled one.</summary>
        private static CancellationTokenSource? Token(int variant)
        {
            if (variant % 8 < 3)
                return null;
            var cts = new CancellationTokenSource();
            if (variant % 8 == 7)
                cts.Cancel();
            return cts;
        }

        private void Log(string line)
        {
            lock (_log)
                _log.Add($"{_clock.ElapsedMilliseconds, 5} {line}");
        }

        private void Fail(string failure)
        {
            Log($"FAIL: {failure}");
            lock (_log)
                _failures.Add(failure);
        }
    }
}
