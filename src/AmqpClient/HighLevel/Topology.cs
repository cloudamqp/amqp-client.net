using System;
using System.Collections;
using System.Collections.Generic;
using System.Linq;
using System.Threading;
using System.Threading.Tasks;
using CloudAMQP.Amqp.Protocol;

namespace CloudAMQP.Amqp;

/// <summary>
/// Remembers what the client declared, so it can be declared again after a reconnect: exchanges,
/// then queues, then bindings, then subscriptions.
/// </summary>
internal sealed class Topology(AmqpClient client)
{
    private readonly object _lock = new();
    private readonly Dictionary<string, AmqpExchange> _exchanges = new(StringComparer.Ordinal);
    private readonly List<AmqpQueue> _queues = [];
    private readonly List<Binding> _bindings = [];
    private readonly List<Subscription> _subscriptions = [];

    // Queues with a subscription that is starting, one entry for each, and those of them that lost
    // their last subscription in the meantime
    private readonly List<AmqpQueue> _starting = [];
    private readonly HashSet<AmqpQueue> _orphaned = [];

    // Queues that a restore declared, until a restore has deleted the stale ones. Only RestoreAsync
    // uses it, and restores run one at a time
    private readonly HashSet<AmqpQueue> _declared = [];

    /// <summary>
    /// A queue or exchange binding. The destination is a queue object when known, so renames
    /// follow.
    /// </summary>
    internal sealed record Binding(
        bool ToExchange,
        AmqpQueue? Queue,
        string Destination,
        string Source,
        string Key,
        IReadOnlyDictionary<string, object?>? Arguments
    )
    {
        public IReadOnlyDictionary<string, object?>? Arguments { get; } =
            FieldTable.Copy(Arguments);

        public string DestinationName => Queue?.Name ?? Destination;

        /// <summary>
        /// True if the broker sees the same binding: compares the current destination name and the
        /// argument values, not object references.
        /// </summary>
        public bool SameAs(Binding other) =>
            ToExchange == other.ToExchange
            && DestinationName == other.DestinationName
            && Source == other.Source
            && Key == other.Key
            && SameArguments(Arguments, other.Arguments);

        private static bool SameArguments(
            IReadOnlyDictionary<string, object?>? a,
            IReadOnlyDictionary<string, object?>? b
        )
        {
            if ((a?.Count ?? 0) != (b?.Count ?? 0))
                return false;
            if (a is null || b is null)
                return true;
            foreach (KeyValuePair<string, object?> pair in a)
            {
                if (!b.TryGetValue(pair.Key, out object? value) || !SameValue(pair.Value, value))
                    return false;
            }
            return true;
        }

        private static bool SameValue(object? a, object? b) =>
            (a, b) switch
            {
                (IReadOnlyDictionary<string, object?> x, IReadOnlyDictionary<string, object?> y) =>
                    SameArguments(x, y),
                (byte[] x, byte[] y) => x.AsSpan().SequenceEqual(y),
                (ReadOnlyMemory<byte> x, ReadOnlyMemory<byte> y) => x.Span.SequenceEqual(y.Span),
                (byte[] x, ReadOnlyMemory<byte> y) => x.AsSpan().SequenceEqual(y.Span),
                (ReadOnlyMemory<byte> x, byte[] y) => x.Span.SequenceEqual(y),
                (IEnumerable x, IEnumerable y)
                    when a is not (string or byte[]) && b is not (string or byte[]) =>
                    x.Cast<object?>()
                        .SequenceEqual(
                            y.Cast<object?>(),
                            EqualityComparer<object?>.Create(SameValue)
                        ),
                _ => Equals(a, b),
            };
    }

    public AmqpExchange? FindExchange(string name)
    {
        lock (_lock)
            return _exchanges.GetValueOrDefault(name);
    }

    /// <summary>
    /// Finds a queue by its current name, which for a server-named queue is the name the broker
    /// gave it last.
    /// </summary>
    public AmqpQueue? FindQueue(string name)
    {
        lock (_lock)
            return name.Length == 0 ? null : _queues.Find(q => q.Name == name);
    }

    public void Add(AmqpExchange exchange)
    {
        lock (_lock)
            _exchanges[exchange.Name] = exchange;
    }

    /// <summary>
    /// Adds the queue, or returns the queue already added with the same requested name.
    /// </summary>
    public AmqpQueue AddOrGet(AmqpQueue queue)
    {
        lock (_lock)
        {
            if (queue.RequestedName.Length > 0)
            {
                AmqpQueue? existing = _queues.Find(q => q.RequestedName == queue.RequestedName);
                if (existing is not null)
                    return existing;
            }
            if (!_queues.Contains(queue))
                _queues.Add(queue);
            return queue;
        }
    }

    public void Add(Binding binding)
    {
        lock (_lock)
        {
            if (!_bindings.Exists(binding.SameAs))
                _bindings.Add(binding);
        }
    }

    /// <summary>
    /// Announces a subscription on the queue. Until <see cref="Add(Subscription)"/> or
    /// <see cref="NotStarted"/> it counts as a subscription when another one is removed.
    /// </summary>
    public void Starting(AmqpQueue queue)
    {
        lock (_lock)
            _starting.Add(queue);
    }

    public void Add(Subscription subscription)
    {
        lock (_lock)
        {
            _starting.Remove(subscription.Queue);
            _orphaned.Remove(subscription.Queue);
            _subscriptions.Add(subscription);
        }
    }

    /// <summary>
    /// Takes back <see cref="Starting"/> for a subscription that failed to start, and removes the
    /// queue if its last subscription was removed in the meantime.
    /// </summary>
    public void NotStarted(AmqpQueue queue)
    {
        lock (_lock)
        {
            _starting.Remove(queue);
            if (!_starting.Contains(queue) && _orphaned.Remove(queue) && _queues.Remove(queue))
                _bindings.RemoveAll(b => b.Queue == queue);
        }
    }

    public void Remove(Binding binding)
    {
        lock (_lock)
            _bindings.RemoveAll(binding.SameAs);
    }

    /// <summary>
    /// Removes the subscription. The broker deletes an auto-delete queue when its last consumer
    /// goes, so such a queue and its bindings are removed with its last subscription, unless
    /// another subscription on the queue is starting.
    /// </summary>
    public void Remove(Subscription subscription)
    {
        lock (_lock)
        {
            AmqpQueue queue = subscription.Queue;
            if (
                !_subscriptions.Remove(subscription)
                || !queue.AutoDelete
                || _subscriptions.Exists(s => s.Queue == queue)
            )
                return;
            if (_starting.Contains(queue))
                _orphaned.Add(queue);
            else if (_queues.Remove(queue))
                _bindings.RemoveAll(b => b.Queue == queue);
        }
    }

    public void RemoveExchange(string name)
    {
        lock (_lock)
        {
            _exchanges.Remove(name);
            _bindings.RemoveAll(b => b.Source == name || (b.ToExchange && b.Destination == name));
        }
    }

    public void RemoveQueue(string name)
    {
        lock (_lock)
        {
            _queues.RemoveAll(q => q.Name == name);
            _bindings.RemoveAll(b => !b.ToExchange && b.DestinationName == name);
        }
    }

    public Subscription[] Subscriptions()
    {
        lock (_lock)
            return [.. _subscriptions];
    }

    /// <summary>
    /// Declares everything again on a new connection. A failing item is logged and skipped. A
    /// refused subscription tries again beside the restore. An auto-delete queue that lost its
    /// last subscription in the meantime is deleted at the end if it is unused, because the broker
    /// deletes such a queue only after it had a consumer.
    /// </summary>
    public async Task RestoreAsync(AmqpClient.Session session, CancellationToken cancellationToken)
    {
        AmqpExchange[] exchanges;
        AmqpQueue[] queues;
        Binding[] bindings;
        Subscription[] subscriptions;
        lock (_lock)
        {
            exchanges = [.. _exchanges.Values];
            queues = [.. _queues];
            bindings = [.. _bindings];
            subscriptions = [.. _subscriptions];
        }
        if (
            exchanges.Length
                + queues.Length
                + bindings.Length
                + subscriptions.Length
                + _declared.Count
            == 0
        )
            return;
        session.Ops = await session
            .Connection.OpenChannelAsync(cancellationToken)
            .ConfigureAwait(false);

        foreach (AmqpExchange x in exchanges)
            await TryAsync(session, $"exchange {x.Name}", ch =>
                    x.DeclareAsync(ch, cancellationToken)
                )
                .ConfigureAwait(false);
        foreach (AmqpQueue q in queues)
            await TryAsync(session, $"queue {q.Name}", async ch =>
                {
                    _declared.Remove(q);
                    await q.DeclareAsync(ch, cancellationToken).ConfigureAwait(false);
                    _declared.Add(q);
                })
                .ConfigureAwait(false);
        foreach (Binding b in bindings)
            await TryAsync(session, $"binding {b.Source} -> {b.DestinationName}", ch =>
                    BindAsync(ch, b, cancellationToken)
                )
                .ConfigureAwait(false);
        foreach (Subscription s in subscriptions.Where(s => !s.IsStopped))
        {
            try
            {
                await s.ResumeAsync(session.Connection, declare: false, cancellationToken)
                    .ConfigureAwait(false);
            }
            catch (ChannelClosedException e)
            {
                _ = s.ResumeLaterAsync(session.Connection, e, restoring: true);
            }
        }

        AmqpQueue[] stale;
        lock (_lock)
            stale =
            [
                .. _declared.Where(q => q.AutoDelete && !_queues.Exists(r => r.Name == q.Name)),
            ];
        foreach (AmqpQueue q in stale)
        {
            try
            {
                await session
                    .Ops.QueueDeleteAsync(
                        q.Name,
                        ifUnused: true,
                        cancellationToken: cancellationToken
                    )
                    .ConfigureAwait(false);
            }
            catch (ChannelClosedException e)
            {
                // 406: the queue is in use and stays
                if (e.ReplyCode != 406)
                    Log.StaleQueueNotDeleted(client.Logger, q.Name, e.Message);
                session.Ops = await session
                    .Connection.OpenChannelAsync(cancellationToken)
                    .ConfigureAwait(false);
            }
        }
        _declared.Clear();
    }

    /// <summary>
    /// Declares a recorded queue and its bindings again on <paramref name="channel"/>. Not a
    /// server-named queue, which would get another name. It holds the lock of the client's
    /// declare, bind, unbind and delete calls from its look at the record to its last bind, so
    /// none of them runs in between. The stop of the last subscription of an auto-delete queue
    /// takes the queue out of the record without that lock. If that happens during the declare,
    /// the queue is deleted again if it is unused.
    /// </summary>
    public Task RestoreQueueAsync(
        AmqpQueue queue,
        AmqpChannel channel,
        CancellationToken cancellationToken
    ) =>
        client.WithOpsLockAsync(
            async () =>
            {
                lock (_lock)
                {
                    if (queue.RequestedName.Length == 0 || !_queues.Contains(queue))
                        return;
                }
                await queue.DeclareAsync(channel, cancellationToken).ConfigureAwait(false);
                bool forgotten;
                List<Binding> bindings;
                lock (_lock)
                {
                    forgotten = !_queues.Contains(queue);
                    bindings = _bindings.FindAll(b => b.Queue == queue);
                }
                if (forgotten)
                {
                    await channel
                        .QueueDeleteAsync(
                            queue.Name,
                            ifUnused: true,
                            cancellationToken: cancellationToken
                        )
                        .ConfigureAwait(false);
                    return;
                }
                foreach (Binding b in bindings)
                    await BindAsync(channel, b, cancellationToken).ConfigureAwait(false);
            },
            cancellationToken
        );

    internal static Task BindAsync(
        AmqpChannel channel,
        Binding b,
        CancellationToken cancellationToken
    ) =>
        b.ToExchange
            ? channel.ExchangeBindAsync(
                b.Destination,
                b.Source,
                b.Key,
                b.Arguments,
                cancellationToken
            )
            : channel.QueueBindAsync(
                b.DestinationName,
                b.Source,
                b.Key,
                b.Arguments,
                cancellationToken
            );

    private async Task TryAsync(
        AmqpClient.Session session,
        string what,
        Func<AmqpChannel, Task> action
    )
    {
        try
        {
            await action(session.Ops!).ConfigureAwait(false);
        }
        catch (ChannelClosedException e)
        {
            Log.RestoreFailed(client.Logger, e, what);
            if (session.Ops!.IsClosed)
                session.Ops = await session
                    .Connection.OpenChannelAsync(CancellationToken.None)
                    .ConfigureAwait(false);
        }
    }
}
