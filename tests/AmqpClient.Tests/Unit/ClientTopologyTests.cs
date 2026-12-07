using Xunit;

namespace CloudAMQP.Amqp.Tests.Unit;

public class ClientTopologyTests
{
    private static Subscription Subscribe(Topology topology, AmqpQueue queue)
    {
        var subscription = new Subscription(queue.Client, queue, null, new SubscribeOptions());
        topology.Add(subscription);
        return subscription;
    }

    [Fact]
    public void Bindings_with_equal_nested_argument_values_are_the_same()
    {
        static Topology.Binding Binding(object? value) =>
            new(false, null, "q", "x", "", new Dictionary<string, object?> { ["arg"] = value });

        Assert.True(Binding(new byte[] { 1, 2 }).SameAs(Binding(new byte[] { 1, 2 })));
        Assert.True(
            Binding(new ReadOnlyMemory<byte>([1, 2]))
                .SameAs(Binding(new ReadOnlyMemory<byte>([1, 2])))
        );
        Assert.True(
            Binding(new object?[] { "a", 1, null })
                .SameAs(Binding(new List<object?> { "a", 1, null }))
        );
        Assert.True(
            Binding(new Dictionary<string, object?> { ["k"] = new List<object?> { "a" } })
                .SameAs(
                    Binding(new Dictionary<string, object?> { ["k"] = new List<object?> { "a" } })
                )
        );
        Assert.True(Binding(new byte[] { 1, 2 }).SameAs(Binding(new ReadOnlyMemory<byte>([1, 2]))));
        Assert.True(Binding(new ReadOnlyMemory<byte>([1, 2])).SameAs(Binding(new byte[] { 1, 2 })));
        Assert.False(Binding(new byte[] { 1, 2 }).SameAs(Binding(new byte[] { 1, 3 })));
        Assert.False(
            Binding(new List<object?> { "a" }).SameAs(Binding(new List<object?> { "a", "b" }))
        );
        Assert.False(
            Binding(new Dictionary<string, object?> { ["k"] = new List<object?> { "a" } })
                .SameAs(
                    Binding(new Dictionary<string, object?> { ["k"] = new List<object?> { "b" } })
                )
        );
        Assert.False(Binding(new byte[] { 1 }).SameAs(Binding(new object[] { (byte)1 })));
    }

    [Fact]
    public void A_binding_keeps_the_argument_values_it_was_created_with()
    {
        var kinds = new List<object?> { "a" };
        var arguments = new Dictionary<string, object?> { ["kinds"] = kinds };
        var binding = new Topology.Binding(false, null, "q", "x", "", arguments);

        kinds.Add("b");
        arguments["more"] = 1;

        var same = new Dictionary<string, object?> { ["kinds"] = new List<object?> { "a" } };
        Assert.True(binding.SameAs(new Topology.Binding(false, null, "q", "x", "", same)));
        Assert.False(binding.SameAs(new Topology.Binding(false, null, "q", "x", "", arguments)));
    }

    [Fact]
    public async Task Removing_the_last_subscription_forgets_an_auto_delete_queue()
    {
        await using var client = new AmqpClient("amqp://localhost");
        var topology = new Topology(client);
        var queue = new AmqpQueue(client, "q", new QueueOptions { AutoDelete = true });
        topology.AddOrGet(queue);
        Subscription first = Subscribe(topology, queue);
        Subscription second = Subscribe(topology, queue);

        topology.Remove(first);
        Assert.Same(queue, topology.FindQueue("q"));

        topology.Remove(second);
        Assert.Null(topology.FindQueue("q"));
    }

    [Fact]
    public async Task A_removed_subscription_is_unfinished_until_it_has_finished()
    {
        await using var client = new AmqpClient("amqp://localhost");
        var topology = new Topology(client);
        var queue = new AmqpQueue(client, "q", new QueueOptions());
        Subscription removed = Subscribe(topology, queue);
        Subscription recorded = Subscribe(topology, queue);

        topology.Remove(removed);
        Assert.Equal([recorded], topology.Subscriptions());
        Assert.Equal([removed, recorded], topology.Unfinished());

        topology.Finished(removed);
        Assert.Equal([recorded], topology.Unfinished());
    }

    [Fact]
    public async Task A_starting_subscription_keeps_an_auto_delete_queue_until_it_is_removed()
    {
        await using var client = new AmqpClient("amqp://localhost");
        var topology = new Topology(client);
        var queue = new AmqpQueue(client, "q", new QueueOptions { AutoDelete = true });
        topology.AddOrGet(queue);
        Subscription first = Subscribe(topology, queue);

        topology.Starting(queue);
        topology.Remove(first);
        Assert.Same(queue, topology.FindQueue("q"));

        Subscription second = Subscribe(topology, queue);
        Assert.Same(queue, topology.FindQueue("q"));

        topology.Remove(second);
        Assert.Null(topology.FindQueue("q"));
    }

    [Fact]
    public async Task A_subscription_that_fails_to_start_takes_an_orphaned_queue_with_it()
    {
        await using var client = new AmqpClient("amqp://localhost");
        var topology = new Topology(client);
        var queue = new AmqpQueue(client, "q", new QueueOptions { AutoDelete = true });
        topology.AddOrGet(queue);
        Subscription first = Subscribe(topology, queue);

        topology.Starting(queue);
        topology.Starting(queue);
        topology.Remove(first);
        topology.NotStarted(queue);
        Assert.Same(queue, topology.FindQueue("q"));

        topology.NotStarted(queue);
        Assert.Null(topology.FindQueue("q"));
    }

    [Fact]
    public async Task A_subscription_that_fails_to_start_keeps_a_queue_that_had_none()
    {
        await using var client = new AmqpClient("amqp://localhost");
        var topology = new Topology(client);
        var queue = new AmqpQueue(client, "q", new QueueOptions { AutoDelete = true });
        topology.AddOrGet(queue);

        topology.Starting(queue);
        topology.NotStarted(queue);

        Assert.Same(queue, topology.FindQueue("q"));
    }

    [Fact]
    public async Task Removing_the_last_subscription_keeps_a_queue_that_is_not_auto_delete()
    {
        await using var client = new AmqpClient("amqp://localhost");
        var topology = new Topology(client);
        var queue = new AmqpQueue(client, "q", new QueueOptions());
        topology.AddOrGet(queue);

        topology.Remove(Subscribe(topology, queue));

        Assert.Same(queue, topology.FindQueue("q"));
    }

    [Fact]
    public async Task Removing_a_subscription_that_never_started_keeps_an_auto_delete_queue()
    {
        await using var client = new AmqpClient("amqp://localhost");
        var topology = new Topology(client);
        var queue = new AmqpQueue(client, "q", new QueueOptions { AutoDelete = true });
        topology.AddOrGet(queue);

        topology.Remove(new Subscription(client, queue, null, new SubscribeOptions()));

        Assert.Same(queue, topology.FindQueue("q"));
    }
}
