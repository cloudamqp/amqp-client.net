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
    public async Task Removing_the_last_subscription_keeps_an_exclusive_queue()
    {
        await using var client = new AmqpClient("amqp://localhost");
        var topology = new Topology(client);
        var queue = new AmqpQueue(client, "q", new QueueOptions { Exclusive = true });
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
