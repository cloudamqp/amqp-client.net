using Xunit;

namespace CloudAMQP.Amqp.Tests.Unit;

public class ReconnectDelayTests
{
    [Fact]
    public void Negative_delays_are_rejected()
    {
        TimeSpan negative = TimeSpan.FromSeconds(-1);

        Assert.Throws<ArgumentOutOfRangeException>(() =>
            new AmqpClient("amqp://localhost", new ClientOptions { ReconnectDelay = negative })
        );
        Assert.Throws<ArgumentOutOfRangeException>(() =>
            new AmqpClient("amqp://localhost", new ClientOptions { MaxReconnectDelay = negative })
        );
    }

    [Fact]
    public async Task The_delay_doubles_per_failure_with_jitter()
    {
        await using var client = new AmqpClient("amqp://localhost");

        for (int failures = 0; failures < 5; failures++)
        {
            double seconds = Math.Pow(2, failures);
            for (int i = 0; i < 100; i++)
                Assert.InRange(
                    client.Backoff(failures),
                    TimeSpan.FromSeconds(seconds * 0.75),
                    TimeSpan.FromSeconds(seconds * 1.25)
                );
        }
    }

    [Fact]
    public async Task The_delay_never_exceeds_MaxReconnectDelay()
    {
        await using var client = new AmqpClient("amqp://localhost");

        for (int failures = 5; failures < 20; failures++)
        {
            TimeSpan[] delays = [.. Enumerable.Range(0, 100).Select(_ => client.Backoff(failures))];

            Assert.All(delays, delay =>
                Assert.InRange(delay, TimeSpan.FromSeconds(18), TimeSpan.FromSeconds(30))
            );
            Assert.True(delays.Distinct().Count() > 1);
        }
    }

    [Fact]
    public async Task The_delay_stays_at_MaxReconnectDelay_after_more_failures_than_an_int_holds()
    {
        await using var client = new AmqpClient("amqp://localhost");

        foreach (long failures in new[] { int.MaxValue, int.MaxValue + 1L, long.MaxValue })
            Assert.InRange(
                client.Backoff(failures),
                TimeSpan.FromSeconds(18),
                TimeSpan.FromSeconds(30)
            );
    }
}
