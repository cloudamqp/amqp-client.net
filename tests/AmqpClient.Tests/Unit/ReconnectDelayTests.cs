using Xunit;

namespace CloudAMQP.Amqp.Tests.Unit;

public class ReconnectDelayTests
{
    [Fact]
    public async Task The_delay_doubles_per_failure_with_jitter()
    {
        await using var client = new AmqpClient("amqp://localhost");

        for (int failures = 0; failures < 4; failures++)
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

        for (int failures = 0; failures < 20; failures++)
        for (int i = 0; i < 100; i++)
            Assert.InRange(client.Backoff(failures), TimeSpan.Zero, TimeSpan.FromSeconds(30));
    }
}
