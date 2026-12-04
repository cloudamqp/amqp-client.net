using Xunit;

namespace CloudAMQP.Amqp.Tests.Unit;

public class StopTimeoutTests
{
    [Theory]
    [InlineData(-2)]
    [InlineData(-1000)]
    [InlineData(4294967295d)]
    public void A_timeout_that_the_wait_cannot_use_is_rejected(double milliseconds)
    {
        var options = new ClientOptions { StopTimeout = TimeSpan.FromMilliseconds(milliseconds) };

        var error = Assert.Throws<ArgumentOutOfRangeException>(() =>
            new AmqpClient("amqp://localhost", options)
        );
        Assert.Equal(nameof(ClientOptions.StopTimeout), error.ParamName);
    }

    [Theory]
    [InlineData(-1)]
    [InlineData(0)]
    [InlineData(4294967294d)]
    public async Task No_wait_no_limit_and_the_longest_wait_are_accepted(double milliseconds)
    {
        var options = new ClientOptions { StopTimeout = TimeSpan.FromMilliseconds(milliseconds) };

        await using var client = new AmqpClient("amqp://localhost", options);
        await client.StopAsync();
    }
}
