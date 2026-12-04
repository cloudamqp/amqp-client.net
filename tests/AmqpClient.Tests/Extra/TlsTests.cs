#pragma warning disable xUnit1051 // Reproduction tests: delays and helper calls use their own time limits
using System.Security.Authentication;
using System.Security.Cryptography;
using Xunit;

namespace CloudAMQP.Amqp.Tests.Extra;

/// <summary>Needs a broker with a self-signed certificate for "localhost" on AMQPS_PORT.</summary>
public class TlsTests
{
    private static readonly string Port = Environment.GetEnvironmentVariable("AMQPS_PORT")
        ?? "5676";

    private static CancellationToken Ct => TestContext.Current.CancellationToken;

    [Fact]
    public async Task Untrusted_certificate_is_rejected_by_default()
    {
        Exception ex = await Assert.ThrowsAnyAsync<Exception>(async () =>
        {
            await using AmqpConnection conn = await AmqpConnection.ConnectAsync(
                $"amqps://guest:guest@localhost:{Port}/",
                Ct
            );
        });
        Assert.True(
            ex is AuthenticationException || ex.InnerException is AuthenticationException,
            $"expected an AuthenticationException, got {ex}"
        );
    }

    [Fact]
    public async Task Host_name_mismatch_is_rejected_even_when_the_chain_is_pinned()
    {
        // 127.0.0.1 is not in the certificate's SAN (only DNS:localhost)
        Exception ex = await Assert.ThrowsAnyAsync<Exception>(async () =>
        {
            await using AmqpConnection conn = await AmqpConnection.ConnectAsync(
                $"amqps://guest:guest@127.0.0.1:{Port}/",
                Ct
            );
        });
        Assert.True(
            ex is AuthenticationException || ex.InnerException is AuthenticationException,
            $"expected an AuthenticationException, got {ex}"
        );
    }

    [Theory]
    [InlineData("false")]
    [InlineData("none")]
    [InlineData("0")]
    public async Task Verify_peer_off_connects_and_round_trips_a_multi_frame_body(string value)
    {
        await using AmqpConnection conn = await AmqpConnection.ConnectAsync(
            $"amqps://guest:guest@localhost:{Port}/?verify_peer={value}",
            Ct
        );
        AmqpChannel ch = await conn.OpenChannelAsync(Ct);
        QueueDeclareResult q = await ch.QueueDeclareAsync(
            "",
            durable: false,
            exclusive: true,
            autoDelete: false,
            cancellationToken: Ct
        );
        byte[] body = RandomNumberGenerator.GetBytes(3 * 1024 * 1024 + 7);
        await ch.BasicPublishConfirmAsync(body, "", q.QueueName, cancellationToken: Ct);
        Message? msg = await ch.BasicGetAsync(q.QueueName, true, Ct);
        Assert.True(body.AsSpan().SequenceEqual(msg!.Body.Span));
    }

    [Theory]
    [InlineData("FALSE")]
    [InlineData("no")]
    [InlineData("off")]
    [InlineData("")]
    public async Task Other_spellings_of_verify_peer_keep_verification_on(string value)
    {
        await Assert.ThrowsAnyAsync<Exception>(async () =>
        {
            await using AmqpConnection conn = await AmqpConnection.ConnectAsync(
                $"amqps://guest:guest@localhost:{Port}/?verify_peer={value}",
                Ct
            );
        });
    }

    [Fact]
    public async Task High_level_client_works_over_tls_with_a_validation_callback()
    {
        bool called = false;
        ConnectionOptions options = ConnectionOptions.Parse(
            $"amqps://guest:guest@localhost:{Port}/"
        ) with
        {
            CertificateValidation = (_, cert, _, _) =>
            {
                called = true;
                return cert is not null;
            },
        };
        await using AmqpConnection conn = await AmqpConnection.ConnectAsync(options, Ct);
        Assert.True(called);
        AmqpChannel ch = await conn.OpenChannelAsync(Ct);
        Assert.False(ch.IsClosed);
    }

    [Fact]
    public async Task Plain_amqp_against_the_tls_port_fails_fast_instead_of_hanging()
    {
        var sw = System.Diagnostics.Stopwatch.StartNew();
        await Assert.ThrowsAnyAsync<Exception>(async () =>
        {
            await using AmqpConnection conn = await AmqpConnection.ConnectAsync(
                $"amqp://guest:guest@localhost:{Port}/?connect_timeout=5",
                Ct
            );
        });
        Assert.True(sw.Elapsed < TimeSpan.FromSeconds(8), $"took {sw.Elapsed}");
    }
}
