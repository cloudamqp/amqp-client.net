using System.Diagnostics;
using System.Net.Security;
using System.Security.Authentication;
using System.Security.Cryptography.X509Certificates;
using Xunit;

namespace CloudAMQP.Amqp.Tests.LowLevel;

/// <summary>
/// Run against the broker in <c>AMQPS_URL</c>, whose certificate is signed by the CA in the PEM
/// file <c>AMQPS_CA_CERT</c> and names <c>localhost</c> but not <c>127.0.0.1</c>. Skipped unless
/// both are set.
/// </summary>
public class TlsTests : LowLevelTest
{
    private const string NoTls = "AMQPS_URL or AMQPS_CA_CERT is not set";

    private static readonly string? Url = Environment.GetEnvironmentVariable("AMQPS_URL");

    private static readonly string? CaCert = Environment.GetEnvironmentVariable("AMQPS_CA_CERT");

    public static bool Configured => Url is not null && CaCert is not null;

    private static ConnectionOptions Tls => ConnectionOptions.Parse(Url!);

    /// <summary>Trusts the CA in <c>AMQPS_CA_CERT</c>, as an application trusts a private CA.</summary>
    private static ConnectionOptions TrustingTheCa(Action? called = null) =>
        Tls with
        {
            CertificateValidation = (_, certificate, chain, errors) =>
            {
                called?.Invoke();
                if ((errors & ~SslPolicyErrors.RemoteCertificateChainErrors) != 0)
                    return false;
                using X509Certificate2 ca = X509CertificateLoader.LoadCertificateFromFile(CaCert!);
                chain!.ChainPolicy.TrustMode = X509ChainTrustMode.CustomRootTrust;
                chain.ChainPolicy.CustomTrustStore.Add(ca);
                return chain.Build((X509Certificate2)certificate!);
            },
        };

    [Fact(Skip = NoTls, SkipUnless = nameof(Configured))]
    public async Task An_untrusted_certificate_is_rejected_by_default()
    {
        await Assert.ThrowsAsync<AuthenticationException>(() => ConnectAsync(Tls));
    }

    [Fact(Skip = NoTls, SkipUnless = nameof(Configured))]
    public async Task A_host_name_that_is_not_in_the_certificate_is_rejected()
    {
        await ConnectAsync(TrustingTheCa());

        await Assert.ThrowsAsync<AuthenticationException>(() =>
            ConnectAsync(TrustingTheCa() with { Host = "127.0.0.1" })
        );
    }

    [Fact(Skip = NoTls, SkipUnless = nameof(Configured))]
    public async Task Verify_peer_off_connects_to_an_untrusted_broker_and_round_trips_a_large_body()
    {
        AmqpConnection conn = await ConnectAsync(Tls with { VerifyPeer = false });
        AmqpChannel ch = await conn.OpenChannelAsync(Ct);
        string queue = await TempQueueAsync(ch);
        byte[] body = RandomBytes(3 * 1024 * 1024 + 7);

        await PublishConfirmedAsync(ch, "", queue, body);

        Message? msg = await ch.BasicGetAsync(queue, true, Ct);
        Assert.True(body.AsSpan().SequenceEqual(msg!.Body.Span));
    }

    [Fact(Skip = NoTls, SkipUnless = nameof(Configured))]
    public async Task A_CertificateValidation_callback_decides_whether_to_trust_the_broker()
    {
        int calls = 0;

        AmqpConnection conn = await ConnectAsync(
            TrustingTheCa(() => Interlocked.Increment(ref calls))
        );

        Assert.Equal(1, calls);
        await TempQueueAsync(await conn.OpenChannelAsync(Ct));
    }

    [Fact(Skip = NoTls, SkipUnless = nameof(Configured))]
    public async Task A_CertificateValidation_callback_that_refuses_wins_over_verify_peer_off()
    {
        int calls = 0;

        await Assert.ThrowsAsync<AuthenticationException>(() =>
            ConnectAsync(
                Tls with
                {
                    VerifyPeer = false,
                    CertificateValidation = (_, _, _, _) =>
                    {
                        Interlocked.Increment(ref calls);
                        return false;
                    },
                }
            )
        );

        Assert.Equal(1, calls);
    }

    [Fact(Skip = NoTls, SkipUnless = nameof(Configured))]
    public async Task AmqpClient_publishes_and_consumes_over_tls()
    {
        await using var client = new AmqpClient(TrustingTheCa());
        await client.StartAsync(Ct);
        AmqpQueue queue = await client.QueueAsync(cancellationToken: Ct);

        await queue.PublishAsync("over tls", cancellationToken: Ct);

        await foreach (Message message in queue.ConsumeAsync(cancellationToken: Ct))
        {
            Assert.Equal("over tls", message.BodyString);
            await message.AckAsync(Ct);
            break;
        }
    }

    [Fact(Skip = NoTls, SkipUnless = nameof(Configured))]
    public async Task Plain_amqp_to_the_tls_port_fails_fast()
    {
        var sw = Stopwatch.StartNew();

        await Assert.ThrowsAsync<ConnectionClosedException>(() =>
            ConnectAsync(Tls with { Tls = false })
        );

        Assert.True(sw.Elapsed < TimeSpan.FromSeconds(3), $"Took {sw.Elapsed}");
    }
}
