using System.Collections.Concurrent;
using System.Net;
using System.Net.Security;
using System.Net.Sockets;
using System.Security.Authentication;
using System.Security.Cryptography;
using System.Security.Cryptography.X509Certificates;
using System.Text.Json;
using CloudAMQP.Amqp.Tests.HighLevel;
using CloudAMQP.Amqp.Tests.Support;
using CloudAMQP.Amqp.Tests.Unit;
using Microsoft.Extensions.Logging;
using Xunit;

namespace CloudAMQP.Amqp.Tests.Extra;

/// <summary>
/// Evidence for the findings under "Encryption and logging" and "Options" in issue 18. Each test
/// names its finding and says whether it fails on main (it asserts what a fix should do) or passes
/// (it documents what happens today).
/// </summary>
public class OptionsAndEncryptionFindingsTests
{
    private const string DirectReplyTo = "amq.rabbitmq.reply-to";
    private static readonly byte[] Key = RandomNumberGenerator.GetBytes(32);
    private static readonly byte[] Plaintext = "attack at dawn, bring snacks"u8.ToArray();

    private static CancellationToken Ct => TestContext.Current.CancellationToken;

    private static MessageContext Context(Properties p) => new(p, "ex", "rk");

    // ---- Encryption ----

    // Finding: the associated data does not cover correlation ID, reply-to, type and timestamp.
    // Passes on main and documents it. The other rows are properties the issue does not name.
    [Theory]
    [InlineData(nameof(Properties.CorrelationId))]
    [InlineData(nameof(Properties.ReplyTo))]
    [InlineData(nameof(Properties.Type))]
    [InlineData(nameof(Properties.Timestamp))]
    [InlineData(nameof(Properties.AppId))]
    [InlineData(nameof(Properties.UserId))]
    [InlineData(nameof(Properties.Expiration))]
    [InlineData(nameof(Properties.Priority))]
    [InlineData("x-tenant")]
    public async Task A_changed_property_outside_the_associated_data_still_decrypts(string field)
    {
        var aes = new AesGcmEncryption("k1", Key);
        var sent = new Properties
        {
            ContentType = "text/plain",
            MessageId = "m1",
            CorrelationId = "call-1",
            ReplyTo = "replies-of-alice",
            Type = "invoice.paid",
            Timestamp = DateTimeOffset.FromUnixTimeSeconds(1_700_000_000),
            AppId = "billing",
            UserId = "alice",
            Expiration = "60000",
            Priority = 1,
            Headers = new Dictionary<string, object?> { ["x-tenant"] = "alice" },
        };
        ReadOnlyMemory<byte> body = await aes.EncodeAsync(Plaintext, Context(sent), Ct);
        Properties p = PropertiesTests.Decode(PropertiesTests.Encode(sent));
        switch (field)
        {
            case nameof(Properties.CorrelationId):
                p.CorrelationId = "call-2";
                break;
            case nameof(Properties.ReplyTo):
                p.ReplyTo = "replies-of-mallory";
                break;
            case nameof(Properties.Type):
                p.Type = "invoice.cancelled";
                break;
            case nameof(Properties.Timestamp):
                p.Timestamp = DateTimeOffset.FromUnixTimeSeconds(1_900_000_000);
                break;
            case nameof(Properties.AppId):
                p.AppId = "other";
                break;
            case nameof(Properties.UserId):
                p.UserId = "mallory";
                break;
            case nameof(Properties.Expiration):
                p.Expiration = null;
                break;
            case nameof(Properties.Priority):
                p.Priority = 9;
                break;
            default:
                p.Headers![field] = "mallory";
                break;
        }

        Assert.Equal(Plaintext, (await aes.DecodeAsync(body, Context(p), Ct)).ToArray());
    }

    // Finding: a ciphertext can be attached to another RPC call. Passes on main and documents it:
    // a party that reads the request queue and publishes, without the key, answers a call with an
    // encrypted message it took from another queue.
    [Fact]
    public async Task An_encrypted_message_from_another_queue_is_accepted_as_an_rpc_reply()
    {
        await using var names = new Names();
        await using var victim = await Clients.StartAsync(
            options: new ClientOptions { Codecs = Clients.Encrypted(1) }
        );
        var payments = await victim.QueueAsync(names.Queue("payments"), cancellationToken: Wait.Ct);
        await payments.PublishAsync("pay 100 to Bob", cancellationToken: Wait.Ct);

        await using var attacker = await AmqpConnection.ConnectAsync(Broker.Uri, Wait.Ct);
        AmqpChannel channel = await attacker.OpenChannelAsync(Wait.Ct);
        Message? captured = await channel.BasicGetAsync(payments.Name, noAck: true, Wait.Ct);
        Assert.NotNull(captured);
        Assert.False(Bytes.Contains(captured.Body, "Bob"));
        string rpcQueue = names.Queue("rpc");
        await channel.QueueDeclareAsync(rpcQueue, cancellationToken: Wait.Ct);
        AmqpConsumer requests = await channel.BasicConsumeAsync(
            rpcQueue,
            noAck: true,
            cancellationToken: Wait.Ct
        );

        Task<Message> call = victim.RpcCallAsync(
            rpcQueue,
            "is invoice 7 paid?",
            Wait.Timeout,
            cancellationToken: Wait.Ct
        );
        Message request = await Wait.For(NextAsync(requests));
        await channel.BasicPublishAsync(
            captured.Body,
            "",
            request.Properties.ReplyTo!,
            new Properties
            {
                ContentType = captured.Properties.ContentType,
                Headers = captured.Properties.Headers,
                CorrelationId = request.Properties.CorrelationId,
            },
            cancellationToken: Wait.Ct
        );

        Message reply = await Wait.For(call);
        Assert.Equal("pay 100 to Bob", reply.Parse<string>());
    }

    // Finding: as above. Passes on main and documents that the request itself, sent back, is
    // accepted as its reply. Request and reply have the same correlation ID, so a fix that
    // authenticates only the correlation ID does not stop this.
    [Fact]
    public async Task An_rpc_request_that_is_sent_back_is_accepted_as_its_own_reply()
    {
        await using var names = new Names();
        await using var victim = await Clients.StartAsync(
            options: new ClientOptions { Codecs = Clients.Encrypted(1) }
        );
        await using var attacker = await AmqpConnection.ConnectAsync(Broker.Uri, Wait.Ct);
        AmqpChannel channel = await attacker.OpenChannelAsync(Wait.Ct);
        string rpcQueue = names.Queue("rpc");
        await channel.QueueDeclareAsync(rpcQueue, cancellationToken: Wait.Ct);
        AmqpConsumer requests = await channel.BasicConsumeAsync(
            rpcQueue,
            noAck: true,
            cancellationToken: Wait.Ct
        );

        Task<Message> call = victim.RpcCallAsync(
            rpcQueue,
            "is invoice 7 paid?",
            Wait.Timeout,
            cancellationToken: Wait.Ct
        );
        Message request = await Wait.For(NextAsync(requests));
        Assert.False(Bytes.Contains(request.Body, "invoice"));
        await channel.BasicPublishAsync(
            request.Body,
            "",
            request.Properties.ReplyTo!,
            new Properties
            {
                ContentType = request.Properties.ContentType,
                Headers = request.Properties.Headers,
                CorrelationId = request.Properties.CorrelationId,
            },
            cancellationToken: Wait.Ct
        );

        Message reply = await Wait.For(call);
        Assert.Equal("is invoice 7 paid?", reply.Parse<string>());
    }

    // About the suggested fix, not a finding. Passes on main: the broker replaces the reply-to of
    // a direct reply-to request, so the request cannot authenticate the reply-to it was sent with.
    [Fact]
    public async Task The_broker_rewrites_the_reply_to_of_a_direct_reply_to_request()
    {
        await using var connection = await AmqpConnection.ConnectAsync(Broker.Uri, Wait.Ct);
        AmqpChannel channel = await connection.OpenChannelAsync(Wait.Ct);
        await channel.BasicConsumeAsync(DirectReplyTo, noAck: true, cancellationToken: Wait.Ct);
        string queue = (
            await channel.QueueDeclareAsync(
                "",
                durable: false,
                exclusive: true,
                cancellationToken: Wait.Ct
            )
        ).QueueName;
        AmqpConsumer requests = await channel.BasicConsumeAsync(
            queue,
            noAck: true,
            cancellationToken: Wait.Ct
        );

        await channel.BasicPublishAsync(
            Plaintext,
            "",
            queue,
            new Properties { ReplyTo = DirectReplyTo },
            cancellationToken: Wait.Ct
        );

        Message request = await Wait.For(NextAsync(requests));
        Assert.NotEqual(DirectReplyTo, request.Properties.ReplyTo);
    }

    // Finding: no limit for messages per key with random 96-bit nonces. Passes on main and
    // documents that each nonce is 12 random bytes, with no fixed part and no counter, also across
    // 2 transforms that share a key. That nothing counts the messages of a key is read from the
    // code: the transform has no state but the key provider.
    [Fact]
    public async Task Every_message_gets_12_random_nonce_bytes_without_a_counter()
    {
        const int Messages = 2000;
        AesGcmEncryption[] transforms =
        [
            new AesGcmEncryption("k1", Key),
            new AesGcmEncryption("k1", Key),
        ];
        var nonces = new HashSet<string>();
        var firstHalves = new HashSet<string>();
        var secondHalves = new HashSet<string>();
        for (int i = 0; i < Messages; i++)
        {
            ReadOnlyMemory<byte> body = await transforms[i % 2]
                .EncodeAsync(Plaintext, Context(new Properties()), Ct);
            nonces.Add(Convert.ToHexString(body.Span[..12]));
            firstHalves.Add(Convert.ToHexString(body.Span[..6]));
            secondHalves.Add(Convert.ToHexString(body.Span[6..12]));
        }

        Assert.Equal(Messages, nonces.Count);
        Assert.Equal(Messages, firstHalves.Count);
        Assert.Equal(Messages, secondHalves.Count);
    }

    // Finding: a key from a custom IEncryptionKeyProvider is not checked to be 32 bytes. Fails on
    // main: no exception, the message is encrypted with the short key.
    [Theory]
    [InlineData(16)]
    [InlineData(24)]
    public async Task A_key_from_a_custom_provider_that_is_not_32_bytes_is_refused(int length)
    {
        var aes = new AesGcmEncryption(new OneKeyProvider(RandomNumberGenerator.GetBytes(length)));

        await Assert.ThrowsAnyAsync<Exception>(() =>
            aes.EncodeAsync(Plaintext, Context(new Properties()), Ct).AsTask()
        );
    }

    // Finding: as above. Passes on main and documents the effect: a 16-byte key gives AES-128-GCM
    // (the same key decrypts the body outside the client) and the header still says aes-256-gcm.
    [Fact]
    public async Task A_16_byte_key_from_a_custom_provider_encrypts_with_aes_128_as_aes_256_gcm()
    {
        byte[] shortKey = RandomNumberGenerator.GetBytes(16);
        var aes = new AesGcmEncryption(new OneKeyProvider(shortKey));
        var p = new Properties();

        ReadOnlyMemory<byte> body = await aes.EncodeAsync(Plaintext, Context(p), Ct);

        Assert.Equal("aes-256-gcm", p.Headers![AesGcmEncryption.AlgorithmHeader]);
        byte[] decrypted = new byte[Plaintext.Length];
        using var aes128 = new AesGcm(shortKey, 16);
        aes128.Decrypt(
            body.Span[..12],
            body.Span[12..^16],
            body.Span[^16..],
            decrypted,
            AesGcmEncryption.AssociatedData(p)
        );
        Assert.Equal(Plaintext, decrypted);
    }

    // Finding: as above. Passes on main and documents the error for a length that AES does not
    // have: a CryptographicException from the runtime, which does not name the key ID.
    [Theory]
    [InlineData(0)]
    [InlineData(20)]
    [InlineData(33)]
    public async Task A_key_of_no_aes_length_from_a_custom_provider_fails_inside_the_runtime(
        int length
    )
    {
        var aes = new AesGcmEncryption(new OneKeyProvider(new byte[length]));

        var error = await Assert.ThrowsAsync<CryptographicException>(() =>
            aes.EncodeAsync(Plaintext, Context(new Properties()), Ct).AsTask()
        );
        Assert.DoesNotContain("kms-1", error.Message, StringComparison.Ordinal);
    }

    // ---- Logging ----

    // Finding: Log.Connected gets the ConnectionOptions object, which has a public Password. Fails
    // on main: a logger that serializes the state of the entry writes the password.
    [Fact]
    public async Task The_client_gives_its_logger_no_object_that_holds_the_password()
    {
        var logger = new RecordingLogger();
        await using (await Clients.StartAsync(options: new ClientOptions { Logger = logger })) { }

        LogEntry connected = Assert.Single(logger.Entries, e => e.Id == 1);
        Assert.DoesNotContain(
            "\"Password\"",
            JsonSerializer.Serialize(connected.State),
            StringComparison.Ordinal
        );
    }

    // ---- TLS ----

    // Finding: verify_peer=false in a URI turns off certificate validation without a log line.
    // Passes on main and documents it: with the parameter the client accepts a self-signed
    // certificate for another name, and the only log entry is the usual "connected".
    [Fact]
    public async Task Verify_peer_false_accepts_a_self_signed_certificate_and_logs_no_warning()
    {
        ConnectionOptions broker = ConnectionOptions.Parse(Broker.Uri);
        using X509Certificate2 certificate = SelfSignedCertificate();
        using var listener = new TcpListener(IPAddress.Loopback, 0);
        listener.Start();
        using var stop = CancellationTokenSource.CreateLinkedTokenSource(Wait.Ct);
        Task proxy = TerminateTlsAsync(listener, certificate, broker, stop.Token);
        string uri =
            $"amqps://{Uri.EscapeDataString(broker.User)}:{Uri.EscapeDataString(broker.Password)}"
            + $"@127.0.0.1:{((IPEndPoint)listener.LocalEndpoint).Port}"
            + $"/{Uri.EscapeDataString(broker.VirtualHost)}";

        await Assert.ThrowsAsync<AuthenticationException>(() =>
            AmqpConnection.ConnectAsync(uri, Wait.Ct)
        );

        var logger = new RecordingLogger();
        await using (
            var client = await Clients.StartAsync(
                uri + "?verify_peer=false",
                new ClientOptions { Logger = logger }
            )
        )
        {
            await client.QueueAsync(cancellationToken: Wait.Ct);
            Assert.True(client.Connection!.Options.Tls);
        }
        await stop.CancelAsync();
        await proxy;

        LogEntry entry = Assert.Single(logger.Entries);
        Assert.Equal(LogLevel.Information, entry.Level);
        Assert.StartsWith(
            "AMQP client connected to amqps://",
            entry.Text,
            StringComparison.Ordinal
        );
        Assert.DoesNotContain("verif", entry.Text, StringComparison.OrdinalIgnoreCase);
    }

    // Finding: there is no option for certificate revocation checks or TLS protocol versions.
    // Passes on main and documents it: no public property of ConnectionOptions can carry either.
    [Fact]
    public void ConnectionOptions_has_no_setting_for_revocation_checks_or_tls_versions()
    {
        Type[] carriers =
        [
            typeof(X509RevocationMode),
            typeof(X509ChainPolicy),
            typeof(SslProtocols),
            typeof(SslClientAuthenticationOptions),
        ];

        Assert.DoesNotContain(typeof(ConnectionOptions).GetProperties(), p =>
            carriers.Contains(Nullable.GetUnderlyingType(p.PropertyType) ?? p.PropertyType)
            || p.Name.Contains("Revocation", StringComparison.OrdinalIgnoreCase)
            || p.Name.Contains("Protocol", StringComparison.OrdinalIgnoreCase)
        );
    }

    // ---- Options ----

    // Finding: Keepalive, MaxPendingWriteBytes and ConnectTimeout are not validated. Fails on main:
    // Validate accepts every one of these values.
    [Theory]
    [InlineData("keepalive 0:0:0")]
    [InlineData("keepalive -1:10:3")]
    [InlineData("max pending write bytes 0")]
    [InlineData("max pending write bytes -2")]
    [InlineData("connect timeout 0")]
    [InlineData("connect timeout -5 s")]
    [InlineData("connect timeout 60 days")]
    public void Validate_rejects_a_value_that_cannot_work(string value)
    {
        ConnectionOptions options = value switch
        {
            "keepalive 0:0:0" => new ConnectionOptions { Keepalive = (0, 0, 0) },
            "keepalive -1:10:3" => new ConnectionOptions { Keepalive = (-1, 10, 3) },
            "max pending write bytes 0" => new ConnectionOptions { MaxPendingWriteBytes = 0 },
            "max pending write bytes -2" => new ConnectionOptions { MaxPendingWriteBytes = -2 },
            "connect timeout 0" => new ConnectionOptions { ConnectTimeout = TimeSpan.Zero },
            "connect timeout -5 s" => new ConnectionOptions
            {
                ConnectTimeout = TimeSpan.FromSeconds(-5),
            },
            _ => new ConnectionOptions { ConnectTimeout = TimeSpan.FromDays(60) },
        };

        Assert.Throws<ArgumentOutOfRangeException>(options.Validate);
    }

    // Finding: a keepalive value that the system refuses fails in CreateSocket and the socket is
    // not disposed. Fails on main: every attempt leaves 1 socket open until its finalizer runs.
    [Fact]
    public async Task A_keepalive_that_the_system_refuses_does_not_leave_the_socket_open()
    {
        const int Attempts = 100;
        var options = ConnectionOptions.Parse(Broker.Uri) with { Keepalive = (-1, 10, 3) };
        int before = Directory.GetFileSystemEntries("/dev/fd").Length;

        for (int i = 0; i < Attempts; i++)
            await Assert.ThrowsAnyAsync<Exception>(() => AmqpConnection.ConnectAsync(options, Ct));

        int opened = Directory.GetFileSystemEntries("/dev/fd").Length - before;
        Assert.True(opened < Attempts / 2, $"{opened} more open file descriptors");
    }

    // Finding: MaxPendingWriteBytes is not validated. Passes on main and documents what 0 does:
    // there is no limit, so a publisher never waits for a connection that sends nothing.
    [Fact]
    public async Task MaxPendingWriteBytes_zero_turns_the_limit_off()
    {
        await using var proxy = new TcpProxy();
        await using AmqpConnection connection = await AmqpConnection.ConnectAsync(
            ConnectionOptions.Parse(proxy.Uri("?heartbeat=0")) with
            {
                MaxPendingWriteBytes = 0,
            },
            Ct
        );
        AmqpChannel channel = await connection.OpenChannelAsync(Ct);
        proxy.Freeze();
        byte[] body = new byte[1024 * 1024];

        for (int i = 0; i < 32; i++)
        {
            Task publish = channel
                .BasicPublishAsync(body, "", "nowhere", cancellationToken: Ct)
                .AsTask();
            Assert.True(publish.IsCompleted, $"publish {i + 1} waited");
        }

        proxy.Cut();
    }

    // Finding: unknown URI query parameters are ignored without an error. Passes on main and
    // documents it: a misspelled or wrongly cased name leaves every option at its default.
    [Theory]
    [InlineData("heartbeat_interval=10")]
    [InlineData("hearbeat=10")]
    [InlineData("Heartbeat=10")]
    [InlineData("verify=verify_none")]
    public void An_unknown_query_parameter_is_ignored_without_an_error(string query)
    {
        Assert.Equal(
            ConnectionOptions.Parse("amqps://h"),
            ConnectionOptions.Parse($"amqps://h?{query}")
        );
    }

    // Finding: AmqpChannel.DisposeAsync catches AmqpException only. Fails on main, after the 30 s
    // that CloseAsync waits for close-ok: the TimeoutException leaves DisposeAsync.
    [Fact]
    public async Task Disposing_a_channel_does_not_throw_when_the_broker_does_not_answer_the_close()
    {
        await using var proxy = new TcpProxy();
        await using AmqpConnection connection = await AmqpConnection.ConnectAsync(
            proxy.Uri("?heartbeat=0"),
            Ct
        );
        AmqpChannel channel = await connection.OpenChannelAsync(Ct);
        proxy.FreezeReplies();

        Exception? error = await Record.ExceptionAsync(() => channel.DisposeAsync().AsTask());

        proxy.Unfreeze();
        Assert.Null(error);
    }

    private static async Task<Message> NextAsync(AmqpConsumer consumer)
    {
        await foreach (Message message in consumer.ReadAllAsync(Wait.Ct))
            return message;
        throw new InvalidOperationException("The consumer ended without a message");
    }

    private static X509Certificate2 SelfSignedCertificate()
    {
        using var rsa = RSA.Create(2048);
        var request = new CertificateRequest(
            "CN=not-the-broker",
            rsa,
            HashAlgorithmName.SHA256,
            RSASignaturePadding.Pkcs1
        );
        using X509Certificate2 ephemeral = request.CreateSelfSigned(
            DateTimeOffset.UtcNow.AddDays(-1),
            DateTimeOffset.UtcNow.AddDays(1)
        );
        // Loaded from PKCS #12, because macOS cannot serve TLS with a key that is only in memory
        return X509CertificateLoader.LoadPkcs12(ephemeral.Export(X509ContentType.Pfx, "x"), "x");
    }

    /// <summary>
    /// Accepts TLS with <paramref name="certificate"/> and forwards the plain bytes to the broker.
    /// </summary>
    private static async Task TerminateTlsAsync(
        TcpListener listener,
        X509Certificate2 certificate,
        ConnectionOptions broker,
        CancellationToken stop
    )
    {
        var served = new List<Task>();
        while (true)
        {
            TcpClient client;
            try
            {
                client = await listener.AcceptTcpClientAsync(stop);
            }
            catch (OperationCanceledException)
            {
                break;
            }
            served.Add(ServeAsync(client));
        }
        await Task.WhenAll(served);

        async Task ServeAsync(TcpClient client)
        {
            try
            {
                using var plain = new TcpClient();
                await using var tls = new SslStream(client.GetStream());
                await tls.AuthenticateAsServerAsync(
                    new SslServerAuthenticationOptions { ServerCertificate = certificate },
                    stop
                );
                await plain.ConnectAsync(broker.Host, broker.Port, stop);
                NetworkStream toBroker = plain.GetStream();
                await Task.WhenAny(
                    tls.CopyToAsync(toBroker, stop),
                    toBroker.CopyToAsync(tls, stop)
                );
            }
            catch (Exception)
            {
                // The client refused the certificate, or either side closed.
            }
            finally
            {
                client.Dispose();
            }
        }
    }

    private sealed class OneKeyProvider(byte[] key) : IEncryptionKeyProvider
    {
        public string CurrentKeyId => "kms-1";

        public ValueTask<ReadOnlyMemory<byte>> GetKeyAsync(
            string keyId,
            CancellationToken cancellationToken
        ) => ValueTask.FromResult<ReadOnlyMemory<byte>>(key);
    }

    private sealed record LogEntry(
        LogLevel Level,
        int Id,
        string Text,
        Dictionary<string, object?> State
    );

    private sealed class RecordingLogger : ILogger
    {
        public ConcurrentQueue<LogEntry> Entries { get; } = new();

        public IDisposable? BeginScope<TState>(TState state)
            where TState : notnull => null;

        public bool IsEnabled(LogLevel logLevel) => true;

        public void Log<TState>(
            LogLevel logLevel,
            EventId eventId,
            TState state,
            Exception? exception,
            Func<TState, Exception?, string> formatter
        ) =>
            Entries.Enqueue(
                new LogEntry(
                    logLevel,
                    eventId.Id,
                    formatter(state, exception),
                    new Dictionary<string, object?>(
                        state as IEnumerable<KeyValuePair<string, object?>> ?? []
                    )
                )
            );
    }
}
