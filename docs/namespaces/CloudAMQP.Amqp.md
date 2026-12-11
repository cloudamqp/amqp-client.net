---
uid: CloudAMQP.Amqp
summary: *content
---
The `CloudAMQP.AmqpClient` package. Start with <xref:CloudAMQP.Amqp.AmqpClient>.

**High-level API.** It reconnects and declares its topology again after a reconnect.

- <xref:CloudAMQP.Amqp.AmqpClient>, with <xref:CloudAMQP.Amqp.ClientOptions>
- <xref:CloudAMQP.Amqp.Credentials>, for OAuth 2 tokens and rotated passwords
- <xref:CloudAMQP.Amqp.AmqpQueue> and <xref:CloudAMQP.Amqp.AmqpExchange>, with <xref:CloudAMQP.Amqp.QueueOptions> and <xref:CloudAMQP.Amqp.ExchangeOptions>
- <xref:CloudAMQP.Amqp.Subscription>, with <xref:CloudAMQP.Amqp.SubscribeOptions>

**Low-level API.** Each method is 1 AMQP method. It does not reconnect.

- <xref:CloudAMQP.Amqp.AmqpConnection>
- <xref:CloudAMQP.Amqp.AmqpChannel>, <xref:CloudAMQP.Amqp.AmqpConsumer> and <xref:CloudAMQP.Amqp.QueueDeclareResult>
- <xref:CloudAMQP.Amqp.ReturnedMessage>

**Connection settings.** Both APIs use these types.

- <xref:CloudAMQP.Amqp.ConnectionOptions> and <xref:CloudAMQP.Amqp.TcpKeepalive>

**Messages.** Both APIs use these types.

- <xref:CloudAMQP.Amqp.Message> and <xref:CloudAMQP.Amqp.MessageProperties>

**Serialization, compression and encryption.**

- <xref:CloudAMQP.Amqp.MessageCodecs>
- Serializers: <xref:CloudAMQP.Amqp.IMessageSerializer>, <xref:CloudAMQP.Amqp.JsonMessageSerializer> and <xref:CloudAMQP.Amqp.TextMessageSerializer>
- Transforms: <xref:CloudAMQP.Amqp.IMessageTransform>, <xref:CloudAMQP.Amqp.MessageContext>, <xref:CloudAMQP.Amqp.RpcRole>, <xref:CloudAMQP.Amqp.GzipTransform> and <xref:CloudAMQP.Amqp.AesGcmEncryption>
- Encryption keys: <xref:CloudAMQP.Amqp.IEncryptionKeyProvider> and <xref:CloudAMQP.Amqp.StaticKeyRing>

**Errors.** All exceptions derive from <xref:CloudAMQP.Amqp.AmqpException>.

- Connection and channel: <xref:CloudAMQP.Amqp.ConnectionClosedException>, <xref:CloudAMQP.Amqp.ChannelClosedException>, <xref:CloudAMQP.Amqp.TlsAuthenticationException> and <xref:CloudAMQP.Amqp.AmqpProtocolException>
- Publish: <xref:CloudAMQP.Amqp.PublishNackedException>, <xref:CloudAMQP.Amqp.PublishReturnedException> and <xref:CloudAMQP.Amqp.PublishOutcomeUnknownException>
- Consume: <xref:CloudAMQP.Amqp.ConsumerCancelledException> and <xref:CloudAMQP.Amqp.MessageDecodeException>

**From the `CloudAMQP.AmqpClient.Hosting` package.**

- <xref:CloudAMQP.Amqp.AmqpClientHealthCheck>
