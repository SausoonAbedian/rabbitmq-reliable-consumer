using RabbitMQ.Client;
using RabbitMQ.Client.Events;
using RabbitMQ.Client.Exceptions;

namespace Reliable.Messaging;

/// <summary>
/// Consumes the work queue with manual acks and a bounded prefetch. For each delivery:
/// inbox + handler in one transaction, then ack. On failure, the message is republished (with confirm) to the
/// next delay tier, or to the parking lot when the tiers are used up, and only then is the original acked.
/// If the process dies at any point before the ack, the broker redelivers and the inbox decides.
/// </summary>
public sealed class ReliableConsumer : IAsyncDisposable
{
    private readonly IConnection _connection;
    private readonly Inbox _inbox;
    private readonly RetryPolicy _retryPolicy;
    private readonly ushort _prefetch;
    private readonly ushort _concurrency;
    private readonly TopologyNames _names;
    private IChannel? _consumeChannel;
    private ReliablePublisher? _publisher;

    /// <param name="names">The queues to consume and retry through; <see cref="TopologyNames.Default"/> if null.</param>
    /// <param name="concurrency">How many deliveries are handled at the same time (1: one after another).</param>
    public ReliableConsumer(IConnection connection, Inbox inbox, RetryPolicy retryPolicy, ushort prefetch = 5,
        TopologyNames? names = null, ushort concurrency = 1)
    {
        _connection = connection;
        _inbox = inbox;
        _retryPolicy = retryPolicy;
        _prefetch = prefetch;
        _concurrency = concurrency;
        _names = names ?? TopologyNames.Default;
    }

    public TopologyNames Names => _names;

    public async Task StartAsync(CancellationToken ct = default)
    {
        _publisher = await ReliablePublisher.CreateAsync(_connection, ct: ct);
        _consumeChannel = await _connection.CreateChannelAsync(
            new CreateChannelOptions(publisherConfirmationsEnabled: false, publisherConfirmationTrackingEnabled: false,
                consumerDispatchConcurrency: _concurrency), ct);
        await Topology.DeclareAsync(_consumeChannel, _retryPolicy, _names, ct);

        // At most this many unacked messages are held by this consumer; the rest wait in the queue.
        await _consumeChannel.BasicQosAsync(prefetchSize: 0, prefetchCount: _prefetch, global: false, ct);

        var consumer = new AsyncEventingBasicConsumer(_consumeChannel);
        consumer.ReceivedAsync += OnReceivedAsync;
        await _consumeChannel.BasicConsumeAsync(_names.WorkQueue, autoAck: false, consumer, ct);
        JsonLog.Write("consumer-started", fields: new
        {
            queue = _names.WorkQueue,
            prefetch = _prefetch,
            concurrency = _concurrency,
            retryTiersSeconds = _retryPolicy.ToString(),
        });
    }

    private async Task OnReceivedAsync(object sender, BasicDeliverEventArgs ea)
    {
        var properties = ea.BasicProperties;
        var messageId = properties.MessageId;
        var attempt = MessageHeaders.ReadInt(properties.Headers, MessageHeaders.Attempt);

        if (string.IsNullOrEmpty(messageId))
        {
            // Without an id the inbox cannot protect it; park it at once rather than process it unsafely.
            var orphan = new InboundMessage("(none)", properties.Type ?? "unknown", attempt, ea.Redelivered,
                ea.Body.ToArray(), properties.CorrelationId, properties.Headers);
            await ParkAsync(ea, orphan, "message has no message-id property");
            return;
        }

        // The body memory belongs to the client and is reused after this handler returns: copy it.
        var message = new InboundMessage(messageId, properties.Type ?? "unknown", attempt, ea.Redelivered,
            ea.Body.ToArray(), properties.CorrelationId, properties.Headers);
        var correlationId = properties.CorrelationId;
        JsonLog.Write("received", messageId,
            new { attempt, redelivered = ea.Redelivered, type = message.MessageType, correlationId });

        InboxOutcome outcome;
        try
        {
            outcome = await _inbox.ProcessAsync(message, CancellationToken.None);
        }
        catch (Exception ex)
        {
            JsonLog.Write("failed", messageId, new { attempt, error = ex.Message, correlationId });
            await RetryOrParkAsync(ea, message, ex);
            return;
        }

        JsonLog.Write(outcome == InboxOutcome.Processed ? "processed" : "duplicate-skipped", messageId,
            new { attempt, redelivered = ea.Redelivered, correlationId });
        await AckAsync(ea, messageId);
    }

    private async Task RetryOrParkAsync(BasicDeliverEventArgs ea, InboundMessage message, Exception error)
    {
        var delay = _retryPolicy.NextDelay(message.Attempt);
        if (delay is null)
        {
            await ParkAsync(ea, message,
                $"failed after {message.Attempt + 1} deliveries ({message.Attempt} retries): {error.Message}");
            return;
        }

        var properties = CopyProperties(ea.BasicProperties);
        properties.Headers![MessageHeaders.Attempt] = message.Attempt + 1;
        properties.Headers[MessageHeaders.LastError] = Truncate(error.Message);
        var delayQueue = _names.DelayQueue(delay.Value);
        try
        {
            // Default exchange: the routing key is the queue name.
            await _publisher!.PublishAsync("", delayQueue, properties, message.Body);
        }
        catch (Exception ex)
        {
            // Not acked: the broker will redeliver the original, and the retry is attempted again.
            JsonLog.Write("retry-publish-failed", message.MessageId, new { error = ex.Message });
            return;
        }

        JsonLog.Write("retry-scheduled", message.MessageId, new
        {
            attempt = message.Attempt + 1,
            delaySeconds = (int)delay.Value.TotalSeconds,
            queue = delayQueue,
            correlationId = message.CorrelationId,
        });
        await AckAsync(ea, message.MessageId);
    }

    private async Task ParkAsync(BasicDeliverEventArgs ea, InboundMessage message, string reason)
    {
        var properties = CopyProperties(ea.BasicProperties);
        properties.Headers![MessageHeaders.FailureReason] = Truncate(reason);
        properties.Headers[MessageHeaders.ParkedAt] = DateTime.UtcNow.ToString("O");
        try
        {
            await _publisher!.PublishAsync("", _names.ParkingLotQueue, properties, message.Body);
        }
        catch (Exception ex)
        {
            JsonLog.Write("park-publish-failed", message.MessageId, new { error = ex.Message });
            return;
        }

        JsonLog.Write("parked", message.MessageId, new { attempt = message.Attempt, reason, correlationId = message.CorrelationId });
        await AckAsync(ea, message.MessageId);
    }

    private async Task AckAsync(BasicDeliverEventArgs ea, string messageId)
    {
        try
        {
            await _consumeChannel!.BasicAckAsync(ea.DeliveryTag, multiple: false);
        }
        catch (Exception ex) when (ex is AlreadyClosedException or OperationInterruptedException)
        {
            // The channel closed (for example the broker restarted) after the work committed. The broker will
            // redeliver; the inbox will report it as a duplicate. This is the duplicate window.
            JsonLog.Write("ack-failed", messageId, new { error = ex.GetType().Name });
        }
    }

    private static BasicProperties CopyProperties(IReadOnlyBasicProperties source) => new()
    {
        MessageId = source.MessageId,
        CorrelationId = source.CorrelationId,
        Type = source.Type,
        ContentType = source.ContentType,
        Persistent = true,
        // Our own headers are carried over; the broker's dead-letter history (x-death, x-first-death-*,
        // x-last-death-*) is not, because the broker owns it and the attempt header already counts retries.
        Headers = source.Headers is null
            ? new Dictionary<string, object?>()
            : source.Headers.Where(h => !h.Key.Contains("death", StringComparison.Ordinal))
                .ToDictionary(h => h.Key, h => h.Value),
    };

    private static string Truncate(string value) => value.Length <= 500 ? value : value[..500];

    public async ValueTask DisposeAsync()
    {
        if (_consumeChannel is not null) await _consumeChannel.DisposeAsync();
        if (_publisher is not null) await _publisher.DisposeAsync();
    }
}
