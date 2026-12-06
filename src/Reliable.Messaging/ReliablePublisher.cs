using RabbitMQ.Client;
using RabbitMQ.Client.Exceptions;

namespace Reliable.Messaging;

/// <summary>
/// Publishes persistent messages on a channel with publisher confirms. PublishAsync returns only when the
/// broker has confirmed the message (written it to a durable queue). While the broker is unreachable it keeps
/// retrying until the connection recovers or the deadline passes, so a broker restart delays a publish
/// instead of losing it. A retry after a lost confirm can publish the same message twice; the consumer's
/// inbox absorbs that.
/// </summary>
public sealed class ReliablePublisher : IAsyncDisposable
{
    private readonly IChannel _channel;
    private readonly TimeSpan _deadline;

    private ReliablePublisher(IChannel channel, TimeSpan deadline)
    {
        _channel = channel;
        _deadline = deadline;
    }

    public static async Task<ReliablePublisher> CreateAsync(IConnection connection, TimeSpan? deadline = null,
        CancellationToken ct = default)
    {
        // Tracking on: BasicPublishAsync awaits the broker's ack and throws PublishException on a nack or a return.
        var options = new CreateChannelOptions(publisherConfirmationsEnabled: true,
            publisherConfirmationTrackingEnabled: true);
        var channel = await connection.CreateChannelAsync(options, ct);
        return new ReliablePublisher(channel, deadline ?? TimeSpan.FromSeconds(90));
    }

    public IChannel Channel => _channel;

    public async Task PublishAsync(string exchange, string routingKey, BasicProperties properties, byte[] body,
        CancellationToken ct = default)
    {
        properties.Persistent = true;
        var started = DateTime.UtcNow;
        var tries = 0;
        while (true)
        {
            tries++;
            try
            {
                await _channel.BasicPublishAsync(exchange, routingKey, mandatory: true, basicProperties: properties,
                    body: body, cancellationToken: ct);
                if (tries > 1)
                    JsonLog.Write("publish-recovered", properties.MessageId, new { tries });
                return;
            }
            catch (PublishException ex) when (ex.IsReturn)
            {
                // Unroutable: no queue is bound. Retrying will not help.
                throw new InvalidOperationException(
                    $"Message {properties.MessageId} was returned as unroutable ({exchange}/{routingKey}).", ex);
            }
            catch (Exception ex) when (ex is AlreadyClosedException or OperationInterruptedException
                                           or PublishException or IOException)
            {
                if (DateTime.UtcNow - started > _deadline) throw;
                JsonLog.Write("publish-retry", properties.MessageId, new { tries, error = ex.GetType().Name });
                await Task.Delay(TimeSpan.FromSeconds(1), ct);
            }
        }
    }

    public async ValueTask DisposeAsync() => await _channel.DisposeAsync();
}
