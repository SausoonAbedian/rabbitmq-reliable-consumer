using RabbitMQ.Client;

namespace Reliable.Messaging;

/// <summary>
/// Names and declaration of every exchange and queue. Declaring is idempotent: running it again with the same
/// arguments is a no-op, so both the producer and the consumer call it at start-up.
/// </summary>
public static class Topology
{
    public const string WorkExchange = "reliable.work";
    public const string WorkQueue = "reliable.work";
    public const string WorkRoutingKey = "work";
    public const string ParkingLotQueue = "reliable.parking-lot";

    /// <summary>
    /// One delay queue per tier, named by its delay. Queue TTL is fixed when a queue is declared and cannot be
    /// changed later, so a different tier set (for example the drill's 2,4,6 s) gets its own queues instead of
    /// clashing with the existing ones.
    /// </summary>
    public static string DelayQueue(TimeSpan delay) => $"reliable.delay.{(int)delay.TotalSeconds}s";

    public static async Task DeclareAsync(IChannel channel, RetryPolicy retryPolicy, CancellationToken ct = default)
    {
        await channel.ExchangeDeclareAsync(WorkExchange, ExchangeType.Direct, durable: true, autoDelete: false,
            cancellationToken: ct);
        await channel.QueueDeclareAsync(WorkQueue, durable: true, exclusive: false, autoDelete: false,
            cancellationToken: ct);
        await channel.QueueBindAsync(WorkQueue, WorkExchange, WorkRoutingKey, cancellationToken: ct);

        foreach (var delay in retryPolicy.Tiers)
        {
            // Messages sit here, unconsumed, until the queue TTL expires; then the broker dead-letters them back
            // to the work exchange. Every message in one queue has the same TTL, so the head always expires first.
            var arguments = new Dictionary<string, object?>
            {
                ["x-message-ttl"] = (int)delay.TotalMilliseconds,
                ["x-dead-letter-exchange"] = WorkExchange,
                ["x-dead-letter-routing-key"] = WorkRoutingKey,
            };
            await channel.QueueDeclareAsync(DelayQueue(delay), durable: true, exclusive: false, autoDelete: false,
                arguments: arguments, cancellationToken: ct);
        }

        await channel.QueueDeclareAsync(ParkingLotQueue, durable: true, exclusive: false, autoDelete: false,
            cancellationToken: ct);
    }
}
