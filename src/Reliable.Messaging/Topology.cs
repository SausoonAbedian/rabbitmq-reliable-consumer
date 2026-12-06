using RabbitMQ.Client;

namespace Reliable.Messaging;

/// <summary>
/// The names of one consumer's exchange and queues, all derived from a prefix, so several services can each
/// own a set: prefix "bookings" gives bookings.work, bookings.delay.5s, bookings.parking-lot.
/// </summary>
public sealed record TopologyNames(string Prefix)
{
    /// <summary>The names this repo's own producer, consumer and drills use.</summary>
    public static readonly TopologyNames Default = new("reliable");

    public string WorkExchange => $"{Prefix}.work";
    public string WorkQueue => $"{Prefix}.work";
    public string WorkRoutingKey => "work";
    public string ParkingLotQueue => $"{Prefix}.parking-lot";

    /// <summary>
    /// One delay queue per tier, named by its delay. Queue TTL is fixed when a queue is declared and cannot be
    /// changed later, so a different tier set (for example the drill's 2,4,6 s) gets its own queues instead of
    /// clashing with the existing ones.
    /// </summary>
    public string DelayQueue(TimeSpan delay) => $"{Prefix}.delay.{(int)delay.TotalSeconds}s";
}

/// <summary>
/// Declares every exchange and queue. Declaring is idempotent: running it again with the same arguments is a
/// no-op, so both the producer and the consumer call it at start-up.
/// </summary>
public static class Topology
{
    public static async Task DeclareAsync(IChannel channel, RetryPolicy retryPolicy, TopologyNames? names = null,
        CancellationToken ct = default)
    {
        names ??= TopologyNames.Default;
        await channel.ExchangeDeclareAsync(names.WorkExchange, ExchangeType.Direct, durable: true, autoDelete: false,
            cancellationToken: ct);
        await channel.QueueDeclareAsync(names.WorkQueue, durable: true, exclusive: false, autoDelete: false,
            cancellationToken: ct);
        await channel.QueueBindAsync(names.WorkQueue, names.WorkExchange, names.WorkRoutingKey,
            cancellationToken: ct);

        foreach (var delay in retryPolicy.Tiers)
        {
            // Messages sit here, unconsumed, until the queue TTL expires; then the broker dead-letters them back
            // to the work exchange. Every message in one queue has the same TTL, so the head always expires first.
            var arguments = new Dictionary<string, object?>
            {
                ["x-message-ttl"] = (int)delay.TotalMilliseconds,
                ["x-dead-letter-exchange"] = names.WorkExchange,
                ["x-dead-letter-routing-key"] = names.WorkRoutingKey,
            };
            await channel.QueueDeclareAsync(names.DelayQueue(delay), durable: true, exclusive: false,
                autoDelete: false, arguments: arguments, cancellationToken: ct);
        }

        await channel.QueueDeclareAsync(names.ParkingLotQueue, durable: true, exclusive: false, autoDelete: false,
            cancellationToken: ct);
    }
}
