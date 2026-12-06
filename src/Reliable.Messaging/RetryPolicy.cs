namespace Reliable.Messaging;

/// <summary>
/// The delay tiers. Each tier is one retry, so three tiers mean four deliveries in all before a message is parked.
/// </summary>
public sealed class RetryPolicy
{
    public static readonly TimeSpan[] DefaultTiers =
        [TimeSpan.FromSeconds(5), TimeSpan.FromSeconds(30), TimeSpan.FromMinutes(5)];

    public IReadOnlyList<TimeSpan> Tiers { get; }

    public RetryPolicy(IReadOnlyList<TimeSpan> tiers)
    {
        if (tiers.Count == 0) throw new ArgumentException("At least one retry tier is needed.", nameof(tiers));
        Tiers = tiers;
    }

    /// <summary>Reads RETRY_TIERS_SECONDS, for example "2,4,6". Falls back to 5 s, 30 s, 5 min.</summary>
    public static RetryPolicy FromEnvironment()
    {
        var value = Environment.GetEnvironmentVariable("RETRY_TIERS_SECONDS");
        if (string.IsNullOrWhiteSpace(value)) return new RetryPolicy(DefaultTiers);
        var tiers = value.Split(',', StringSplitOptions.RemoveEmptyEntries | StringSplitOptions.TrimEntries)
            .Select(s => TimeSpan.FromSeconds(int.Parse(s)))
            .ToArray();
        return new RetryPolicy(tiers);
    }

    /// <summary>The delay before the next delivery, or null when the retries are used up.</summary>
    /// <param name="attempt">Retries already made: 0 for the first delivery.</param>
    public TimeSpan? NextDelay(int attempt) => attempt < Tiers.Count ? Tiers[attempt] : null;

    public override string ToString() => string.Join(",", Tiers.Select(t => (int)t.TotalSeconds));
}
