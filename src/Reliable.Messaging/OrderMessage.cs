namespace Reliable.Messaging;

/// <summary>
/// The sample message. Kind lets the producer ask for a behaviour the drills need:
/// "normal", "slow" (handler waits SlowMs first), "fail-once" (first delivery throws) or "poison" (always throws).
/// </summary>
public sealed record OrderMessage(string Kind, string Sku, int Quantity, int SlowMs = 0)
{
    public const string TypeName = "order-line";
}
