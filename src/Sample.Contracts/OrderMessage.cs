namespace Reliable.Sample;

/// <summary>
/// The sample message, shared by the producer and the sample handler (linked into both projects). It is not
/// part of src/Reliable.Messaging: a service that copies that folder brings its own message contract.
/// Kind lets the producer ask for a behaviour the drills need:
/// "normal", "slow" (handler waits SlowMs first), "fail-once" (first delivery throws) or "poison" (always throws).
/// </summary>
public sealed record OrderMessage(string Kind, string Sku, int Quantity, int SlowMs = 0)
{
    public const string TypeName = "order-line";
}
