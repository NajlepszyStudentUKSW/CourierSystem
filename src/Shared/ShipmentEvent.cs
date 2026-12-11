using System.Security.Cryptography;
using System.Text;

namespace Shared;

public static class EventTypes
{
    public const string Registered = "ShipmentRegistered";
    public const string PickedUp = "ShipmentPickedUp";
    public const string Delivered = "ShipmentDelivered";
    public const string DeliveryFailed = "DeliveryFailed";
    public const string ReturnedToSender = "ShipmentReturnedToSender";
}

/// <summary>
/// Jedyny kontrakt między modułami. Każda zmiana stanu przesyłki to osobne zdarzenie
/// z unikalnym EventId. Pola adresowe są wypełnione tylko w ShipmentRegistered.
/// </summary>
public record ShipmentEvent(
    Guid EventId,
    string ShipmentNumber,
    string Type,
    DateTime OccurredAt,
    string? SenderName = null,
    string? SenderAddress = null,
    string? RecipientName = null,
    string? RecipientAddress = null,
    string? Note = null);

public static class DeterministicGuid
{
    /// <summary>Ten sam tekst zawsze daje ten sam Guid (dane startowe, zdarzenie zwrotu).</summary>
    public static Guid From(string text) => new(MD5.HashData(Encoding.UTF8.GetBytes(text)));
}
