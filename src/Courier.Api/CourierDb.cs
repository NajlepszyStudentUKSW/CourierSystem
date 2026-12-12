using Microsoft.EntityFrameworkCore;
using System.ComponentModel.DataAnnotations;

public static class CourierStatus
{
    public const string ToPickUp = "ToPickUp";
    public const string ToDeliver = "ToDeliver";
    public const string Delivered = "Delivered";
    public const string Returned = "Returned";
}

/// <summary>Lokalna projekcja przesyłki budowana wyłącznie ze zdarzeń.</summary>
public class CourierShipment
{
    [Key] public string Number { get; set; } = "";
    public string SenderName { get; set; } = "";
    public string SenderAddress { get; set; } = "";
    public string RecipientName { get; set; } = "";
    public string RecipientAddress { get; set; } = "";
    public string Status { get; set; } = CourierStatus.ToPickUp;
    public int FailedAttempts { get; set; }
}

/// <summary>Identyfikatory zdarzeń już zastosowanych. Chronią przed podwójnym przetworzeniem.</summary>
public class ProcessedEvent
{
    [Key] public Guid EventId { get; set; }
}

public class CourierDb : DbContext
{
    public CourierDb(DbContextOptions<CourierDb> options) : base(options) { }

    public DbSet<CourierShipment> Shipments => Set<CourierShipment>();
    public DbSet<ProcessedEvent> ProcessedEvents => Set<ProcessedEvent>();
}
