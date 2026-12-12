using Microsoft.EntityFrameworkCore;

/// <summary>Jeden wpis historii = jedno zdarzenie. Unikalny indeks na EventId blokuje duplikaty.</summary>
public class HistoryEntry
{
    public long Id { get; set; }
    public Guid EventId { get; set; }
    public string ShipmentNumber { get; set; } = "";
    public string Status { get; set; } = "";
    public string Description { get; set; } = "";
    public DateTime OccurredAt { get; set; }
}

public class ReceiverDb : DbContext
{
    public ReceiverDb(DbContextOptions<ReceiverDb> options) : base(options) { }

    public DbSet<HistoryEntry> History => Set<HistoryEntry>();

    protected override void OnModelCreating(ModelBuilder modelBuilder)
    {
        modelBuilder.Entity<HistoryEntry>().HasIndex(h => h.EventId).IsUnique();
        modelBuilder.Entity<HistoryEntry>().HasIndex(h => h.ShipmentNumber);
    }
}
