    using Microsoft.EntityFrameworkCore;

var builder = WebApplication.CreateBuilder(args);
builder.Services.AddEndpointsApiExplorer();
builder.Services.AddSwaggerGen();
builder.Services.AddDbContext<ReceiverDb>(o => o.UseNpgsql(builder.Configuration.GetConnectionString("Db")));
builder.Services.AddHostedService<ReceiverEventConsumer>();

var app = builder.Build();
app.UseSwagger();
app.UseSwaggerUI();

using (var scope = app.Services.CreateScope())
    scope.ServiceProvider.GetRequiredService<ReceiverDb>().Database.EnsureCreated();

// Bieżący status i historia przesyłki po numerze
app.MapGet("/api/tracking/{number}", async (string number, ReceiverDb db) =>
{
    var history = await db.History.AsNoTracking()
        .Where(h => h.ShipmentNumber == number)
        .OrderBy(h => h.Id) // kolejność zapisu = kolejność zdarzeń w partycji
        .Select(h => new { h.OccurredAt, h.Status, h.Description })
        .ToListAsync();

    if (history.Count == 0)
        return Results.NotFound(new { error = $"Nie znaleziono przesyłki {number}." });

    return Results.Ok(new
    {
        shipmentNumber = number,
        currentStatus = history[^1].Status,
        failedAttempts = history.Count(h => h.Status == "DeliveryFailed"),
        history
    });
});

app.Run();
