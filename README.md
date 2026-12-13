# System obsługi przesyłek kurierskich (Kafka, event-driven)

Projekt semestralny z architektury oprogramowania. Trzy moduły (nadawca, kurier, odbiorca) komunikują się
**wyłącznie przez zdarzenia w Apache Kafka**. Opis architektury, diagramy C4 oraz zalety i wady rozwiązania są w
[docs/dokumentacja.md](docs/dokumentacja.md).

## Wymagania

- Visual Studio 2022 w wersji 17.8 lub nowszej (obciążenie „ASP.NET i tworzenie aplikacji internetowych”) albo samo .NET 8 SDK
- .NET 8 SDK
- Docker Desktop (z Docker Compose v2)
- Wolne porty: 5432 (PostgreSQL), 9092 (Kafka), 5001, 5002, 5003 (aplikacje)

## Uruchomienie

1. Infrastruktura (Kafka + PostgreSQL), w katalogu głównym repozytorium:

   ```
   docker compose up -d --wait
   ```

2. Aplikacje. Wariant A (Visual Studio 2022): otwórz `CourierSystem.sln`, prawy przycisk na rozwiązaniu →
   **Configure Startup Projects…** → **Multiple startup projects** → ustaw **Start** dla `Sender.Api`,
   `Courier.Api` i `Receiver.Api` (`Shared` zostaje na *None*) → **F5**.

   Wariant B (terminal), trzy osobne okna:

   ```
   dotnet run --project src/Sender.Api
   dotnet run --project src/Courier.Api
   dotnet run --project src/Receiver.Api
   ```

3. Swagger każdego modułu:

   | Moduł | Swagger |
   |---|---|
   | Nadawca | http://localhost:5001/swagger |
   | Kurier | http://localhost:5002/swagger |
   | Odbiorca | http://localhost:5003/swagger |

Bazy `courier` i `receiver` oraz ich tabele tworzą się automatycznie przy pierwszym starcie. Temat Kafki
`shipment-events` (3 partycje) też tworzy się automatycznie.

## Dane startowe

Przy starcie `Sender.Api` publikuje trzy zdarzenia `ShipmentRegistered` (przesyłki `PK0000000001`, `PK0000000002`,
`PK0000000003`). Identyfikatory zdarzeń są deterministyczne, więc ponowny start nie tworzy duplikatów.
Wyłączenie: `"Seed": { "Enabled": false }` w `src/Sender.Api/appsettings.json`.

## Scenariusz demonstracyjny (Swagger)

1. **Odbiorca** `GET /api/tracking/PK0000000001` → status `Registered`, jeden wpis w historii.
2. **Nadawca** `POST /api/shipments` → zwraca nowy numer; po chwili jest widoczny w module odbiorcy i kuriera.
3. **Kurier** `GET /api/courier/pickups` → trzy przesyłki do odebrania.
4. **Kurier** `POST /api/courier/shipments/PK0000000002/pickup`, potem `GET /api/courier/deliveries`
   (odpowiedź 202 oznacza, że zdarzenie zostało opublikowane; projekcja aktualizuje się po ułamku sekundy).
5. **Kurier** `POST .../PK0000000002/deliver` → **Odbiorca** pokazuje `Delivered`.
6. Zwrot po 3 próbach: `pickup` dla `PK0000000001`, następnie trzy razy `fail`
   (po każdym wywołaniu odczekaj chwilę) → **Odbiorca** pokazuje `ReturnedToSender`, `failedAttempts: 3`.
7. Kod 404 dla nieistniejącego numeru, 409 dla niedozwolonego przejścia (np. `deliver` przesyłki, której nie odebrano).

### Pokaz odporności na duplikaty

*Restart nadawcy:* zatrzymaj i uruchom `Sender.Api`. Seed publikuje te same zdarzenia drugi raz, a historia
w module odbiorcy się nie zmienia.

*Ponowne odtworzenie całego tematu:* zatrzymaj `Receiver.Api` i zresetuj offset jego grupy konsumenckiej,
a następnie uruchom go ponownie:

```
docker compose exec kafka /opt/kafka/bin/kafka-consumer-groups.sh --bootstrap-server localhost:9092 --group receiver-module --topic shipment-events --reset-offsets --to-earliest --execute
```

Wszystkie zdarzenia zostaną dostarczone drugi raz, a historia i `failedAttempts` pozostaną bez zmian.
To samo działa dla modułu kuriera (`--group courier-module`).

## Zatrzymanie i czyszczenie

```
docker compose down
```

Kafka i PostgreSQL nie mają wolumenów, więc `down` usuwa wszystkie dane (czysty start przy następnym uruchomieniu).
