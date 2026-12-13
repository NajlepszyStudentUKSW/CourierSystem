# Dokumentacja: system obsługi przesyłek kurierskich

## 1. Opis systemu

### 1.1 Użytkownicy i proces

| Użytkownik | Co robi | Moduł |
|---|---|---|
| Nadawca | rejestruje przesyłkę z danymi odbiorcy, dostaje numer | Sender.Api |
| Kurier | widzi przesyłki do odebrania i do doręczenia, potwierdza odbiór, doręczenie lub nieudaną próbę | Courier.Api |
| Odbiorca | po numerze sprawdza bieżący status i historię | Receiver.Api |

Proces: `Registered` → `PickedUp` → `Delivered`. Przy nieudanym doręczeniu: `DeliveryFailed` (do trzech razy).
Trzecia nieudana próba powoduje zdarzenie `ShipmentReturnedToSender`.

### 1.2 Moduły

Każdy moduł to osobna aplikacja ASP.NET Core 8 (minimal API + Swagger). Moduły nie znają swoich adresów,
łączy je tylko wspólny kontrakt zdarzenia (`Shared`) i temat Kafki `shipment-events`.

| Moduł | Zadania | Przechowywane dane | Publikuje | Konsumuje (grupa) |
|---|---|---|---|---|
| **Sender.Api** | rejestracja przesyłki, nadanie numeru `PK` + 10 cyfr, dane startowe | brak własnej bazy (stateless) | `ShipmentRegistered` | nic |
| **Courier.Api** | lista do odebrania/doręczenia, komendy kuriera, liczenie nieudanych prób, zwrot do nadawcy | baza `courier`: `Shipments` (projekcja), `ProcessedEvents` | `ShipmentPickedUp`, `ShipmentDelivered`, `DeliveryFailed`, `ShipmentReturnedToSender` | wszystkie (`courier-module`) |
| **Receiver.Api** | status i historia przesyłki | baza `receiver`: `History` (unikalny `EventId`) | nic | wszystkie (`receiver-module`) |

### 1.3 Zdarzenia

Jeden temat `shipment-events`, 3 partycje. **Klucz wiadomości = numer przesyłki**, więc wszystkie zdarzenia jednej
przesyłki trafiają do jednej partycji i są konsumowane po kolei. Każde zdarzenie ma własny `EventId` (Guid).

| Typ zdarzenia | Kto publikuje | Skutek w kurierze | Skutek w odbiorcy |
|---|---|---|---|
| `ShipmentRegistered` | Sender | nowa przesyłka `ToPickUp` | wpis `Registered` |
| `ShipmentPickedUp` | Courier (komenda) | `ToPickUp` → `ToDeliver` | wpis `PickedUp` |
| `DeliveryFailed` | Courier (komenda) | `FailedAttempts++`, przy 3. próbie publikacja zwrotu | wpis `DeliveryFailed` |
| `ShipmentDelivered` | Courier (komenda) | `ToDeliver` → `Delivered` | wpis `Delivered` |
| `ShipmentReturnedToSender` | Courier (konsument, po 3. próbie) | → `Returned` | wpis `ReturnedToSender` |

### 1.4 Najważniejsze klasy

| Klasa | Projekt | Rola |
|---|---|---|
| `ShipmentEvent`, `EventTypes` | Shared | kontrakt zdarzenia, jedyny element wspólny modułów |
| `EventPublisher` | Shared | producent Kafki (`acks=all`, idempotentny producent, klucz = numer przesyłki) |
| `EventConsumer` | Shared | pętla konsumenta: ręczne zatwierdzanie offsetu po obsłużeniu zdarzenia, ponowienie po błędzie |
| `TopicInitializer` | Shared | tworzy temat, jeśli nie istnieje |
| `DemoDataSeeder` | Sender | publikuje 3 przesyłki startowe z deterministycznymi `EventId` |
| `CourierDb`, `CourierShipment`, `ProcessedEvent` | Courier | projekcja przesyłek i rejestr przetworzonych zdarzeń |
| `CourierEventConsumer` | Courier | stosuje zdarzenia do projekcji, odrzuca duplikaty, liczy próby, publikuje zwrot |
| `ReceiverDb`, `HistoryEntry` | Receiver | historia zdarzeń z unikalnym indeksem `EventId` |
| `ReceiverEventConsumer` | Receiver | zapisuje wpis historii, jeśli `EventId` jest nowy |

### 1.5 Najważniejsze decyzje projektowe

- **Idempotencja po stronie konsumenta.** Offset jest zatwierdzany po przetworzeniu, więc zdarzenie może przyjść
  więcej niż raz (at-least-once). Kurier zapisuje `EventId` w `ProcessedEvents` w tej samej transakcji co zmianę projekcji,
  odbiorca ma unikalny indeks na `EventId`. Dzięki temu duplikat nie powiela wpisu w historii i nie zwiększa licznika prób.
- **Zwrot do nadawcy.** Liczy go konsument kuriera (a nie endpoint), bo tylko on widzi każde zdarzenie dokładnie raz
  (po deduplikacji). Zdarzenie zwrotu ma deterministyczny `EventId` (`MD5("<numer>:returned")`), więc jego ponowna
  publikacja po awarii jest odrzucana jako duplikat.
- **Maszyna stanów w projekcji.** Zdarzenie jest stosowane tylko z poprawnego stanu (np. `DeliveryFailed` tylko dla `ToDeliver`
  i tylko gdy prób jest mniej niż 3), więc nadmiarowe zdarzenia nie psują stanu.
- **Komendy kuriera** zwracają `202 Accepted`: walidują lokalną projekcję i publikują zdarzenie. Stan zmienia się dopiero po jego skonsumowaniu.
- **Dane startowe** jako zdarzenia z Sendera, bo żaden moduł nie może zapisać danych w bazie innego.

## 2. Diagramy C4

### 2.1 Poziom 1: kontekst systemu

```mermaid
C4Context
    title Kontekst systemu obsługi przesyłek kurierskich
    Person(nadawca, "Nadawca", "Wysyła przesyłki")
    Person(kurier, "Kurier", "Odbiera i doręcza przesyłki")
    Person(odbiorca, "Odbiorca", "Sprawdza status przesyłki")
    System(system, "System obsługi przesyłek", "Rejestracja, obsługa kuriera i śledzenie przesyłek")

    Rel(nadawca, system, "Rejestruje przesyłkę", "HTTP/JSON")
    Rel(kurier, system, "Potwierdza odbiór, doręczenie, nieudaną próbę", "HTTP/JSON")
    Rel(odbiorca, system, "Sprawdza status i historię", "HTTP/JSON")
```

### 2.2 Poziom 2: kontenery

```mermaid
C4Container
    title Kontenery systemu obsługi przesyłek kurierskich
    Person(nadawca, "Nadawca")
    Person(kurier, "Kurier")
    Person(odbiorca, "Odbiorca")

    System_Boundary(sys, "System obsługi przesyłek") {
        Container(sender, "Sender.Api", "ASP.NET Core 8, Swagger", "Rejestracja przesyłki, nadawanie numeru, dane startowe")
        Container(courier, "Courier.Api", "ASP.NET Core 8, Swagger", "Komendy kuriera, projekcja przesyłek, liczenie prób, zwrot")
        Container(receiver, "Receiver.Api", "ASP.NET Core 8, Swagger", "Status i historia przesyłki")
        ContainerQueue(kafka, "Apache Kafka", "temat shipment-events, klucz = numer przesyłki", "Zdarzenia zmian stanu przesyłki")
        ContainerDb(courierDb, "Baza courier", "PostgreSQL", "Shipments, ProcessedEvents")
        ContainerDb(receiverDb, "Baza receiver", "PostgreSQL", "History")
    }

    Rel(nadawca, sender, "POST /api/shipments", "HTTP/JSON")
    Rel(kurier, courier, "Lista, odbiór, doręczenie, nieudana próba", "HTTP/JSON")
    Rel(odbiorca, receiver, "GET /api/tracking/{numer}", "HTTP/JSON")

    Rel(sender, kafka, "Publikuje ShipmentRegistered", "Kafka producer")
    Rel(courier, kafka, "Publikuje PickedUp, Delivered, DeliveryFailed, ReturnedToSender", "Kafka producer")
    Rel(kafka, courier, "Dostarcza wszystkie zdarzenia (grupa courier-module)", "Kafka consumer")
    Rel(kafka, receiver, "Dostarcza wszystkie zdarzenia (grupa receiver-module)", "Kafka consumer")
    Rel(courier, courierDb, "Odczyt i zapis", "EF Core / Npgsql")
    Rel(receiver, receiverDb, "Odczyt i zapis", "EF Core / Npgsql")
```

### 2.3 Poziom 3: komponenty modułu kuriera

```mermaid
C4Component
    title Komponenty Courier.Api
    ContainerQueue(kafka, "Apache Kafka", "shipment-events")
    ContainerDb(db, "Baza courier", "PostgreSQL")

    Container_Boundary(c, "Courier.Api") {
        Component(api, "Endpointy kuriera", "Minimal API", "Listy przesyłek, komendy pickup/deliver/fail")
        Component(consumer, "CourierEventConsumer", "BackgroundService", "Deduplikacja, maszyna stanów, liczenie prób, zwrot")
        Component(publisher, "EventPublisher", "Confluent.Kafka", "Publikacja zdarzeń z kluczem = numer przesyłki")
        Component(dbctx, "CourierDb", "EF Core", "Shipments, ProcessedEvents")
    }

    Rel(api, dbctx, "Waliduje komendę względem projekcji")
    Rel(api, publisher, "Publikuje zdarzenie")
    Rel(publisher, kafka, "Produce")
    Rel(kafka, consumer, "Consume")
    Rel(consumer, dbctx, "Zapis projekcji i EventId w jednej transakcji")
    Rel(consumer, publisher, "Publikuje zwrot po 3. próbie")
    Rel(dbctx, db, "SQL")
```

## 3. Zalety i wady zastosowanej architektury

### Zalety

1. **Moduły działają niezależnie od siebie.** Po zatrzymaniu `Courier.Api` nadawca nadal rejestruje przesyłki, a odbiorca pokazuje
   je ze statusem `Registered`. Po ponownym starcie kurier nadrabia zaległe zdarzenia z zapamiętanego offsetu grupy
   `courier-module`. W architekturze z bezpośrednimi wywołaniami REST rejestracja zawiodłaby przy niedostępnym kurierze.
2. **Kolejność zdarzeń jednej przesyłki wynika z klucza wiadomości.** Dzięki kluczowi = numer przesyłki `ShipmentPickedUp` nigdy nie
   wyprzedzi `ShipmentRegistered` tej samej przesyłki, więc `CourierEventConsumer` nie musi obsługiwać zdarzeń „z przyszłości”,
   a odbiorca może porządkować historię po kolejności zapisu (`OrderBy(h => h.Id)`).
3. **Nowy odbiorca zdarzeń nie wymaga zmian w istniejących modułach.** Np. moduł powiadomień SMS wystarczy podpiąć jako nową grupę
   konsumencką na temacie `shipment-events`. `Sender.Api` ani `Courier.Api` nie mają o nim pojęcia.
4. **Stan można odtworzyć ze zdarzeń.** Reset offsetu grupy `receiver-module` na początek i restart modułu odtwarza całą historię
   (pokazane w README). Dzięki idempotentnemu handlerowi nie powstają duplikaty.

### Wady

1. **Spójność ostateczna widoczna w API.** Po `POST .../pickup` (202) lista `GET /api/courier/deliveries` przez chwilę jeszcze nie zawiera przesyłki,
   bo projekcja zmienia się dopiero po skonsumowaniu zdarzenia. Dwa szybkie żądania `fail` mogą oba przejść walidację przed aktualizacją projekcji,
   dlatego konsument dodatkowo pilnuje stanu i limitu 3 prób.
2. **Dostarczanie co najmniej raz wymusza idempotencję.** Każdy konsument musi sam rozpoznawać duplikaty: kurier trzyma tabelę
   `ProcessedEvents`, odbiorca unikalny indeks na `EventId`. To dodatkowy kod, dodatkowe dane i zapytanie `AnyAsync` przy każdym zdarzeniu.
3. **Zdublowane dane i wspólny kontrakt.** Adresy i statusy są kopiowane do baz kuriera i odbiorcy. Zmiana struktury `ShipmentEvent` w `Shared`
   dotyka wszystkich modułów naraz, a przy wdrażaniu niezależnym potrzebne byłoby wersjonowanie zdarzeń.
4. **Brak transakcji między bazą a Kafką.** Gdy kurier opublikuje zdarzenie zwrotu, a potem padnie przed `SaveChanges`, zdarzenie zostanie przetworzone ponownie.
   Dlatego zdarzenie zwrotu ma deterministyczny `EventId`, ale to obejście, a nie pełne rozwiązanie (wzorzec outbox byłby poza zakresem projektu).
5. **Cięższe środowisko uruchomieniowe.** Do przetestowania nawet jednego modułu potrzebne są Kafka i PostgreSQL w Dockerze. Bez Kafki
   rejestracja przesyłki kończy się błędem po 10 s (`MessageTimeoutMs`).
