package price.service.snp;

import org.junit.jupiter.api.Test;
import price.service.snp.exceptions.BatchStateException;
import price.service.snp.model.PriceRecord;
import price.service.snp.service.PriceService;
import price.service.snp.serviceImpl.InMemoryPriceService;

import java.time.Instant;
import java.util.List;
import java.util.Map;
import java.util.UUID;
import java.util.stream.IntStream;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

class InMemoryPriceServiceTest {

    private PriceService svc() {
        return new InMemoryPriceService();
    }

    @Test
    void batchCompletionMakesRecordsVisibleAtomically() {
        PriceService service = svc();
        UUID batchId = service.startBatch();

        PriceRecord r1 = new PriceRecord("AAPL", Instant.parse("2026-01-10T10:00:00Z"), Map.of("price", 100));
        PriceRecord r2 = new PriceRecord("GOOG", Instant.parse("2026-01-10T10:00:00Z"), Map.of("price", 200));

        service.uploadChunk(batchId, List.of(r1));
        assertThat(service.getLastPrice("AAPL")).isEmpty(); // not visible yet
        service.uploadChunk(batchId, List.of(r2));
        assertThat(service.listIds()).isEmpty();

        service.completeBatch(batchId);

        assertThat(service.getLastPrice("AAPL")).isPresent();
        assertThat(service.getLastPrice("GOOG")).isPresent();
        assertThat(service.visibleCount()).isEqualTo(2);
    }

    @Test
    void lastPriceByAsOfWins() {
        PriceService service = svc();
        UUID batchId = service.startBatch();

        PriceRecord old = new PriceRecord("AAPL", Instant.parse("2026-01-10T10:00:00Z"), Map.of("price", 100));
        PriceRecord newer = new PriceRecord("AAPL", Instant.parse("2026-01-10T11:00:00Z"), Map.of("price", 110));

        service.uploadChunk( batchId, List.of(old, newer));
        service.completeBatch(batchId);

        assertThat(service.getLastPrice("AAPL")).get().extracting(r -> r.payload().get("price")).isEqualTo(110);

        // Another batch with even newer price
        UUID batchId2 = service.startBatch();
        PriceRecord newest = new PriceRecord("AAPL", Instant.parse("2026-01-10T12:00:00Z"), Map.of("price", 120));
        service.uploadChunk(batchId2, List.of(newest));
        service.completeBatch(batchId2);

        assertThat(service.getLastPrice("AAPL")).get().extracting(r -> r.payload().get("price")).isEqualTo(120);
    }

    @Test
    void cancelledBatchIsDiscarded() {
        PriceService service = svc();
        UUID batchId = service.startBatch();

        PriceRecord r = new PriceRecord("TSLA", Instant.parse("2026-01-10T10:00:00Z"), Map.of("price", 300));
        service.uploadChunk(batchId, List.of(r));
        service.cancelBatch(batchId);

        assertThat(service.getLastPrice("TSLA")).isEmpty();
        assertThat(service.listIds()).doesNotContain("TSLA");
    }

    @Test
    void invalidOrderThrows() {
        PriceService service = svc();
        UUID batchId = service.startBatch();

        service.completeBatch(batchId);
        assertThatThrownBy(() -> service.uploadChunk(batchId, List.of()))
                .isInstanceOf(BatchStateException.class);

        assertThatThrownBy(() -> service.cancelBatch(batchId))
                .isInstanceOf(BatchStateException.class);
    }

    @Test
    void chunkSizeLimitEnforced() {
        PriceService service = svc();
        UUID batchId = service.startBatch();

        List<PriceRecord> big = IntStream.range(0, 1001)
                .mapToObj(i -> new PriceRecord("ID-" + i, Instant.now(), Map.of("p", i)))
                .toList();

        assertThatThrownBy(() -> service.uploadChunk(batchId, big))
                .isInstanceOf(BatchStateException.class)
                .hasMessageContaining("Chunk size exceeds");
    }

    @Test
    void multipleBatchesDoNotLeakPartialVisibility() {
        PriceService service = svc();

        UUID batchId1 = service.startBatch();
        UUID batchId2 = service.startBatch();

        PriceRecord r1 = new PriceRecord("EURUSD", Instant.parse("2026-01-10T10:00:00Z"), Map.of("price", 1.10));
        PriceRecord r2 = new PriceRecord("EURUSD", Instant.parse("2026-01-10T11:00:00Z"), Map.of("price", 1.11));

        service.uploadChunk(batchId1, List.of(r1));
        service.uploadChunk(batchId2, List.of(r2));

        assertThat(service.getLastPrice("EURUSD")).isEmpty();

        service.completeBatch(batchId1);
        assertThat(service.getLastPrice("EURUSD")).get().extracting(r -> r.payload().get("price")).isEqualTo(1.10);

        service.completeBatch(batchId2);
        assertThat(service.getLastPrice("EURUSD")).get().extracting(r -> r.payload().get("price")).isEqualTo(1.11);
    }
}
