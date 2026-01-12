package price.service.snp;

import org.junit.jupiter.api.Test;
import price.service.snp.model.PriceRecord;
import price.service.snp.service.PriceService;
import price.service.snp.serviceImpl.InMemoryPriceService;

import java.time.Instant;
import java.util.*;
import java.util.concurrent.*;

import static org.assertj.core.api.Assertions.assertThat;

class ConcurrencyTest {

    @Test
    void consumersCanReadWhileBatchProcessingWithoutPartialVisibility() throws Exception {
        PriceService service = new InMemoryPriceService();

        // Seed initial data
        UUID seed = service.startBatch();
        service.uploadChunk(seed, List.of(
                new PriceRecord("A", Instant.parse("2026-01-10T10:00:00Z"), Map.of("price", 10))
        ));
        service.completeBatch(seed);

        ExecutorService pool = Executors.newFixedThreadPool(8);
        CountDownLatch start = new CountDownLatch(1);

        // Producer: large batch in chunks
        Future<?> producer = pool.submit(() -> {
            UUID h = service.startBatch();
            List<PriceRecord> all = new ArrayList<>();
            for (int i = 0; i < 5000; i++) {
                all.add(new PriceRecord("ID-" + i, Instant.parse("2026-01-10T10:00:00Z"), Map.of("price", i)));
            }
            start.countDown();
            for (int i = 0; i < all.size(); i += 1000) {
                service.uploadChunk(h, all.subList(i, Math.min(i + 1000, all.size())));
                // simulate work
                try {
                    Thread.sleep(2);
                } catch (InterruptedException ignored) {
                }
            }
            service.completeBatch(h);
        });

        // Consumers: read continuously
        Future<List<Optional<PriceRecord>>> consumer = pool.submit(() -> {
            start.await();
            List<Optional<PriceRecord>> reads = new ArrayList<>();
            for (int i = 0; i < 200; i++) {
                reads.add(service.getLastPrice("A"));
                try {
                    Thread.sleep(1);
                } catch (InterruptedException ignored) {
                }
            }
            return reads;
        });

        producer.get(5, TimeUnit.SECONDS);
        List<Optional<PriceRecord>> snapshots = consumer.get(5, TimeUnit.SECONDS);

        // Ensure consumers never saw partial new IDs during producer upload
        assertThat(snapshots).allMatch(opt -> opt.isPresent() && opt.get().payload().get("price").equals(10));

        // After completion, new IDs should be visible
        assertThat(service.visibleCount()).isEqualTo(5001); // 5000 + seed
        assertThat(service.getLastPrice("ID-4999")).isPresent();

        pool.shutdownNow();
    }
}
