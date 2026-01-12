package price.service.snp.serviceImpl;

import price.service.snp.exceptions.BatchStateException;
import price.service.snp.model.PriceRecord;
import price.service.snp.service.PriceService;

import java.util.*;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.locks.ReadWriteLock;
import java.util.concurrent.locks.ReentrantReadWriteLock;

/**
 * Thread-safe in-memory implementation.
 * - Global store holds latest visible record per id.
 * - Batches stage records in isolation; completion merges atomically.
 */
public final class InMemoryPriceService implements PriceService {

    // Published prices: InstrumentID -> PriceRecord
    private final Map<String, PriceRecord> publishedPrices = new ConcurrentHashMap<>();

    // Active batches: BatchID -> List of Records
    private final Map<UUID, List<PriceRecord>> activeBatches = new ConcurrentHashMap<>();

    // Lock to ensure atomic publication across the whole map
    private final ReadWriteLock publishLock = new ReentrantReadWriteLock();

    private static final int MAX_CHUNK_SIZE = 1000;

    @Override
    public UUID startBatch() {
        UUID batchId = UUID.randomUUID();
        activeBatches.put(batchId, Collections.synchronizedList(new ArrayList<>()));
        return batchId;
    }

    @Override
    public void uploadChunk(UUID batchId, List<PriceRecord> records) throws BatchStateException {
        if (Objects.nonNull(batchId) && Objects.nonNull(records)) {
            if (records.size() > MAX_CHUNK_SIZE) {
                throw new BatchStateException("Chunk size exceeds " + MAX_CHUNK_SIZE);
            }
            List<PriceRecord> batchData = activeBatches.get(batchId);
            if (Objects.isNull(batchData)) {
                throw new BatchStateException("Batch not found or already finalized: " + batchId);
            }
            batchData.addAll(records);
        }
    }

    @Override
    public void completeBatch(UUID batchId) throws BatchStateException {
        if (Objects.nonNull(batchId)) {
            List<PriceRecord> batchData = activeBatches.remove(batchId);
            if (Objects.isNull(batchData)) {
                throw new BatchStateException("Batch not found or already finalized: " + batchId);
            }
            // Atomic merge: write lock blocks readers briefly
            publishLock.writeLock().lock();
            try {
                for (PriceRecord record : batchData) {
                    PriceRecord existing = publishedPrices.get(record.id());
                    // Only update if the new record is newer or the first one
                    if (existing == null || record.asOf().isAfter(existing.asOf())) {
                        publishedPrices.put(record.id(), record);
                    }
                }
            } finally {
                publishLock.writeLock().unlock();
            }
        }
    }

    @Override
    public void cancelBatch(UUID batchId) throws BatchStateException {
        if (Objects.nonNull(batchId)) {
            if (Objects.isNull(activeBatches.remove(batchId))) {
                throw new BatchStateException("Batch not found or already finalized or cancel: " + batchId);
            }
        }
    }

    @Override
    public Optional<PriceRecord> getLastPrice(String instrumentId) {
        publishLock.readLock().lock();
        try {
            return Optional.ofNullable(publishedPrices.get(instrumentId));
        } finally {
            publishLock.readLock().unlock();
        }
    }

    @Override
    public List<String> listIds() {
        publishLock.readLock().lock();
        try {
            return List.copyOf(publishedPrices.keySet());
        } finally {
            publishLock.readLock().unlock();
        }
    }

    @Override
    public int visibleCount() {
        publishLock.readLock().lock();
        try {
            return publishedPrices.size();
        } finally {
            publishLock.readLock().unlock();
        }
    }

}
