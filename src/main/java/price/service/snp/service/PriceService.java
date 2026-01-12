package price.service.snp.service;

import price.service.snp.exceptions.BatchStateException;
import price.service.snp.model.PriceRecord;

import java.util.List;
import java.util.Optional;
import java.util.UUID;

/**
 * Java API for producers and consumers in the same JVM.
 */
public interface PriceService {

    /**
     * Start a new batch run. Returns a handle to be used for subsequent calls.
     */
    UUID startBatch();

    /**
     * Upload a chunk of up to 1000 records for the given batch.
     * Records with size > 1000 will be rejected.
     */
    void uploadChunk(UUID batchId, List<PriceRecord> records) throws BatchStateException;

    /**
     * Complete the batch. All uploaded records become visible atomically.
     */
    void completeBatch(UUID batchId) throws BatchStateException;

    /**
     * Cancel the batch. Uploaded records are discarded.
     */
    void cancelBatch(UUID batchId) throws BatchStateException;

    /**
     * Get the last price for an instrument id, based on asOf.
     */
    Optional<PriceRecord> getLastPrice(String instrumentId);

    /**
     * Get all visible ids currently stored.
     */
    List<String> listIds();

    /**
     * Get the count of visible records (unique ids).
     */
    int visibleCount();
}
