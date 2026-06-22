package com.bash.pi.raven.ingestion;

import com.bash.pi.raven.ingestion.entity.IClarifyNormalized;
import com.bash.pi.raven.ingestion.models.IngestionResult;
import com.bash.pi.raven.mapper.SdpRowParser;
import com.bash.pi.raven.model.etl.SdpExtract;
import com.fasterxml.jackson.databind.MappingIterator;
import com.fasterxml.jackson.dataformat.csv.CsvMapper;
import com.fasterxml.jackson.dataformat.csv.CsvSchema;
import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.apache.commons.lang3.StringUtils;
import org.locationtech.jts.geom.Coordinate;
import org.locationtech.jts.geom.GeometryFactory;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.stereotype.Service;

import java.io.File;
import java.io.FileInputStream;
import java.io.IOException;
import java.util.ArrayList;
import java.util.List;
import java.util.Locale;
import java.util.Map;

/**
 * Owns CSV processing only â€” no audit logic, no locking.
 *
 * Per row: parse -> look up coordinate by postal code -> set location ->
 * add to batch -> flush via IngestionTx.saveBatch() every batchSize rows.
 */
@Slf4j
@Service
@RequiredArgsConstructor
public class IngestionProcessor {

    private static final GeometryFactory GEOMETRY_FACTORY = new GeometryFactory();

    private final SdpRowParser sdpRowParser;
    private final IngestionTx tx;

    @Value("${ingestion.batch-size:2500}")
    private int batchSize;

    public IngestionResult process(File csvFile, Map<String, Coordinate> postalMap) throws IOException {
        long ingested = 0, failed = 0, orphaned = 0;
        int batchNum = 0, rowNum = 0;
        List<IClarifyNormalized> batch = new ArrayList<>();

        try (MappingIterator<SdpExtract> rows = openCsv(csvFile)) {
            while (rows.hasNext()) {
                rowNum++;
                try {
                    SdpExtract row = rows.next();
                    row.setPostalCode(normalizeWhiteSpace(row.getPostalCode()));

                    if (row.getPostalCode().isBlank()) {
                        throw new IllegalArgumentException("Postal code is blank");
                    }

                    IClarifyNormalized entity = sdpRowParser.parse(row, rowNum, row.getVersion());
                    if (entity == null) {
                        throw new IllegalStateException("Parser returned null at row=" + rowNum + ", version=" + row.getVersion());
                    }

                    Coordinate coordinate = postalMap.get(entity.getPostalCode());
                    if (coordinate == null) {
                        log.warn("[INGESTION] ORPHAN row={} postalCode={}", rowNum, entity.getPostalCode());
                        orphaned++;
                        continue;
                    }

                    entity.setLocation(GEOMETRY_FACTORY.createPoint(coordinate));
                    batch.add(entity);

                    if (batch.size() >= batchSize) {
                        tx.saveBatch(batch);
                        ingested += batch.size();
                        log.info("[INGESTION] BATCH {} committed â€” cumulative={}", ++batchNum, ingested);
                        batch.clear();
                    }

                } catch (Exception e) {
                    failed++;
                    log.error("[INGESTION] FAILED row={} | {}", rowNum, e.getMessage());
                }
            }
        }

        if (!batch.isEmpty()) {
            tx.saveBatch(batch);
            ingested += batch.size();
            log.info("[INGESTION] BATCH {} committed â€” cumulative={}", ++batchNum, ingested);
        }

        return new IngestionResult(rowNum, ingested, orphaned, failed);
    }

    private static MappingIterator<SdpExtract> openCsv(File file) throws IOException {
        CsvSchema schema = CsvSchema.emptySchema().withHeader().withColumnSeparator(',');
        return new CsvMapper().readerFor(SdpExtract.class).with(schema).readValues(new FileInputStream(file));
    }

    private String normalizeWhiteSpace(String pc) {
        return StringUtils.deleteWhitespace(pc).toUpperCase(Locale.ROOT);
    }
}
