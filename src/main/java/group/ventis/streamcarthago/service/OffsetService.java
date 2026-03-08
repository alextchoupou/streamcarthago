package group.ventis.streamcarthago.service;

import group.ventis.streamcarthago.config.TopicNameResolver;
import group.ventis.streamcarthago.exception.TableNotIngestedException;
import group.ventis.streamcarthago.model.TableStream;
import group.ventis.streamcarthago.repository.IngestionOffsetRepository;
import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.springframework.stereotype.Service;
import reactor.core.publisher.Mono;

import java.time.Instant;

@Service
@RequiredArgsConstructor
@Slf4j
public class OffsetService {

	private final IngestionOffsetRepository ingestionOffsetRepository;
	private final TopicNameResolver topicNameResolver;

	// =========================================================
	// INIT / FETCH
	// =========================================================

	public Mono<TableStream> getOrInit(String schema, String table) {

		String id = topicNameResolver.resolve(schema, table);

		log.debug("Fetching offset for id={} ({}.{}).", id, schema, table);

		return ingestionOffsetRepository.findById(id)
				.doOnNext(o ->
						log.debug("Offset found for id={} lastCdate={} lastPk={}",
								id, o.getLastCdate(), o.getLastPk())
				)
				.switchIfEmpty(
						createInitialOffset(id, schema, table)
				);
	}

	private Mono<TableStream> createInitialOffset(String id, String schema, String table) {

		log.info("No offset found. Creating new offset for id={} ({}.{}).",
				id, schema, table);

		TableStream newOffset = new TableStream(
				id,
				schema,
				table,
				Instant.EPOCH,
				0L,
				false,
				Instant.now(),
				Instant.now()
		);

		return ingestionOffsetRepository.save(newOffset)
				.doOnSuccess(o ->
						log.info("Offset initialized for id={} with cdate={} pk={}",
								id, o.getLastCdate(), o.getLastPk())
				);
	}

	// =========================================================
	// UPDATE OFFSET
	// =========================================================

	public Mono<Void> updateOffset(String schema,
	                               String table,
	                               Instant cdate,
	                               Long pk) {

		String id = topicNameResolver.resolve(schema, table);

		return ingestionOffsetRepository.findById(id)
				.flatMap(o -> {

					o.setLastCdate(cdate);
					o.setLastPk(pk);
					o.setUpdatedAt(Instant.now());

					return ingestionOffsetRepository.save(o);
				})
				.doOnSuccess(v ->
						log.debug("Offset updated for id={} newCdate={} newPk={}",
								id, cdate, pk)
				)
				.doOnError(e ->
						log.error("Failed to update offset for id={}", id, e)
				)
				.then();
	}

	// =========================================================
	// STOP
	// =========================================================

	public Mono<Void> stop(String schema, String table) {

		String id = topicNameResolver.resolve(schema, table);

		log.info("Stopping ingestion for id={} ({}.{}).", id, schema, table);

		return ingestionOffsetRepository.findById(id)
				.switchIfEmpty(Mono.error(new TableNotIngestedException(id)))
				.flatMap(o -> {
					o.setActive(false);
					o.setUpdatedAt(Instant.now());
					return ingestionOffsetRepository.save(o);
				})
				.doOnSuccess(v ->
						log.info("Ingestion stopped for id={}", id)
				)
				.doOnError(e ->
						log.warn("Failed to stop ingestion for id={}", id, e)
				)
				.then();
	}

	public Mono<TableStream> activate(TableStream offset) {

		if (offset.isActive()) {
			return Mono.error(new IllegalStateException(
					"Ingestion already active for " + offset.getSchema() + "." + offset.getTable()
			));
		}

		offset.setActive(true);
		offset.setUpdatedAt(Instant.now());

		return ingestionOffsetRepository.save(offset);
	}

}