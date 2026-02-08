package group.ventis.streamcarthago.service;

import group.ventis.streamcarthago.model.TableStream;
import group.ventis.streamcarthago.repository.IngestionOffsetRepository;
import lombok.RequiredArgsConstructor;
import org.springframework.stereotype.Service;
import reactor.core.publisher.Mono;

import java.time.Instant;

@Service
@RequiredArgsConstructor
public class OffsetService {
	private final IngestionOffsetRepository ingestionOffsetRepository;

	public Mono<TableStream> getOrInit(String schema, String table) {
		String id = schema + "." + table;

		return ingestionOffsetRepository.findById(id)
				.switchIfEmpty(
						ingestionOffsetRepository.save(new TableStream(
								id,
								schema,
								table,
								Instant.EPOCH,
								0L,
								true,
								Instant.now(),
								Instant.now()
						))
				);
	}

	public Mono<Void> updateOffset(String schema, String table,
	                               Instant cdate, Long pk) {

		return ingestionOffsetRepository.findById(schema + "." + table)
				.flatMap(o -> {
					o.setLastCdate(cdate);
					o.setLastPk(pk);
					o.setUpdatedAt(Instant.now());
					return ingestionOffsetRepository.save(o);
				})
				.then();
	}

	public Mono<Void> stop(String schema, String table) {
		return ingestionOffsetRepository.findById(schema + "." + table)
				.flatMap(o -> {
					o.setActive(false);
					o.setUpdatedAt(Instant.now());
					return ingestionOffsetRepository.save(o);
				})
				.then();
	}


	public Mono<TableStream> restart(String schema, String table) {
		return ingestionOffsetRepository.findById(schema + "." + table)
				.flatMap(o -> {
					o.setActive(true);
					o.setUpdatedAt(Instant.now());
					return ingestionOffsetRepository.save(o);
				});
	}

}
