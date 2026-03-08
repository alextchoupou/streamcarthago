package group.ventis.streamcarthago.service;

import group.ventis.streamcarthago.dto.ConditionNode;
import group.ventis.streamcarthago.dto.QueryRequest;
import group.ventis.streamcarthago.model.QueryDocument;
import group.ventis.streamcarthago.model.QueryHistory;
import group.ventis.streamcarthago.repository.QueryRepository;
import lombok.RequiredArgsConstructor;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.stereotype.Service;
import reactor.core.publisher.Mono;

import java.time.LocalDateTime;
import java.util.stream.Collectors;

@Service
@RequiredArgsConstructor
public class QueryBuilderService {

	private final QueryRepository queryRepository;
	private final JdbcTemplate jdbcTemplate;

	/** Génère SQL dynamique depuis JSON */
	public String buildSQL(QueryRequest request) {
		StringBuilder sql = new StringBuilder();

		// Colonnes SELECT
		String cols = request.getColumns().stream()
				.map(c -> c.getTable() + "." + c.getName() + " AS " + c.getAlias())
				.collect(Collectors.joining(",\n    "));

		// Fonctions analytiques
		String interval = request.getInterval().getValue() + " " + request.getInterval().getUnit();
		String funcs = request.getFunctions().stream()
				.map(f -> {
					String partition = f.getPartitionBy().stream()
							.map(p -> p.getTable() + "." + p.getColumn())
							.collect(Collectors.joining(", "));
					return String.format(
							"%s(%s) OVER (\n        PARTITION BY %s\n        ORDER BY %s.cdate_\n        RANGE BETWEEN INTERVAL '%s' PRECEDING AND CURRENT ROW\n    ) AS %s",
							f.getType(),
							f.getTable() + "." + f.getColumn(),
							partition,
							f.getTable(),
							interval,
							f.getAlias()
					);
				}).collect(Collectors.joining(",\n    "));

		sql.append("SELECT\n    ").append(cols);
		if (!funcs.isEmpty()) sql.append(",\n    ").append(funcs);

		// FROM
		sql.append("\n\nFROM ").append(request.getBaseTable().getName());

		// JOIN dynamiques
		if(request.getJoins() != null) {
			for(var join : request.getJoins()) {
				sql.append("\nINNER JOIN ")
						.append(join.getRightTable())
						.append("\n    ON ")
						.append(join.getLeftTable()).append(".").append(join.getLeftColumn())
						.append(" = ")
						.append(join.getRightTable()).append(".").append(join.getRightColumn());
			}
		}

		// WHERE
		if(request.getWhere() != null)
			sql.append("\n\nWHERE ").append(buildConditionRecursive(request.getWhere()));

		// HAVING
		if(request.getHaving() != null)
			sql.append("\n\nHAVING ").append(buildConditionRecursive(request.getHaving()));
		System.out.println("SQL généré : \n" + sql);
		return sql.toString()
				.replaceAll("\\s+", " ")
				.trim();
	}

	/** Test SQL avec LIMIT 10 */
	public Mono<Boolean> testSQL(String sql) {
		return Mono.fromCallable(() -> {
			jdbcTemplate.queryForList(sql + " LIMIT 10");
			return true;
		});
	}

//	/** Sauvegarde SQL validé */
//	public Mono<Void> saveQuery(String sql) {
//		return Mono.fromRunnable(() ->
//				jdbcTemplate.update("INSERT INTO saved_queries(sql) VALUES(?)", sql)
//		);
//	}

	/** Construction récursive AND/OR pour WHERE/HAVING */
	private String buildConditionRecursive(ConditionNode node) {
		if (node.isLeaf()) {
			String col = node.getColumn() != null ? node.getTable() + "." + node.getColumn() : node.getFunctionAlias();
			String val = formatValue(node.getValue());
			return col + " " + node.getOperator() + " " + val;
		} else {
			return node.getConditions().stream()
					.map(this::buildConditionRecursive)
					.collect(Collectors.joining(" " + node.getOperator() + " ", "(", ")"));
		}
	}

	private String formatValue(Object value) {
		return (value instanceof String) ? "'" + value + "'" : value.toString();
	}

	public Mono<QueryDocument> saveQuery(QueryRequest request, String sql) {

		QueryDocument doc = QueryDocument.builder()
				.sql(sql)
				.request(request)
				.valid(true)
				.version(1)
				.createdAt(LocalDateTime.now())
				.updatedAt(LocalDateTime.now())
				.build();

		return queryRepository.save(doc);
	}

	public Mono<QueryDocument> updateQuery(String id, QueryRequest newRequest) {

		String newSql = buildSQL(newRequest);

		return testSQL(newSql)
				.flatMap(valid -> {
					if (!valid) {
						return Mono.error(new RuntimeException("SQL invalide"));
					}

					return queryRepository.findById(id)
							.flatMap(existing -> {

								QueryHistory historyEntry = QueryHistory.builder()
										.version(existing.getVersion())
										.sql(existing.getSql())
										.request(existing.getRequest())
										.modifiedAt(LocalDateTime.now())
										.build();

								existing.getHistory().add(historyEntry);

								existing.setSql(newSql);
								existing.setRequest(newRequest);
								existing.setVersion(existing.getVersion() + 1);
								existing.setUpdatedAt(LocalDateTime.now());

								return queryRepository.save(existing);
							});
				});
	}
}