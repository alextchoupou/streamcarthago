package group.ventis.streamcarthago.service;

import group.ventis.streamcarthago.config.ForeignKeyReferenceDto;
import group.ventis.streamcarthago.dto.ColumnDto;
import group.ventis.streamcarthago.dto.ColumnMetadata;
import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.stereotype.Service;

import java.util.List;

@RequiredArgsConstructor
@Service
@Slf4j
public class PostgresService {

	private final JdbcTemplate jdbcTemplate;


	public List<String> getSchemas() {
		return jdbcTemplate.queryForList("""
				SELECT schema_name
				FROM information_schema.schemata
				WHERE schema_name NOT IN ('information_schema', 'pg_catalog')
				ORDER BY schema_name
				""", String.class);
	}

	public List<String> getTables(String schema) {
		if (schema == null || schema.isBlank()) {
			throw new IllegalArgumentException("Schema name must not be empty");
		}

		List<String> tables = jdbcTemplate.queryForList("""
            SELECT table_name
            FROM information_schema.tables
            WHERE table_schema = ?
            AND table_type = 'BASE TABLE'
            ORDER BY table_name
            """, String.class, schema);
		if (tables.isEmpty()) {
			throw new IllegalArgumentException("Schema not found or contains no tables: " + schema);
		}
		return tables;
	}


	public List<ColumnMetadata> getColumns(String schema, String table) {
		return jdbcTemplate.query("""
    SELECT column_name, data_type, is_nullable
    FROM information_schema.columns
    WHERE table_schema = ?
      AND table_name = ?
    ORDER BY ordinal_position
""",
				(rs, rowNum) -> new ColumnMetadata(
						rs.getString("column_name"),
						rs.getString("data_type"),
						"YES".equals(rs.getString("is_nullable"))
				),
				schema, table);
	}

	public List<ColumnDto> getColumnsWithType(String schema, String table) {
		String sql = """
            SELECT column_name, data_type
            FROM information_schema.columns
            WHERE table_schema = ? AND table_name = ?
            ORDER BY ordinal_position
            """;

		return jdbcTemplate.query(
				sql,
				new Object[]{schema, table},
				(rs, rowNum) -> new ColumnDto(
						rs.getString("column_name"),
						rs.getString("data_type")
				)
		);
	}

	public List<ForeignKeyReferenceDto> getForeignKeys(String schema, String table) {

		String sql = """
            SELECT
                kcu.column_name AS local_column,
                ccu.table_name AS referenced_table,
                ccu.column_name AS referenced_column
            FROM information_schema.table_constraints tc
            JOIN information_schema.key_column_usage kcu
                ON tc.constraint_name = kcu.constraint_name
                AND tc.table_schema = kcu.table_schema
            JOIN information_schema.constraint_column_usage ccu
                ON ccu.constraint_name = tc.constraint_name
                AND ccu.table_schema = tc.table_schema
            WHERE tc.constraint_type = 'FOREIGN KEY'
                AND tc.table_schema = ?
                AND tc.table_name = ?
            ORDER BY kcu.ordinal_position
        """;

		return jdbcTemplate.query(
				sql,
				(rs, rowNum) -> new ForeignKeyReferenceDto(
						rs.getString("local_column"),
						rs.getString("referenced_table"),
						rs.getString("referenced_column")
				),
				schema, table
		);
	}
}