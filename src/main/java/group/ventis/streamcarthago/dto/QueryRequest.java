package group.ventis.streamcarthago.dto;

import java.util.List;

public class QueryRequest {

	private BaseTable baseTable;
	private List<Column> columns;
	private List<Join> joins;
	private Interval interval;        // Intervalle global pour toutes les fonctions
	private List<Function> functions;
	private ConditionNode where;
	private ConditionNode having;

	// Getters et setters
	public BaseTable getBaseTable() { return baseTable; }
	public void setBaseTable(BaseTable baseTable) { this.baseTable = baseTable; }

	public List<Column> getColumns() { return columns; }
	public void setColumns(List<Column> columns) { this.columns = columns; }

	public List<Join> getJoins() { return joins; }
	public void setJoins(List<Join> joins) { this.joins = joins; }

	public Interval getInterval() { return interval; }
	public void setInterval(Interval interval) { this.interval = interval; }

	public List<Function> getFunctions() { return functions; }
	public void setFunctions(List<Function> functions) { this.functions = functions; }

	public ConditionNode getWhere() { return where; }
	public void setWhere(ConditionNode where) { this.where = where; }

	public ConditionNode getHaving() { return having; }
	public void setHaving(ConditionNode having) { this.having = having; }

	// Sous-classes
	public static class BaseTable {
		private String name;
		public String getName() { return name; }
		public void setName(String name) { this.name = name; }
	}

	public static class Column {
		private String table;
		private String name;
		private String alias;

		public String getTable() { return table; }
		public void setTable(String table) { this.table = table; }
		public String getName() { return name; }
		public void setName(String name) { this.name = name; }
		public String getAlias() { return alias; }
		public void setAlias(String alias) { this.alias = alias; }
	}

	public static class Join {
		private String leftTable;
		private String leftColumn;
		private String rightTable;
		private String rightColumn;

		public String getLeftTable() { return leftTable; }
		public void setLeftTable(String leftTable) { this.leftTable = leftTable; }
		public String getLeftColumn() { return leftColumn; }
		public void setLeftColumn(String leftColumn) { this.leftColumn = leftColumn; }
		public String getRightTable() { return rightTable; }
		public void setRightTable(String rightTable) { this.rightTable = rightTable; }
		public String getRightColumn() { return rightColumn; }
		public void setRightColumn(String rightColumn) { this.rightColumn = rightColumn; }
	}

	public static class Interval {
		private int value;
		private String unit;

		public int getValue() { return value; }
		public void setValue(int value) { this.value = value; }
		public String getUnit() { return unit; }
		public void setUnit(String unit) { this.unit = unit; }
	}

	public static class Function {
		private String type;  // SUM, COUNT, AVG, etc.
		private String table;
		private String column;
		private String alias;
		private List<Partition> partitionBy;

		public String getType() { return type; }
		public void setType(String type) { this.type = type; }
		public String getTable() { return table; }
		public void setTable(String table) { this.table = table; }
		public String getColumn() { return column; }
		public void setColumn(String column) { this.column = column; }
		public String getAlias() { return alias; }
		public void setAlias(String alias) { this.alias = alias; }
		public List<Partition> getPartitionBy() { return partitionBy; }
		public void setPartitionBy(List<Partition> partitionBy) { this.partitionBy = partitionBy; }

		public static class Partition {
			private String table;
			private String column;
			public String getTable() { return table; }
			public void setTable(String table) { this.table = table; }
			public String getColumn() { return column; }
			public void setColumn(String column) { this.column = column; }
		}
	}
}