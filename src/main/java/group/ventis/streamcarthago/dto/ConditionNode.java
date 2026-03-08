package group.ventis.streamcarthago.dto;

import java.util.List;

public class ConditionNode {

	// Noeud intermédiaire (AND/OR) ou feuille
	private String operator; // AND, OR pour nœuds intermédiaires ou =, >, <, LIKE pour feuilles
	private List<ConditionNode> conditions;

	// Feuille (condition simple)
	private String table;
	private String column;
	private String functionAlias;
	private Object value;

	// Getters / Setters
	public List<ConditionNode> getConditions() { return conditions; }
	public void setConditions(List<ConditionNode> conditions) { this.conditions = conditions; }

	public String getTable() { return table; }
	public void setTable(String table) { this.table = table; }

	public String getColumn() { return column; }
	public void setColumn(String column) { this.column = column; }

	public String getFunctionAlias() { return functionAlias; }
	public void setFunctionAlias(String functionAlias) { this.functionAlias = functionAlias; }

	public Object getValue() { return value; }
	public void setValue(Object value) { this.value = value; }

	public String getOperator() { return operator; }
	public void setOperator(String operator) { this.operator = operator; }

	/** Détermine si c’est une feuille ou un nœud intermédiaire */
	public boolean isLeaf() {
		return conditions == null || conditions.isEmpty();
	}
}