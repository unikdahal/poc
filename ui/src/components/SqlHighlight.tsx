import { useMemo } from "react";

const KEYWORDS = new Set([
  "SELECT", "FROM", "WHERE", "JOIN", "INNER", "LEFT", "RIGHT", "FULL", "OUTER", "CROSS", "SEMI", "ANTI",
  "ON", "USING", "AS", "AND", "OR", "NOT", "IN", "IS", "NULL", "TRUE", "FALSE", "BETWEEN", "LIKE", "ILIKE",
  "GROUP", "BY", "ORDER", "ASC", "DESC", "NULLS", "FIRST", "LAST", "HAVING", "LIMIT", "OFFSET", "FETCH",
  "DISTINCT", "ALL", "UNION", "INTERSECT", "EXCEPT", "WITH", "RECURSIVE", "CASE", "WHEN", "THEN", "ELSE", "END",
  "INSERT", "INTO", "OVERWRITE", "VALUES", "UPDATE", "SET", "DELETE", "MERGE", "MATCHED", "CREATE", "REPLACE",
  "TABLE", "VIEW", "TEMP", "TEMPORARY", "EXTERNAL", "DROP", "ALTER", "ADD", "COLUMN", "PARTITION", "PARTITIONED",
  "CLUSTER", "DISTRIBUTE", "SORT", "OVER", "ROWS", "RANGE", "UNBOUNDED", "PRECEDING", "FOLLOWING", "CURRENT", "ROW",
  "EXISTS", "CAST", "TRY_CAST", "EXPLAIN", "CACHE", "UNCACHE", "REFRESH", "DESCRIBE", "SHOW", "USE", "CATALOG",
  "DATABASE", "SCHEMA", "TABLES", "LATERAL", "EXPLODE", "PIVOT", "UNPIVOT", "QUALIFY", "WINDOW", "FILTER",
]);

const FUNCTIONS = new Set([
  "COUNT", "SUM", "AVG", "MIN", "MAX", "COALESCE", "IFNULL", "NULLIF", "NVL", "IF", "CONCAT", "CONCAT_WS",
  "SUBSTRING", "SUBSTR", "TRIM", "LTRIM", "RTRIM", "UPPER", "LOWER", "LENGTH", "SPLIT", "REGEXP_REPLACE",
  "REGEXP_EXTRACT", "TO_DATE", "TO_TIMESTAMP", "DATE_TRUNC", "DATE_ADD", "DATE_SUB", "DATEDIFF", "CURRENT_DATE",
  "CURRENT_TIMESTAMP", "NOW", "YEAR", "MONTH", "DAY", "HOUR", "ROUND", "FLOOR", "CEIL", "ABS", "ROW_NUMBER",
  "RANK", "DENSE_RANK", "LAG", "LEAD", "FIRST_VALUE", "LAST_VALUE", "COLLECT_LIST", "COLLECT_SET", "ARRAY_AGG",
  "EXPLODE", "FROM_JSON", "TO_JSON", "GET_JSON_OBJECT", "STRUCT", "NAMED_STRUCT", "MAP", "ARRAY", "SIZE",
]);

type TokType = "kw" | "fn" | "str" | "num" | "com" | "plain";

interface Token {
  type: TokType;
  text: string;
}

const TOKEN_RE =
  /(--[^\n]*|\/\*[\s\S]*?\*\/|'(?:''|[^'])*'|"(?:""|[^"])*"|`[^`]*`|\b\d+(?:\.\d+)?(?:[eE][+-]?\d+)?\b|\b[A-Za-z_][A-Za-z0-9_]*\b)/g;

function tokenize(sql: string): Token[] {
  const out: Token[] = [];
  let last = 0;
  let m: RegExpExecArray | null;
  TOKEN_RE.lastIndex = 0;
  while ((m = TOKEN_RE.exec(sql)) !== null) {
    if (m.index > last) out.push({ type: "plain", text: sql.slice(last, m.index) });
    const raw = m[0];
    let type: TokType = "plain";
    if (raw.startsWith("--") || raw.startsWith("/*")) {
      type = "com";
    } else if (raw.startsWith("'") || raw.startsWith('"')) {
      type = "str";
    } else if (raw.startsWith("`")) {
      type = "plain";
    } else if (/^\d/.test(raw)) {
      type = "num";
    } else {
      const up = raw.toUpperCase();
      if (KEYWORDS.has(up)) type = "kw";
      else if (FUNCTIONS.has(up)) type = "fn";
    }
    out.push({ type, text: raw });
    last = m.index + raw.length;
  }
  if (last < sql.length) out.push({ type: "plain", text: sql.slice(last) });
  return out;
}

const CLS: Record<TokType, string> = {
  kw: "text-[var(--sql-kw)] font-medium",
  fn: "text-[var(--sql-fn)]",
  str: "text-[var(--sql-str)]",
  num: "text-[var(--sql-num)]",
  com: "text-[var(--sql-com)] italic",
  plain: "",
};

/** Lightweight zero-dependency SQL syntax highlighter. */
export function SqlHighlight({ sql, maxChars = 12000, className = "" }: { sql: string; maxChars?: number; className?: string }) {
  const tokens = useMemo(() => {
    const clipped = sql.length > maxChars ? sql.slice(0, maxChars) : sql;
    return tokenize(clipped);
  }, [sql, maxChars]);

  return (
    <span className={`code ${className}`}>
      {tokens.map((t, i) =>
        t.type === "plain" ? (
          <span key={i}>{t.text}</span>
        ) : (
          <span key={i} className={CLS[t.type]}>
            {t.text}
          </span>
        ),
      )}
      {sql.length > maxChars && <span className="text-mist">… ({(sql.length - maxChars).toLocaleString()} more chars)</span>}
    </span>
  );
}
